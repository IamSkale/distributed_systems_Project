"""Etapa H (D20, D21): los actores mueren de verdad (`ray.kill(..., no_restart=False)`), Ray
los reinicia y el servidor recupera su estado y sus entregas pendientes desde SQLite."""

from __future__ import annotations

import asyncio
import functools
import sqlite3
from dataclasses import replace

import pytest
import ray
from ray.exceptions import RayActorError

from bluejay.ray_app.almacen import Almacen
from bluejay.ray_app.excepciones import ServidorNoDisponible
from bluejay.ray_app.servidor_actor import levantar_servidores
from tests.federacion.ayudas import config_paciente, esperar_hasta


def con_asyncio(prueba):
    """Como el `asyncio.run(cuerpo())` de las demás pruebas, sin anidar cada una."""

    @functools.wraps(prueba)
    def envoltura(*args, **kwargs):
        asyncio.run(prueba(*args, **kwargs))

    return envoltura


@pytest.fixture
def config(tmp_path):
    return replace(config_paciente(), directorio_datos=str(tmp_path), periodo_outbox=0.1)


async def esperar_encarnacion(servidor, numero: int) -> None:
    async def lista():
        try:
            return await servidor.encarnacion.remote() == numero
        except RayActorError:  # todavía se está reiniciando
            return False

    await esperar_hasta(lista, timeout=20)


async def esperar_inicio(servidor, username: str, contenidos: list[str]) -> None:
    """El inicio, del más viejo al más nuevo, es exactamente `contenidos`."""

    async def igual():
        linea = await servidor.llamar.remote("linea_inicio", username)
        return [e.publicacion.contenido for e in reversed(linea)] == contenidos

    await esperar_hasta(igual, timeout=20)


async def outbox_vacio(tmp_path, dominio: str) -> None:
    almacen = Almacen(tmp_path, dominio)
    try:
        await esperar_hasta(lambda: almacen.outbox() == [], timeout=10)
    finally:
        almacen.cerrar()


async def ana_sigue_a_beto(servidores) -> tuple:
    alpha, beta = servidores["alpha.local"], servidores["beta.local"]
    await alpha.llamar.remote("registrar_usuario", "ana", "Ana")
    await beta.llamar.remote("registrar_usuario", "beto", "Beto")
    await alpha.llamar.remote("seguir", "ana", "@beto@beta.local")

    async def aceptado():
        # En los dos lados: beta ya entrega a alpha, y alpha ya procesó el `Accept`.
        return await beta.llamar.remote("seguidores", "beto") and await alpha.llamar.remote(
            "siguiendo", "ana"
        )

    await esperar_hasta(aceptado, timeout=10)
    return alpha, beta


async def entregador_de(servidor):
    return await servidor.entregador.remote()


def test_persistir_exige_multinodo(config):
    with pytest.raises(ValueError, match="multinodo"):
        levantar_servidores(("alpha.local",), config)


@con_asyncio
async def test_el_servidor_reiniciado_conserva_su_estado(crear_servidores, tmp_path):
    alpha, beta = await ana_sigue_a_beto(crear_servidores("alpha.local", "beta.local"))
    await beta.llamar.remote("publicar", "beto", "Antes")
    await esperar_inicio(alpha, "ana", ["Antes"])

    antes = await beta.estado.remote()
    ray.kill(beta, no_restart=False)
    await esperar_encarnacion(beta, 2)

    assert await beta.estado.remote() == antes
    await beta.llamar.remote("publicar", "beto", "Después")
    await esperar_inicio(alpha, "ana", ["Antes", "Después"])
    await outbox_vacio(tmp_path, "beta.local")


@pytest.mark.parametrize("mueren", ["los dos", "servidor", "entregador"])
@con_asyncio
async def test_entregas_pendientes_llegan_en_orden_y_una_vez(crear_servidores, tmp_path, mueren):
    """*Crash* entre guardar y entregar, para cada combinación de actores que mueren."""
    alpha, beta = await ana_sigue_a_beto(crear_servidores("alpha.local", "beta.local"))
    entregador = await entregador_de(beta)
    procesadas = (await alpha.estado.remote())["actividades_procesadas"]
    await beta.set_online.remote(False)  # retiene las entregas en la cola de beta
    contenidos = [f"Publicación {n}" for n in range(4)]
    for contenido in contenidos:
        await beta.llamar.remote("publicar", "beto", contenido)

    if mueren != "servidor":
        ray.kill(entregador, no_restart=False)
    if mueren != "entregador":
        ray.kill(beta, no_restart=False)
        await esperar_encarnacion(beta, 2)  # arranca online: suelta las entregas solo
    else:
        await beta.set_online.remote(True)

    await esperar_inicio(alpha, "ana", contenidos)
    await outbox_vacio(tmp_path, "beta.local")
    assert (await alpha.estado.remote())["actividades_procesadas"] == procesadas + 4
    assert (await beta.transporte.remote())["dead_letters"] == []


@con_asyncio
async def test_entregador_reiniciado_respeta_el_modo_offline(crear_servidores):
    alpha, beta = await ana_sigue_a_beto(crear_servidores("alpha.local", "beta.local"))
    await beta.set_online.remote(False)
    await beta.llamar.remote("publicar", "beto", "Retenida")
    ray.kill(await entregador_de(beta), no_restart=False)

    async def reencolada():
        try:
            return len((await beta.transporte.remote())["pendientes"]) == 1
        except RayActorError:
            return False

    await esperar_hasta(reencolada, timeout=20)
    assert await alpha.llamar.remote("linea_inicio", "ana") == []
    await beta.set_online.remote(True)
    await esperar_inicio(alpha, "ana", ["Retenida"])


@con_asyncio
async def test_dead_letter_sale_del_outbox(crear_servidores, tmp_path):
    alpha = crear_servidores("alpha.local", "beta.local")["alpha.local"]
    await alpha.llamar.remote("registrar_usuario", "ana", "Ana")
    await alpha.llamar.remote("seguir", "ana", "@nadie@beta.local")  # poison pill (D6)

    async def en_dead_letter():
        return len((await alpha.transporte.remote())["dead_letters"]) == 1

    await esperar_hasta(en_dead_letter, timeout=10)
    await outbox_vacio(tmp_path, "alpha.local")


@con_asyncio
async def test_si_el_disco_falla_no_se_confirma_ni_cambia_nada(crear_servidores, tmp_path):
    alpha = crear_servidores("alpha.local")["alpha.local"]
    await alpha.llamar.remote("registrar_usuario", "ana", "Ana")
    db = sqlite3.connect(tmp_path / "alpha.local.db")
    db.execute(
        "CREATE TRIGGER falla BEFORE INSERT ON estado BEGIN SELECT RAISE(ABORT, 'disco'); END"
    )
    db.commit()

    with pytest.raises(ServidorNoDisponible):
        await alpha.llamar.remote("publicar", "ana", "No se guarda")
    assert await alpha.llamar.remote("linea_inicio", "ana") == []

    db.execute("DROP TRIGGER falla")
    db.commit()
    db.close()
    await alpha.llamar.remote("publicar", "ana", "Ahora sí")
    await esperar_inicio(alpha, "ana", ["Ahora sí"])


@con_asyncio
async def test_clave_y_secuencias_sobreviven_al_reinicio(crear_servidores):
    """La clave privada y los números de secuencia viven en la base (D23, D24): tras un
    reinicio, alpha sigue verificando las firmas de beta sin pedir nada y no ve huecos."""
    alpha, beta = await ana_sigue_a_beto(crear_servidores("alpha.local", "beta.local"))
    clave = await beta.clave_publica.remote()
    await beta.llamar.remote("publicar", "beto", "Antes")
    await esperar_inicio(alpha, "ana", ["Antes"])

    ray.kill(beta, no_restart=False)
    await esperar_encarnacion(beta, 2)
    assert await beta.clave_publica.remote() == clave

    await beta.llamar.remote("publicar", "beto", "Después")
    await esperar_inicio(alpha, "ana", ["Antes", "Después"])
    recon = (await alpha.transporte.remote())["reconciliacion"]
    assert recon["recibidas"] == {"beta.local": 3} and recon["con_hueco"] == []
