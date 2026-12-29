"""Etapa J (D24): firmas Ed25519 entre servidores, con actores de Ray reales.

El remitente de un `inbox` es un parámetro que declara quien llama: sin firmas, cualquier
proceso del clúster podría hacerse pasar por otro servidor (falacia 4, Conf. 1).
"""

from __future__ import annotations

import asyncio

import pytest

from bluejay.dominio import actividades as act
from bluejay.dominio.actividades import ActividadInvalida
from bluejay.dominio.firmas import Firmante, canonico, generar_clave
from bluejay.dominio.modelos import Publicacion, ahora, uri_publicacion
from tests.federacion.ayudas import ANA, BETO, esperar_hasta, uris


async def ana_sigue_a_beto(servidores):
    alpha, beta = servidores["alpha.local"], servidores["beta.local"]
    await alpha.llamar.remote("registrar_usuario", "ana", "Ana")
    await beta.llamar.remote("registrar_usuario", "beto", "Beto")
    await alpha.llamar.remote("seguir", "ana", "@beto@beta.local")

    async def aceptado():
        return await alpha.llamar.remote("siguiendo", "ana") == [BETO]

    await esperar_hasta(aceptado)
    return alpha, beta


def create_de_beto() -> dict:
    hola = Publicacion(
        uri=uri_publicacion("beta.local"),
        autor=BETO,
        contenido="Soy Beto, de verdad",
        visibilidad="public",
        publicada=ahora(),
    )
    return act.crear_create(hola)


def test_actividad_sin_firma_o_con_firma_falsa(crear_servidores):
    async def cuerpo():
        alpha, _ = await ana_sigue_a_beto(crear_servidores("alpha.local", "beta.local"))
        create = create_de_beto()

        with pytest.raises(ActividadInvalida, match="firmada"):
            await alpha.inbox.remote(create, "beta.local", 2, None)

        # Un impostor firma con su propia clave y dice ser beta.
        impostor = Firmante(generar_clave())
        firma = impostor.firmar(canonico(create, "beta.local", "alpha.local", 2))
        with pytest.raises(ActividadInvalida, match="Firma inválida"):
            await alpha.inbox.remote(create, "beta.local", 2, firma)

        assert await alpha.llamar.remote("linea_inicio", "ana") == []

    asyncio.run(cuerpo())


def test_firma_alterada_en_el_camino(crear_servidores):
    """Con la clave de beta en caché: cambiar el contenido, el destino o el número invalida
    la firma."""

    async def cuerpo():
        alpha, beta = await ana_sigue_a_beto(crear_servidores("alpha.local", "beta.local"))
        create = create_de_beto()
        # Se firma como lo haría beta, pero para otro destino: alpha no la acepta.
        clave_beta_falsa = Firmante(generar_clave())
        firma_otro_destino = clave_beta_falsa.firmar(
            canonico(create, "beta.local", "gamma.local", 2)
        )
        with pytest.raises(ActividadInvalida):
            await alpha.inbox.remote(create, "beta.local", 2, firma_otro_destino)

        # Lo legítimo sigue funcionando.
        nueva = await beta.llamar.remote("publicar", "beto", "Esta sí")

        async def llega():
            return nueva.uri in uris(await alpha.llamar.remote("linea_inicio", "ana"))

        await esperar_hasta(llega)

    asyncio.run(cuerpo())


def test_rotacion_de_clave(crear_servidores):
    """Beta cambia de clave. Alpha la tiene en caché, la verificación falla, pide la nueva
    una vez y sigue aceptando a beta (D24)."""

    async def cuerpo():
        alpha, beta = await ana_sigue_a_beto(crear_servidores("alpha.local", "beta.local"))
        vieja = await beta.clave_publica.remote()
        nueva_clave = await beta.rotar_clave.remote()
        assert nueva_clave != vieja and await beta.clave_publica.remote() == nueva_clave

        hola = await beta.llamar.remote("publicar", "beto", "Con la clave nueva")

        async def llega():
            return hola.uri in uris(await alpha.llamar.remote("linea_inicio", "ana"))

        await esperar_hasta(llega)
        assert (await beta.transporte.remote())["dead_letters"] == []

    asyncio.run(cuerpo())


def test_los_seguidores_de_ana_no_cambian_por_un_impostor(crear_servidores):
    """Un `Undo(Follow)` falso no puede cortar el seguimiento de Ana a Beto."""

    async def cuerpo():
        alpha, beta = await ana_sigue_a_beto(crear_servidores("alpha.local", "beta.local"))
        follow = {
            "id": "https://alpha.local/activities/x",
            "type": "Follow",
            "actor": ANA,
            "object": BETO,
        }
        undo = act.crear_undo(follow)
        impostor = Firmante(generar_clave())
        firma = impostor.firmar(canonico(undo, "alpha.local", "beta.local", 99))
        with pytest.raises(ActividadInvalida):
            await beta.inbox.remote(undo, "alpha.local", 99, firma)
        assert await beta.llamar.remote("seguidores", "beto") == [ANA]

    asyncio.run(cuerpo())
