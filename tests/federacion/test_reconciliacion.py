"""Pruebas de recuperación de actividades perdidas."""

from __future__ import annotations

import asyncio
from dataclasses import replace

import pytest

from bluejay.ray_app.config import config_pruebas
from tests.federacion.ayudas import BETO, esperar_hasta, uris


@pytest.fixture
def config():
    return replace(config_pruebas(), retencion_salida=1, maximo_dead_letters=2)


async def ana_sigue_a_beto(servidores):
    alpha, beta = servidores["alpha.local"], servidores["beta.local"]
    await alpha.llamar.remote("registrar_usuario", "ana", "Ana")
    await beta.llamar.remote("registrar_usuario", "beto", "Beto")
    await alpha.llamar.remote("seguir", "ana", "@beto@beta.local")

    async def aceptado():
        transporte = await beta.transporte.remote()
        return (
            await alpha.llamar.remote("siguiendo", "ana") == [BETO]
            and transporte["pendientes"] == []
        )

    await esperar_hasta(aceptado)
    return alpha, beta


async def dead_letters(servidor, cuantas: int) -> None:
    async def listas():
        return (await servidor.transporte.remote())["total_dead_letters"] == cuantas

    await esperar_hasta(listas)


def test_un_delete_perdido_se_recupera_al_volver(crear_servidores):
    async def cuerpo():
        alpha, beta = await ana_sigue_a_beto(crear_servidores("alpha.local", "beta.local"))
        hola = await beta.llamar.remote("publicar", "beto", "Me van a borrar")

        async def la_tiene():
            return hola.uri in uris(await alpha.llamar.remote("linea_inicio", "ana"))

        await esperar_hasta(la_tiene)
        await alpha.set_online.remote(False)
        await beta.llamar.remote("eliminar", "beto", hola.uri)
        await dead_letters(beta, 1)
        assert await la_tiene()

        await alpha.set_online.remote(True)

        async def ya_no():
            return not await la_tiene()

        await esperar_hasta(ya_no)
        recon = (await alpha.transporte.remote())["reconciliacion"]
        assert recon["con_hueco"] == [] and recon["perdidas"] == 0

    asyncio.run(cuerpo())


def test_un_hueco_se_pide_solo(crear_servidores):
    async def cuerpo():
        alpha, beta = await ana_sigue_a_beto(crear_servidores("alpha.local", "beta.local"))
        await alpha.set_online.remote(False)
        perdida = await beta.llamar.remote("publicar", "beto", "Perdida")
        await dead_letters(beta, 1)
        await alpha.set_online.remote(True)
        siguiente = await beta.llamar.remote("publicar", "beto", "Siguiente")

        async def llegaron_las_dos():
            return uris(await alpha.llamar.remote("linea_inicio", "ana")) == [
                siguiente.uri,
                perdida.uri,
            ]

        await esperar_hasta(llegaron_las_dos)

    asyncio.run(cuerpo())


def test_lo_que_salio_de_la_ventana_se_da_por_perdido(crear_servidores):
    async def cuerpo():
        alpha, beta = await ana_sigue_a_beto(crear_servidores("alpha.local", "beta.local"))
        await alpha.set_online.remote(False)
        publicadas = [await beta.llamar.remote("publicar", "beto", f"n{i}") for i in range(3)]
        await dead_letters(beta, 3)
        await beta.podar_ahora.remote()
        await alpha.set_online.remote(True)

        async def recupero_la_ultima():
            return uris(await alpha.llamar.remote("linea_inicio", "ana")) == [publicadas[-1].uri]

        await esperar_hasta(recupero_la_ultima)

        async def registro_las_perdidas():
            return (await alpha.transporte.remote())["reconciliacion"]["perdidas"] == 2

        await esperar_hasta(registro_las_perdidas)

    asyncio.run(cuerpo())


def test_las_dead_letters_tienen_tope(crear_servidores):
    async def cuerpo():
        alpha, beta = await ana_sigue_a_beto(crear_servidores("alpha.local", "beta.local"))
        await alpha.set_online.remote(False)
        for i in range(4):
            await beta.llamar.remote("publicar", "beto", f"n{i}")
        await dead_letters(beta, 4)
        assert len((await beta.transporte.remote())["dead_letters"]) == 2

    asyncio.run(cuerpo())
