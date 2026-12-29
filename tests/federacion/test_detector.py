"""Etapa I (D22): detector de fallos, y poda (D30), con actores reales."""

from __future__ import annotations

import asyncio
from dataclasses import replace

import pytest

from bluejay.ray_app.config import config_pruebas
from tests.federacion.ayudas import BETO, esperar_hasta, uris


@pytest.fixture
def config():
    return replace(
        config_pruebas(),
        periodo_detector=0.05,
        fallos_sospecha=1,
        fallos_caida=2,
        ventana_retencion=0.0,  # solo la usa `podar_ahora` (periodo_poda es de minutos)
    )


async def caro_sigue_a_beto(servidores):
    beta, gamma = servidores["beta.local"], servidores["gamma.local"]
    await beta.llamar.remote("registrar_usuario", "beto", "Beto")
    await gamma.llamar.remote("registrar_usuario", "caro", "Caro")
    await gamma.llamar.remote("seguir", "caro", "@beto@beta.local")

    async def aceptado():
        transporte = await beta.transporte.remote()
        return (
            await gamma.llamar.remote("siguiendo", "caro") == [BETO]
            and transporte["pendientes"] == []
        )

    await esperar_hasta(aceptado)
    return beta, gamma


async def estado_de(servidor, par: str) -> str | None:
    pares = (await servidor.transporte.remote())["pares"]
    return next((p["estado"] for p in pares if p["dominio"] == par), None)


def test_con_un_destino_caido_no_se_gastan_intentos(crear_servidores, config):
    async def cuerpo():
        beta, gamma = await caro_sigue_a_beto(crear_servidores("beta.local", "gamma.local"))

        async def vivo():
            return await estado_de(beta, "gamma.local") == "vivo"

        await esperar_hasta(vivo)
        await gamma.set_online.remote(False)

        async def caido():
            return await estado_de(beta, "gamma.local") == "caido"

        await esperar_hasta(caido)
        hola = await beta.llamar.remote("publicar", "beto", "Mientras gamma está caída")
        # Mucho más que todos los reintentos (~60 ms con `config_pruebas`): sin el
        # detector, ya sería una dead letter.
        await asyncio.sleep(0.5)
        transporte = await beta.transporte.remote()
        assert transporte["dead_letters"] == []
        assert [p["intentos"] for p in transporte["pendientes"]] == [0]

        await gamma.set_online.remote(True)

        async def llega():
            return hola.uri in uris(await gamma.llamar.remote("linea_inicio", "caro"))

        await esperar_hasta(llega)
        assert await estado_de(beta, "gamma.local") == "vivo"

    asyncio.run(cuerpo())


def test_poda(crear_servidores):
    """Con una ventana de 0 s, podar olvida los IDs procesados y lo retenido (D30)."""

    async def cuerpo():
        beta, gamma = await caro_sigue_a_beto(crear_servidores("beta.local", "gamma.local"))
        procesadas = (await gamma.estado.remote())["actividades_procesadas"]
        assert procesadas > 0
        podado = await gamma.podar_ahora.remote()
        assert podado["procesadas"] == procesadas and podado["enviadas"] >= 1  # el Follow
        assert (await gamma.estado.remote())["actividades_procesadas"] == 0

    asyncio.run(cuerpo())
