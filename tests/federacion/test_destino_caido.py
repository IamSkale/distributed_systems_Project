"""Entrega a un servidor caído que después vuelve."""

import asyncio

import pytest

from tests.federacion.ayudas import BETO, config_paciente, esperar_hasta, uris


@pytest.fixture
def config():
    return config_paciente()


def test_destino_caido_converge_al_reconectar(crear_servidores):
    async def cuerpo():
        servidores = crear_servidores("alpha.local", "beta.local", "gamma.local")
        alpha, beta, gamma = (
            servidores["alpha.local"],
            servidores["beta.local"],
            servidores["gamma.local"],
        )
        await alpha.llamar.remote("registrar_usuario", "ana", "Ana")
        await beta.llamar.remote("registrar_usuario", "beto", "Beto")
        await gamma.llamar.remote("registrar_usuario", "caro", "Caro")
        await alpha.llamar.remote("seguir", "ana", "@beto@beta.local")
        await gamma.llamar.remote("seguir", "caro", "@beto@beta.local")

        async def ambos_aceptados():
            seguidores = await beta.llamar.remote("seguidores", "beto")
            transporte = await beta.transporte.remote()
            siguiendo = await gamma.llamar.remote("siguiendo", "caro")
            return len(seguidores) == 2 and transporte["pendientes"] == [] and siguiendo == [BETO]

        await esperar_hasta(ambos_aceptados)

        await gamma.set_online.remote(False)
        hola = await beta.llamar.remote("publicar", "beto", "Hola a todos")

        async def alpha_la_tiene():
            return uris(await alpha.llamar.remote("linea_inicio", "ana")) == [hola.uri]

        await esperar_hasta(alpha_la_tiene)

        async def gamma_se_reintenta():
            pendientes = (await beta.transporte.remote())["pendientes"]
            return len(pendientes) == 1 and pendientes[0]["intentos"] >= 1

        await esperar_hasta(gamma_se_reintenta)
        pendiente = (await beta.transporte.remote())["pendientes"][0]
        assert pendiente["destino"] == "gamma.local"
        assert pendiente["tipo"] == "Create"

        assert await gamma.llamar.remote("linea_inicio", "caro") == []

        await gamma.set_online.remote(True)

        async def gamma_convergio():
            return uris(await gamma.llamar.remote("linea_inicio", "caro")) == [hola.uri]

        await esperar_hasta(gamma_convergio)
        transporte = await beta.transporte.remote()
        assert transporte["pendientes"] == []
        assert transporte["dead_letters"] == []

    asyncio.run(cuerpo())
