"""Una actividad repetida se aplica una sola vez."""

import asyncio
from dataclasses import replace

import pytest

from bluejay.dominio import actividades as act
from bluejay.dominio.modelos import Publicacion, ahora, uri_publicacion
from bluejay.ray_app.config import config_pruebas
from tests.federacion.ayudas import BETO, esperar_hasta, uris


@pytest.fixture
def config():
    """Acepta actividades sin firmar."""
    return replace(config_pruebas(), exigir_firmas=False)


def test_create_duplicado_aparece_una_vez(crear_servidores):
    async def cuerpo():
        servidores = crear_servidores("alpha.local", "beta.local")
        alpha, beta = servidores["alpha.local"], servidores["beta.local"]
        await alpha.llamar.remote("registrar_usuario", "ana", "Ana")
        await beta.llamar.remote("registrar_usuario", "beto", "Beto")
        await alpha.llamar.remote("seguir", "ana", "@beto@beta.local")

        async def ana_sigue_a_beto():
            return await alpha.llamar.remote("siguiendo", "ana") == [BETO]

        await esperar_hasta(ana_sigue_a_beto)

        hola = Publicacion(
            uri=uri_publicacion("beta.local"),
            autor=BETO,
            contenido="hola",
            visibilidad="public",
            publicada=ahora(),
        )
        create = act.crear_create(hola)

        await alpha.inbox.remote(create, "beta.local")
        procesadas = (await alpha.estado.remote())["actividades_procesadas"]

        await alpha.inbox.remote(create, "beta.local")
        assert (await alpha.estado.remote())["actividades_procesadas"] == procesadas

        await alpha.inbox.remote(act.crear_create(hola), "beta.local")

        assert uris(await alpha.llamar.remote("linea_inicio", "ana")) == [hola.uri]
        assert (await alpha.estado.remote())["publicaciones"] == 1

    asyncio.run(cuerpo())
