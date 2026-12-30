"""Eliminación que llega antes que la publicación."""

import asyncio
from dataclasses import replace

import pytest

from bluejay.dominio import actividades as act
from bluejay.dominio.modelos import Publicacion, ahora, uri_publicacion
from bluejay.ray_app.config import config_pruebas
from tests.federacion.ayudas import BETO, esperar_hasta


@pytest.fixture
def config():
    """Acepta actividades sin firmar."""
    return replace(config_pruebas(), exigir_firmas=False)


def test_delete_antes_que_create(crear_servidores):
    async def cuerpo():
        servidores = crear_servidores("alpha.local", "beta.local")
        alpha, beta = servidores["alpha.local"], servidores["beta.local"]
        await alpha.llamar.remote("registrar_usuario", "ana", "Ana")
        await beta.llamar.remote("registrar_usuario", "beto", "Beto")
        await alpha.llamar.remote("seguir", "ana", "@beto@beta.local")

        async def ana_sigue_a_beto():
            return await alpha.llamar.remote("siguiendo", "ana") == [BETO]

        await esperar_hasta(ana_sigue_a_beto)

        efimera = Publicacion(
            uri=uri_publicacion("beta.local"),
            autor=BETO,
            contenido="efímera",
            visibilidad="public",
            publicada=ahora(),
        )
        create = act.crear_create(efimera)
        delete = act.crear_delete(BETO, efimera.uri)

        await alpha.inbox.remote(delete, "beta.local")
        await alpha.inbox.remote(create, "beta.local")

        assert await alpha.llamar.remote("linea_inicio", "ana") == []
        estado = await alpha.estado.remote()
        assert estado["publicaciones"] == 0
        assert estado["tombstones"] == 1

        await alpha.inbox.remote(create, "beta.local")
        assert await alpha.llamar.remote("linea_inicio", "ana") == []

    asyncio.run(cuerpo())
