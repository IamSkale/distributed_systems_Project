"""Republicación de contenido de un tercer servidor."""

import asyncio

from tests.federacion.ayudas import armar_cadena


def test_republicar_resuelve_dependencia(crear_servidores):
    async def cuerpo():
        servidores = crear_servidores("alpha.local", "beta.local", "gamma.local")
        hola = await armar_cadena(servidores)

        linea = await servidores["gamma.local"].llamar.remote("linea_inicio", "caro")
        assert linea[0].publicacion.uri == hola.uri
        assert linea[0].republicacion is not None
        assert linea[0].republicacion.actor == "https://alpha.local/users/ana"

        estado_gamma = await servidores["gamma.local"].estado.remote()
        assert estado_gamma["dependencias_pendientes"] == 0

    asyncio.run(cuerpo())
