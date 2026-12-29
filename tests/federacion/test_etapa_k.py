"""Etapa K con actores de Ray reales: edición (D25), bloqueos (D26) y "directas" (D27)
viajan por el transporte firmado y numerado igual que el resto de las actividades."""

from __future__ import annotations

import asyncio

from tests.federacion.ayudas import ANA, BETO, esperar_hasta


async def contenidos(servidor, username):
    linea = await servidor.llamar.remote("linea_inicio", username)
    return [e.publicacion.contenido for e in linea]


def test_editar_bloquear_y_directa(crear_servidores):
    async def cuerpo():
        servidores = crear_servidores("alpha.local", "beta.local", "gamma.local")
        alpha, beta, gamma = (servidores[d] for d in ("alpha.local", "beta.local", "gamma.local"))
        await alpha.llamar.remote("registrar_usuario", "ana", "Ana")
        await beta.llamar.remote("registrar_usuario", "beto", "Beto")
        await gamma.llamar.remote("registrar_usuario", "caro", "Caro")
        await alpha.llamar.remote("seguir", "ana", "@beto@beta.local")

        async def aceptado():
            return await alpha.llamar.remote("siguiendo", "ana") == [BETO]

        await esperar_hasta(aceptado)

        # Edición (D25).
        hola = await beta.llamar.remote("publicar", "beto", "Hola")
        await esperar_hasta(lambda: _igual(alpha, "ana", ["Hola"]))
        await beta.llamar.remote("editar", "beto", hola.uri, "Hola (editado)")
        await esperar_hasta(lambda: _igual(alpha, "ana", ["Hola (editado)"]))

        # Directa (D27): solo a Caro, aunque Ana sigue a Beto.
        await beta.llamar.remote("publicar", "beto", "Psst @caro@gamma.local", "direct")
        await esperar_hasta(lambda: _igual(gamma, "caro", ["Psst @caro@gamma.local"]))
        assert await contenidos(alpha, "ana") == ["Hola (editado)"]

        # Bloqueo (D26): Ana bloquea a Beto; beta corta el seguimiento de su lado.
        await alpha.llamar.remote("bloquear", "ana", "@beto@beta.local")

        async def beta_se_entero():
            perfil = await beta.llamar.remote("perfil", "@ana@alpha.local", "beto")
            return perfil["te_bloquea"] and await beta.llamar.remote("seguidores", "beto") == []

        await esperar_hasta(beta_se_entero)
        assert await alpha.llamar.remote("bloqueados", "ana") == [BETO]
        assert await contenidos(alpha, "ana") == []
        assert ANA not in await beta.llamar.remote("seguidores", "beto")

    asyncio.run(cuerpo())


async def _igual(servidor, username, esperado):
    return await contenidos(servidor, username) == esperado
