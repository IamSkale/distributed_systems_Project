"""Los "me gusta" de varios servidores suman en todos."""

import asyncio

from tests.federacion.ayudas import esperar_hasta


def test_me_gusta_suma_entre_servidores(crear_servidores):
    async def cuerpo():
        servidores = crear_servidores("alpha.local", "beta.local", "gamma.local")
        alpha, beta, gamma = servidores.values()

        await alpha.llamar.remote("registrar_usuario", "ana", "Ana")
        await beta.llamar.remote("registrar_usuario", "beto", "Beto")
        await gamma.llamar.remote("registrar_usuario", "caro", "Caro")
        await alpha.llamar.remote("seguir", "ana", "@beto@beta.local")
        await gamma.llamar.remote("seguir", "caro", "@beto@beta.local")

        async def beta_acepto():
            return len(await beta.llamar.remote("seguidores", "beto")) == 2

        await esperar_hasta(beta_acepto)
        publicacion = await beta.llamar.remote("publicar", "beto", "Hola desde beta")

        async def la_ven():
            inicios = [
                await alpha.llamar.remote("linea_inicio", "ana"),
                await gamma.llamar.remote("linea_inicio", "caro"),
            ]
            return all(len(i) == 1 for i in inicios)

        await esperar_hasta(la_ven)

        def todos_ven(cantidad):
            async def condicion():
                for servidor in (alpha, beta, gamma):
                    likes = await servidor.llamar.remote("likes", [publicacion.uri])
                    if likes[publicacion.uri]["cantidad"] != cantidad:
                        return False
                return True

            return condicion

        await alpha.llamar.remote("dar_me_gusta", "ana", publicacion.uri)
        await gamma.llamar.remote("dar_me_gusta", "caro", publicacion.uri)
        await beta.llamar.remote("dar_me_gusta", "beto", publicacion.uri)
        await esperar_hasta(todos_ven(3))

        await alpha.llamar.remote("dar_me_gusta", "ana", publicacion.uri)
        await esperar_hasta(todos_ven(2))

    asyncio.run(cuerpo())
