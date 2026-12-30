"""Una solicitud pendiente no da acceso a las publicaciones."""

import asyncio

from tests.federacion.ayudas import ANA, esperar_hasta, uris


def test_pendiente_no_ve_solo_seguidores(crear_servidores):
    async def cuerpo():
        servidores = crear_servidores("alpha.local", "beta.local")
        alpha, beta = servidores["alpha.local"], servidores["beta.local"]
        await alpha.llamar.remote("registrar_usuario", "ana", "Ana")
        await beta.llamar.remote("registrar_usuario", "bea", "Bea", protegida=True)
        await alpha.llamar.remote("seguir", "ana", "@bea@beta.local")

        async def solicitud_recibida():
            return await beta.llamar.remote("solicitudes", "bea") == [ANA]

        await esperar_hasta(solicitud_recibida)

        await beta.llamar.remote("publicar", "bea", "privada", "followers")
        await beta.llamar.remote("publicar", "bea", "pública")
        assert (await beta.transporte.remote())["pendientes"] == []

        assert await alpha.llamar.remote("linea_inicio", "ana") == []
        assert await alpha.llamar.remote("linea_perfil", "@bea@beta.local", "ana") == []

        await beta.llamar.remote("aceptar", "bea", ANA)
        barrera = await beta.llamar.remote("publicar", "bea", "ya aceptada", "followers")

        async def llego_la_barrera():
            return barrera.uri in uris(await alpha.llamar.remote("linea_inicio", "ana"))

        await esperar_hasta(llego_la_barrera)
        assert uris(await alpha.llamar.remote("linea_inicio", "ana")) == [barrera.uri]

    asyncio.run(cuerpo())
