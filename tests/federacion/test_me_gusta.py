"""Los "me gusta" son locales a cada servidor."""

import asyncio

from tests.federacion.ayudas import esperar_hasta


def test_me_gusta_es_local_y_no_se_federa(crear_servidores):
    async def cuerpo():
        servidores = crear_servidores("alpha.local", "beta.local")
        alpha, beta = servidores["alpha.local"], servidores["beta.local"]

        await alpha.llamar.remote("registrar_usuario", "ana", "Ana")
        await beta.llamar.remote("registrar_usuario", "beto", "Beto")
        await alpha.llamar.remote("seguir", "ana", "@beto@beta.local")

        async def beta_acepto_el_follow():
            return len(await beta.llamar.remote("seguidores", "beto")) == 1

        await esperar_hasta(beta_acepto_el_follow)

        publicacion = await beta.llamar.remote("publicar", "beto", "Hola desde beta")

        async def ana_la_ve():
            return len(await alpha.llamar.remote("linea_inicio", "ana")) == 1

        await esperar_hasta(ana_la_ve)

        resultado = await alpha.llamar.remote("dar_me_gusta", "ana", publicacion.uri)
        assert resultado == {"cantidad": 1, "le_gusta": True}

        likes_en_beta = await beta.llamar.remote("likes", [publicacion.uri])
        assert likes_en_beta == {publicacion.uri: {"cantidad": 0, "le_gusta": False}}

        likes_en_alpha = await alpha.llamar.remote("likes", [publicacion.uri], "ana")
        assert likes_en_alpha == {publicacion.uri: {"cantidad": 1, "le_gusta": True}}

        resultado_beto = await beta.llamar.remote("dar_me_gusta", "beto", publicacion.uri)
        assert resultado_beto == {"cantidad": 1, "le_gusta": True}

        resultado = await alpha.llamar.remote("dar_me_gusta", "ana", publicacion.uri)
        assert resultado == {"cantidad": 0, "le_gusta": False}

    asyncio.run(cuerpo())
