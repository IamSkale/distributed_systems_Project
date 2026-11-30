"""Me gusta (D18): estado local por servidor, no se federa — probado con actores de Ray.

A diferencia de publicar/republicar/eliminar (que generan actividades, D2), un "me
gusta" es un `llamar` más sobre el `ServidorActor`: no pasa por el `EntregadorActor` ni
cruza a otro servidor. Esta prueba lo comprueba sobre actores de Ray reales, no solo en
el núcleo aislado (ver `tests/dominio/test_servidor.py`).
"""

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

        # Ana le da me gusta a la copia que alpha recibió de la publicación de beto.
        resultado = await alpha.llamar.remote("dar_me_gusta", "ana", publicacion.uri)
        assert resultado == {"cantidad": 1, "le_gusta": True}

        # No viajó a beta: es estado local (D18), no una actividad federada (a
        # diferencia de un Like real de ActivityPub).
        likes_en_beta = await beta.llamar.remote("likes", [publicacion.uri])
        assert likes_en_beta == {publicacion.uri: {"cantidad": 0, "le_gusta": False}}

        likes_en_alpha = await alpha.llamar.remote("likes", [publicacion.uri], "ana")
        assert likes_en_alpha == {publicacion.uri: {"cantidad": 1, "le_gusta": True}}

        # Beto, dueño de la publicación en beta, le da me gusta a su propia copia: es
        # un contador independiente del de alpha.
        resultado_beto = await beta.llamar.remote("dar_me_gusta", "beto", publicacion.uri)
        assert resultado_beto == {"cantidad": 1, "le_gusta": True}

        # Alterna: un segundo me gusta de Ana lo quita.
        resultado = await alpha.llamar.remote("dar_me_gusta", "ana", publicacion.uri)
        assert resultado == {"cantidad": 0, "le_gusta": False}

    asyncio.run(cuerpo())
