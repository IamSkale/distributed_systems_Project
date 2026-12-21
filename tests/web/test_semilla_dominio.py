"""G.5: datos de ejemplo por dominio (`sembrar_dominio`), para `bluejay.nodo --semilla`."""

import asyncio

import pytest

from bluejay.web.backend import SEMILLAS_POR_DOMINIO, BackendLocal, sembrar_dominio


def handles(backend, dominio):
    return [u["handle"] for u in asyncio.run(backend.llamar(dominio, "usuarios"))]


def test_cada_dominio_se_siembra_solo():
    backend = BackendLocal()
    assert asyncio.run(sembrar_dominio(backend, "beta.local"))

    assert handles(backend, "beta.local") == ["@beto@beta.local"]
    # No toca a los demás: cada dispositivo siembra solo el suyo.
    assert handles(backend, "alpha.local") == []
    assert handles(backend, "gamma.local") == []
    perfil = asyncio.run(backend.llamar("beta.local", "perfil", "@beto@beta.local"))
    assert perfil["protegida"]


def test_semilla_de_alpha_con_seguimiento_local():
    backend = BackendLocal()
    asyncio.run(sembrar_dominio(backend, "alpha.local"))

    assert handles(backend, "alpha.local") == ["@ana@alpha.local", "@dani@alpha.local"]
    assert asyncio.run(backend.llamar("alpha.local", "seguidores", "ana")) == [
        "https://alpha.local/users/dani"
    ]
    inicio_dani = asyncio.run(backend.llamar("alpha.local", "linea_inicio", "dani"))
    assert [e.publicacion.contenido for e in inicio_dani] == ["Probando Blue Jay desde alpha"]


def test_todas_las_semillas_cargan():
    backend = BackendLocal()
    for dominio in SEMILLAS_POR_DOMINIO:
        assert asyncio.run(sembrar_dominio(backend, dominio))
        assert handles(backend, dominio)


def test_no_siembra_un_servidor_con_usuarios():
    backend = BackendLocal()
    asyncio.run(backend.llamar("gamma.local", "registrar_usuario", "eva", "Eva"))

    assert not asyncio.run(sembrar_dominio(backend, "gamma.local"))
    assert handles(backend, "gamma.local") == ["@eva@gamma.local"]


def test_sembrar_dos_veces_es_idempotente():
    backend = BackendLocal()
    assert asyncio.run(sembrar_dominio(backend, "alpha.local"))
    assert not asyncio.run(sembrar_dominio(backend, "alpha.local"))
    assert handles(backend, "alpha.local") == ["@ana@alpha.local", "@dani@alpha.local"]


def test_dominio_sin_semilla():
    backend = BackendLocal(("delta.local",))
    with pytest.raises(ValueError, match="delta.local"):
        asyncio.run(sembrar_dominio(backend, "delta.local"))
