"""G.3: la web de un dispositivo (`BackendRay` en modo conexión) sobre el clúster simulado.

Cada servidor vive en su nodo (D19) y ya fue creado, como lo deja `bluejay.nodo`; la web
solo lo resuelve por nombre (D16) y atiende a su dominio. Lo remoto llega por federación.
"""

from __future__ import annotations

import asyncio
import time

import pytest
import ray
from fastapi.testclient import TestClient

from bluejay.web.app import crear_app
from bluejay.web.backend import BackendRay, ServidorDesconocido, sembrar_dominio


def esperar(condicion, timeout: float = 5.0) -> None:
    inicio = time.monotonic()
    while not condicion():
        if time.monotonic() - inicio >= timeout:
            raise AssertionError(f"la condición no se cumplió en {timeout}s")
        time.sleep(0.05)


@pytest.fixture
def servidores(crear_servidores):
    return crear_servidores("alpha.local", "beta.local")


@pytest.fixture
def backend_alpha(servidores, namespace, config):
    backend = BackendRay(("alpha.local",), namespace, config, conectar=True)
    yield backend
    asyncio.run(backend.cerrar())


@pytest.fixture
def web_alpha(backend_alpha):
    with TestClient(crear_app(backend_alpha, semilla=False)) as cliente:
        yield cliente


def test_atiende_solo_su_dominio(web_alpha):
    assert web_alpha.get("/api/servidores").json() == [{"dominio": "alpha.local", "online": True}]
    assert web_alpha.get("/api/alpha.local/usuarios").json() == []
    # beta existe en el clúster, pero esta web no lo atiende: se llega a él por federación.
    assert web_alpha.get("/api/beta.local/usuarios").status_code == 404


def test_federa_con_otro_nodo_y_resuelve_nombres_remotos(web_alpha, servidores):
    ray.get(servidores["beta.local"].llamar.remote("registrar_usuario", "beto", "Beto"))
    assert (
        web_alpha.post(
            "/api/alpha.local/usuarios", json={"username": "ana", "nombre": "Ana"}
        ).status_code
        == 201
    )

    seguir = web_alpha.post(
        "/api/alpha.local/usuarios/ana/seguir", json={"handle": "@beto@beta.local"}
    )
    assert seguir.status_code == 200, seguir.text

    # El nombre de Beto no está en alpha: la web lo pide a beta (`obtener_actor`), que
    # resuelve por nombre en el GCS porque no es uno de sus dominios.
    def beto_con_nombre() -> bool:
        siguiendo = web_alpha.get("/api/alpha.local/usuarios/ana/siguiendo").json()
        return siguiendo == [
            {"uri": "https://beta.local/users/beto", "handle": "@beto@beta.local", "nombre": "Beto"}
        ]

    esperar(beto_con_nombre)

    ray.get(servidores["beta.local"].llamar.remote("publicar", "beto", "Hola desde otro nodo"))

    def inicio_de_ana() -> list[str]:
        linea = web_alpha.get("/api/alpha.local/usuarios/ana/inicio").json()
        return [e["contenido"] for e in linea]

    esperar(lambda: inicio_de_ana() == ["Hola desde otro nodo"])


def test_dominio_sin_servidor(servidores, namespace, config):
    with pytest.raises(ServidorDesconocido, match="bluejay.nodo"):
        BackendRay(("gamma.local",), namespace, config, conectar=True)


def test_cerrar_no_destruye_los_servidores(servidores, namespace, config):
    backend = BackendRay(("alpha.local",), namespace, config, conectar=True)
    asyncio.run(backend.cerrar())
    # Son del nodo, no de la web: siguen respondiendo después de cerrarla.
    assert ray.get(servidores["alpha.local"].ping.remote(), timeout=5)


def test_semilla_por_dominio_en_su_nodo(backend_alpha, servidores):
    """G.5: `bluejay.nodo --semilla` siembra solo su dominio, y volver a arrancar no
    duplica nada (el servidor `detached` sigue vivo entre ejecuciones)."""
    assert asyncio.run(sembrar_dominio(backend_alpha, "alpha.local"))
    assert not asyncio.run(sembrar_dominio(backend_alpha, "alpha.local"))

    usuarios = ray.get(servidores["alpha.local"].llamar.remote("usuarios"))
    assert [u["handle"] for u in usuarios] == ["@ana@alpha.local", "@dani@alpha.local"]
    assert ray.get(servidores["beta.local"].llamar.remote("usuarios")) == []
