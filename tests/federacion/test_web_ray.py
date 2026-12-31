"""Pruebas de la API web sobre Ray."""

import asyncio
import time
from dataclasses import replace

import pytest
import ray
from fastapi.testclient import TestClient

from bluejay.web.app import crear_app
from bluejay.web.backend import BackendRay


@pytest.fixture
def api(namespace, config):
    backend = BackendRay(namespace=namespace, config=config)
    try:
        with TestClient(crear_app(backend)) as cliente:
            yield cliente
    finally:
        asyncio.run(backend.cerrar())


def esperar_contenidos(api, ruta, esperados, timeout=5.0):
    inicio = time.monotonic()
    while True:
        respuesta = api.get(ruta)
        assert respuesta.status_code == 200, respuesta.text
        contenidos = sorted(e["contenido"] for e in respuesta.json())
        if contenidos == sorted(esperados):
            return respuesta.json()
        if time.monotonic() - inicio >= timeout:
            raise AssertionError(f"{ruta}: {contenidos} != {sorted(esperados)}")
        time.sleep(0.05)


def test_semilla_sobre_ray(api):
    servidores = api.get("/api/servidores").json()
    assert [s["dominio"] for s in servidores] == ["alpha.local", "beta.local", "gamma.local"]

    esperar_contenidos(
        api,
        "/api/alpha.local/usuarios/ana/inicio",
        [
            "Probando Blue Jay desde alpha",
            "Esto solo lo ven mis seguidores",
            "Hola desde beta 👋",
            "Hola desde beta 👋",  # la republicación de Ana
        ],
    )
    inicio_caro = esperar_contenidos(
        api,
        "/api/gamma.local/usuarios/caro/inicio",
        ["Probando Blue Jay desde alpha", "Hola desde beta 👋"],
    )
    hola = next(e for e in inicio_caro if e["contenido"] == "Hola desde beta 👋")
    assert hola["republicacion"]["actor"]["handle"] == "@ana@alpha.local"


@pytest.mark.parametrize(
    ("metodo", "ruta", "cuerpo", "estado", "detalle"),
    [
        (
            "POST",
            "/api/alpha.local/usuarios/ana/publicaciones",
            {"texto": " "},
            400,
            "La publicación no puede estar vacía",
        ),
        (
            "GET",
            "/api/alpha.local/perfiles/@nadie@alpha.local",
            None,
            404,
            "No existe el usuario '@nadie@alpha.local'",
        ),
        (
            "GET",
            "/api/alpha.local/usuarios/ana/inicio?antes=xx",
            None,
            400,
            "Cursor inválido: 'xx'",
        ),
    ],
)
def test_los_errores_llegan_sin_el_rastro_de_ray(api, metodo, ruta, cuerpo, estado, detalle):
    respuesta = api.request(metodo, ruta, json=cuerpo)
    assert respuesta.status_code == estado
    assert respuesta.json() == {"detail": detalle}


def test_un_servidor_que_tarda_responde_503(api):
    backend = api.app.state.backend
    config = backend._config
    backend._config = replace(config, timeout=1e-6)
    try:
        respuesta = api.get("/api/alpha.local/usuarios")
    finally:
        backend._config = config
    assert respuesta.status_code == 503
    assert "tardó demasiado" in respuesta.json()["detail"]


def test_un_servidor_caido_responde_503(api):
    ray.kill(api.app.state.backend._actores["alpha.local"])
    respuesta = api.get("/api/alpha.local/usuarios")
    assert respuesta.status_code == 503
    assert respuesta.json() == {
        "detail": "El servidor no responde. Prueba de nuevo en unos segundos."
    }
    assert api.get("/api/beta.local/usuarios").status_code == 200
