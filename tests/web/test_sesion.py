"""Inicio de sesión (Etapa J, D29) sobre `BackendLocal`.

En modo con sesión (el de `bluejay.nodo`) cada persona actúa solo como sí misma, y quién
mira lo dice la sesión, no un parámetro que el navegador podría falsear.
"""

import pytest
from fastapi.testclient import TestClient

from bluejay.web.app import crear_app
from bluejay.web.backend import CLAVE_SEMILLA
from bluejay.web.sesiones import COOKIE


@pytest.fixture
def web():
    with TestClient(crear_app(exigir_sesion=True)) as cliente:  # con la semilla
        yield cliente


def entrar(web, dominio, username, clave=CLAVE_SEMILLA):
    return web.post(f"/api/{dominio}/sesion", json={"username": username, "clave": clave})


def test_modo_y_sesion(web):
    assert web.get("/api/sesion").json() == {"modo": "sesion", "usuario": None}
    assert entrar(web, "alpha.local", "ana").status_code == 200
    assert web.get("/api/sesion").json()["usuario"] == {"dominio": "alpha.local", "username": "ana"}


def test_la_cookie_es_httponly_y_samesite(web):
    respuesta = entrar(web, "alpha.local", "ana")
    cookie = respuesta.headers["set-cookie"].lower()
    assert COOKIE in cookie and "httponly" in cookie and "samesite=lax" in cookie


def test_clave_incorrecta_o_usuario_inexistente(web):
    for usuario, clave in (("ana", "otra-clave"), ("nadie", CLAVE_SEMILLA)):
        respuesta = entrar(web, "alpha.local", usuario, clave)
        assert respuesta.status_code == 401
        assert respuesta.json()["detail"] == "Usuario o contraseña incorrectos"


def test_sin_sesion_no_se_puede_publicar(web):
    respuesta = web.post("/api/alpha.local/usuarios/ana/publicaciones", json={"texto": "Hola"})
    assert respuesta.status_code == 401


def test_solo_como_uno_mismo(web):
    entrar(web, "alpha.local", "ana")
    ok = web.post("/api/alpha.local/usuarios/ana/publicaciones", json={"texto": "Soy Ana"})
    assert ok.status_code == 201
    ajeno = web.post("/api/alpha.local/usuarios/dani/publicaciones", json={"texto": "Soy Dani"})
    assert ajeno.status_code == 403
    assert web.get("/api/alpha.local/usuarios/dani/inicio").status_code == 403


def test_visto_por_lo_pone_la_sesion(web):
    """Caro, sin sesión en beta, pide el perfil de Beto diciendo ser Ana (seguidora):
    no ve lo "solo seguidores"."""
    perfil = web.get(
        "/api/beta.local/perfiles/@beto@beta.local/publicaciones", params={"visto_por": "ana"}
    ).json()
    assert [p["visibilidad"] for p in perfil] == ["public"]


def test_registro_y_salir(web):
    respuesta = web.post(
        "/api/gamma.local/registro",
        json={"username": "gus", "nombre": "Gus", "clave": "secreta1"},
    )
    assert respuesta.status_code == 201 and respuesta.json()["handle"] == "@gus@gamma.local"
    assert web.get("/api/sesion").json()["usuario"]["username"] == "gus"
    web.delete("/api/sesion")
    assert web.get("/api/sesion").json()["usuario"] is None
    assert entrar(web, "gamma.local", "gus", "secreta1").status_code == 200


def test_registro_sin_clave_solo_en_modo_abierto(web):
    respuesta = web.post("/api/alpha.local/usuarios", json={"username": "x", "nombre": "X"})
    assert respuesta.status_code == 403


def test_clave_corta(web):
    respuesta = web.post(
        "/api/gamma.local/registro", json={"username": "gus", "nombre": "Gus", "clave": "123"}
    )
    assert respuesta.status_code == 400


def test_el_hash_no_sale_por_la_api(web):
    entrar(web, "alpha.local", "ana")
    texto = web.get("/api/alpha.local/perfiles/@ana@alpha.local").text
    assert "argon2" not in texto and "clave" not in texto


def test_modo_abierto_tambien_permite_entrar():
    with TestClient(crear_app()) as web:
        assert web.get("/api/sesion").json()["modo"] == "abierto"
        assert entrar(web, "alpha.local", "ana").status_code == 200
