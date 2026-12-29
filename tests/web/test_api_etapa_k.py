"""Rutas de la Etapa K sobre `BackendLocal` (modo abierto, con la semilla)."""

import pytest
from fastapi.testclient import TestClient

from bluejay.web.app import crear_app


@pytest.fixture
def api():
    with TestClient(crear_app()) as cliente:
        yield cliente


def inicio(api, dominio, username, **params):
    respuesta = api.get(f"/api/{dominio}/usuarios/{username}/inicio", params=params)
    assert respuesta.status_code == 200, respuesta.text
    return respuesta.json()


def test_editar(api):
    hola = next(e for e in inicio(api, "alpha.local", "ana") if e["contenido"].startswith("Hola"))
    respuesta = api.post(
        "/api/beta.local/usuarios/beto/editar", json={"uri": hola["uri"], "texto": "Hola (ed.)"}
    )
    assert respuesta.status_code == 200 and respuesta.json()["version"] == 2
    editada = next(e for e in inicio(api, "alpha.local", "ana") if e["uri"] == hola["uri"])
    assert editada["contenido"] == "Hola (ed.)" and editada["editada"] is not None


def test_editar_lo_ajeno_es_404(api):
    hola = inicio(api, "alpha.local", "ana")[-1]
    respuesta = api.post(
        "/api/alpha.local/usuarios/ana/editar", json={"uri": hola["uri"], "texto": "Mía"}
    )
    assert respuesta.status_code == 404


def test_bloquear_y_desbloquear(api):
    base = "/api/alpha.local/usuarios/ana"
    assert api.post(f"{base}/bloquear", json={"handle": "@beto@beta.local"}).status_code == 200
    assert [a["handle"] for a in api.get(f"{base}/bloqueados").json()] == ["@beto@beta.local"]
    perfil = api.get(
        "/api/alpha.local/perfiles/@beto@beta.local", params={"visto_por": "ana"}
    ).json()
    assert perfil["bloqueado"] is True and perfil["relacion"] is None
    assert all(
        e["autor"]["handle"] != "@beto@beta.local" for e in inicio(api, "alpha.local", "ana")
    )
    api.post(f"{base}/desbloquear", json={"handle": "@beto@beta.local"})
    assert api.get(f"{base}/bloqueados").json() == []


def test_directa_y_no_listada(api):
    respuesta = api.post(
        "/api/beta.local/usuarios/beto/publicaciones",
        json={"texto": "Hola @caro@gamma.local", "visibilidad": "direct"},
    )
    assert respuesta.status_code == 201
    assert respuesta.json()["menciones"] == ["@caro@gamma.local"]
    api.post(
        "/api/alpha.local/usuarios/ana/publicaciones",
        json={"texto": "Sin listar", "visibilidad": "unlisted"},
    )
    local = api.get("/api/alpha.local/lineas/local").json()
    assert "Sin listar" not in [e["contenido"] for e in local]


def test_lineas_local_y_federada(api):
    local = [e["contenido"] for e in api.get("/api/alpha.local/lineas/local").json()]
    federada = [e["contenido"] for e in api.get("/api/alpha.local/lineas/federada").json()]
    assert local == ["Probando Blue Jay desde alpha"]
    assert set(federada) == {"Probando Blue Jay desde alpha", "Hola desde beta 👋"}
    assert api.get("/api/alpha.local/lineas/otra").status_code == 404


def test_cargar_mas_con_cursor(api):
    primera = inicio(api, "alpha.local", "ana", limite=2)
    segunda = inicio(api, "alpha.local", "ana", limite=2, antes=primera[-1]["cursor"])
    todas = inicio(api, "alpha.local", "ana")
    assert [e["uri"] for e in primera + segunda] == [e["uri"] for e in todas]
    assert (
        api.get("/api/alpha.local/usuarios/ana/inicio", params={"antes": "basura"}).status_code
        == 400
    )


def test_cambiar_perfil(api):
    respuesta = api.patch("/api/alpha.local/usuarios/ana/perfil", json={"nombre": "Ana María"})
    assert respuesta.status_code == 200 and respuesta.json()["nombre"] == "Ana María"
    # Gamma muestra el nombre nuevo (el mecanismo, Update(Person), se prueba en el núcleo).
    seguidos = api.get("/api/gamma.local/usuarios/caro/siguiendo").json()
    assert seguidos[0]["nombre"] == "Ana María"


def test_el_panel_del_servidor_trae_pares_y_reconciliacion(api):
    datos = api.get("/api/servidores/alpha.local").json()
    assert {"pares", "encarnacion", "total_dead_letters", "reconciliacion"} <= datos.keys()
