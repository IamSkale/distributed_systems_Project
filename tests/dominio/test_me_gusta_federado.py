"""Los "me gusta" se cuentan en el servidor de origen y el total llega a todos."""

import json

import pytest

from bluejay.dominio import actividades as act
from bluejay.dominio.serializacion import cargar, volcar

A, B, G = "alpha.local", "beta.local", "gamma.local"
ANA = "https://alpha.local/users/ana"
BETO = "https://beta.local/users/beto"


@pytest.fixture
def hola(red):
    """Publicación de Beto que conocen los tres servidores."""
    red.hacer(A, red[A].seguir("ana", "@beto@beta.local"))
    red.hacer(G, red[G].seguir("caro", "@beto@beta.local"))
    return red.hacer(B, red[B].publicar("beto", "Hola")).uri


def cantidades(red, uri):
    return [red[d].likes([uri])[uri]["cantidad"] for d in (A, B, G)]


def me_gusta(red, dominio, username, uri):
    return red.hacer(dominio, red[dominio].dar_me_gusta(username, uri))


def test_suma_los_de_todos_los_servidores(red, hola):
    for total, (dominio, username) in enumerate(((A, "ana"), (G, "caro"), (B, "beto")), 1):
        assert me_gusta(red, dominio, username, hola) == {"cantidad": total, "le_gusta": True}
        assert cantidades(red, hola) == [total] * 3
    assert me_gusta(red, A, "ana", hola) == {"cantidad": 2, "le_gusta": False}
    assert cantidades(red, hola) == [2] * 3
    assert red[G].likes([hola], "caro")[hola]["le_gusta"]
    assert not red[A].likes([hola], "ana")[hola]["le_gusta"]


def test_varios_usuarios_del_mismo_servidor(red, hola):
    red[A].registrar_usuario("dani", "Dani")
    me_gusta(red, A, "ana", hola)
    me_gusta(red, A, "dani", hola)
    assert cantidades(red, hola) == [2] * 3


def test_origen_desconectado_converge_al_volver(red, hola):
    red.desconectar(B)
    assert me_gusta(red, A, "ana", hola) == {"cantidad": 1, "le_gusta": True}
    assert cantidades(red, hola) == [1, 0, 0]
    red.reconectar(B)
    assert cantidades(red, hola) == [1] * 3


def test_quien_recibe_la_publicacion_despues_recibe_el_conteo(red):
    red.hacer(A, red[A].seguir("ana", "@beto@beta.local"))
    red.hacer(G, red[G].seguir("caro", "@ana@alpha.local"))
    uri = red.hacer(B, red[B].publicar("beto", "Hola")).uri
    me_gusta(red, B, "beto", uri)
    red.hacer(A, red[A].republicar("ana", uri))
    assert cantidades(red, uri) == [1] * 3


def test_actividad_repetida_no_cuenta_dos_veces(red, hola):
    like = act.crear_like(ANA, hola)
    red[B].procesar(like, A)
    red[B].procesar(like, A)
    red[B].procesar(act.crear_like(ANA, hola), A)
    assert red[B].likes([hola])[hola]["cantidad"] == 1


def test_undo_antes_que_el_like(red, hola):
    like = act.crear_like(ANA, hola)
    red[B].procesar(act.crear_undo(like), A)
    red[B].procesar(like, A)
    assert red[B].likes([hola])[hola]["cantidad"] == 0


def test_un_conteo_viejo_no_pisa_al_nuevo(red, hola):
    red[A].procesar(act.crear_update_likes(BETO, act.likes(hola, 5, 2)), B)
    red[A].procesar(act.crear_update_likes(BETO, act.likes(hola, 1, 1)), B)
    assert red[A].likes([hola])[hola]["cantidad"] == 5


def test_no_cuenta_a_quien_no_puede_verla(red):
    uri = red.hacer(B, red[B].publicar("beto", "Privada", "followers")).uri
    assert red[B].procesar(act.crear_like(ANA, uri), A) == []
    assert red[B].likes([uri])[uri]["cantidad"] == 0


def test_solo_el_origen_informa_el_conteo(red, hola):
    falso = act.crear_update_likes(ANA, act.likes(hola, 99, 9))
    with pytest.raises(act.ActividadInvalida):
        red[G].procesar(falso, A)


@pytest.mark.parametrize("cambio", [{"totalItems": -1}, {"totalItems": True}, {"version": "2"}])
def test_conteo_mal_formado(red, hola, cambio):
    falso = act.crear_update_likes(BETO, {**act.likes(hola, 1, 1), **cambio})
    with pytest.raises(act.ActividadInvalida):
        red[A].procesar(falso, B)


def test_eliminar_borra_el_conteo_en_todos(red, hola):
    me_gusta(red, A, "ana", hola)
    red.hacer(B, red[B].eliminar("beto", hola))
    assert cantidades(red, hola) == [0] * 3


def test_carga_el_formato_anterior(red, hola):
    me_gusta(red, A, "ana", hola)
    datos = json.loads(json.dumps(volcar(red[A])))
    datos |= {"version": 2, "likes": {hola: [ANA]}}
    del datos["likes_version"], datos["likes_ajenos"]
    copia = cargar(datos, A)
    assert copia.likes([hola], "ana") == {hola: {"cantidad": 1, "le_gusta": True}}
