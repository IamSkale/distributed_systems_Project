"""Pruebas de bloqueos."""

from __future__ import annotations

import pytest

from bluejay.dominio import actividades as act
from bluejay.dominio.servidor import ErrorOperacion

ANA = "https://alpha.local/users/ana"
BETO = "https://beta.local/users/beto"
CARO = "https://gamma.local/users/caro"


def contenidos(linea):
    return [e.publicacion.contenido for e in linea]


@pytest.fixture
def se_siguen(red):
    """Ana y Beto se siguen mutuamente."""
    alpha, beta = red["alpha.local"], red["beta.local"]
    red.hacer("alpha.local", alpha.seguir("ana", "@beto@beta.local"))
    red.hacer("beta.local", beta.seguir("beto", "@ana@alpha.local"))
    red.hacer("beta.local", beta.publicar("beto", "Hola desde beta"))
    red.hacer("alpha.local", alpha.publicar("ana", "Hola desde alpha"))
    return alpha, beta


def test_bloquear_corta_el_seguimiento_en_los_dos_servidores(red, se_siguen):
    alpha, beta = se_siguen
    red.hacer("alpha.local", alpha.bloquear("ana", "@beto@beta.local"))

    assert alpha.seguidores("ana") == [] and alpha.siguiendo("ana") == []
    assert beta.seguidores("beto") == [] and beta.siguiendo("beto") == []
    assert red.tipos_entregados("beta.local")[-1] == "Block"


def test_lo_del_bloqueado_desaparece_y_no_vuelve(red, se_siguen):
    alpha, beta = se_siguen
    red.hacer("alpha.local", alpha.bloquear("ana", "@beto@beta.local"))
    assert contenidos(alpha.linea_inicio("ana")) == ["Hola desde alpha"]
    assert contenidos(beta.linea_inicio("beto")) == ["Hola desde beta"]
    with pytest.raises(ErrorOperacion):
        alpha.seguir("ana", "@beto@beta.local")
    with pytest.raises(ErrorOperacion):
        beta.seguir("beto", "@ana@alpha.local")


def test_el_perfil_queda_oculto_en_los_dos_sentidos(red, se_siguen):
    alpha, beta = se_siguen
    red.hacer("alpha.local", alpha.bloquear("ana", "@beto@beta.local"))
    assert beta.linea_perfil("@ana@alpha.local", visto_por="beto") == []
    assert alpha.linea_perfil("@beto@beta.local", visto_por="ana") == []
    assert alpha.perfil("@beto@beta.local", "ana")["bloqueado"] is True
    assert beta.perfil("@ana@alpha.local", "beto")["te_bloquea"] is True


def test_un_follow_del_bloqueado_se_rechaza(red):
    alpha = red["alpha.local"]
    red.hacer("alpha.local", alpha.bloquear("ana", "@beto@beta.local"))
    respuesta = alpha.procesar(act.crear_follow(BETO, ANA), "beta.local")
    assert [e.actividad["type"] for e in respuesta] == ["Reject"]
    assert alpha.seguidores("ana") == []


def test_republicacion_de_un_bloqueado_no_se_muestra(red):
    alpha, beta, gamma = red["alpha.local"], red["beta.local"], red["gamma.local"]
    red.hacer("gamma.local", gamma.seguir("caro", "@beto@beta.local"))
    red.hacer("beta.local", beta.seguir("beto", "@ana@alpha.local"))
    hola = red.hacer("alpha.local", alpha.publicar("ana", "Hola de Ana"))
    red.hacer("beta.local", beta.republicar("beto", hola.uri))
    assert [e.mostrada_por for e in gamma.linea_inicio("caro")] == [BETO]

    red.hacer("gamma.local", gamma.bloquear("caro", "@beto@beta.local"))
    assert gamma.linea_inicio("caro") == []


def test_desbloquear_no_restaura_los_seguimientos(red, se_siguen):
    alpha, beta = se_siguen
    red.hacer("alpha.local", alpha.bloquear("ana", "@beto@beta.local"))
    red.hacer("alpha.local", alpha.desbloquear("ana", "@beto@beta.local"))
    assert alpha.bloqueados("ana") == []
    assert beta.perfil("@ana@alpha.local", "beto")["te_bloquea"] is False
    assert alpha.siguiendo("ana") == []
    red.hacer("alpha.local", alpha.seguir("ana", "@beto@beta.local"))
    assert alpha.siguiendo("ana") == [BETO]


def test_bloquear_a_un_usuario_local(red):
    alpha = red["alpha.local"]
    alpha.registrar_usuario("dani", "Dani")
    alpha.seguir("dani", "@ana@alpha.local")
    alpha.publicar("ana", "Hola")
    assert len(alpha.linea_inicio("dani")) == 1
    resultado = alpha.bloquear("ana", "@dani@alpha.local")
    assert resultado.entregas == []
    assert alpha.linea_inicio("dani") == [] and alpha.seguidores("ana") == []


def test_no_se_puede_bloquear_a_uno_mismo(red):
    with pytest.raises(ErrorOperacion):
        red["alpha.local"].bloquear("ana", "@ana@alpha.local")


def test_bloquear_es_idempotente(red, se_siguen):
    alpha, _ = se_siguen
    red.hacer("alpha.local", alpha.bloquear("ana", "@beto@beta.local"))
    assert alpha.bloquear("ana", "@beto@beta.local").entregas == []
