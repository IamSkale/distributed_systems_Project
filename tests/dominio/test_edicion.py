"""Edición de publicaciones (Etapa K, D25), sin Ray."""

from __future__ import annotations

import pytest

from bluejay.dominio import actividades as act
from bluejay.dominio.actividades import ActividadInvalida
from bluejay.dominio.servidor import NoEncontrado


@pytest.fixture
def ana_sigue_a_beto(red):
    alpha, beta = red["alpha.local"], red["beta.local"]
    red.hacer("alpha.local", alpha.seguir("ana", "@beto@beta.local"))
    return alpha, beta


def contenidos(linea):
    return [e.publicacion.contenido for e in linea]


def test_la_edicion_llega_a_los_que_tienen_copia(red, ana_sigue_a_beto):
    alpha, beta = ana_sigue_a_beto
    hola = red.hacer("beta.local", beta.publicar("beto", "Hola"))
    editada = red.hacer("beta.local", beta.editar("beto", hola.uri, "Hola, editado"))

    assert editada.version == 2 and editada.editada is not None
    assert contenidos(alpha.linea_inicio("ana")) == ["Hola, editado"]
    assert alpha._publicaciones[hola.uri].version == 2
    assert red.tipos_entregados("alpha.local")[-1] == "Update"


def test_editar_no_cambia_el_orden_ni_duplica(red, ana_sigue_a_beto):
    alpha, beta = ana_sigue_a_beto
    vieja = red.hacer("beta.local", beta.publicar("beto", "Primera"))
    red.hacer("beta.local", beta.publicar("beto", "Segunda"))
    red.hacer("beta.local", beta.editar("beto", vieja.uri, "Primera (editada)"))
    # Se ordena por la hora de publicación, no por la de edición (D9).
    assert contenidos(alpha.linea_inicio("ana")) == ["Segunda", "Primera (editada)"]


def test_solo_el_autor_edita(red, ana_sigue_a_beto):
    alpha, beta = ana_sigue_a_beto
    hola = red.hacer("beta.local", beta.publicar("beto", "Hola"))
    with pytest.raises(NoEncontrado):
        alpha.editar("ana", hola.uri, "No es mía")


def test_un_update_de_otro_actor_es_invalido(red, ana_sigue_a_beto):
    alpha, beta = ana_sigue_a_beto
    hola = red.hacer("beta.local", beta.publicar("beto", "Hola"))
    update = act.crear_update(beta._publicaciones[hola.uri])
    update["actor"] = "https://beta.local/users/otro"
    with pytest.raises(ActividadInvalida):
        alpha.procesar(update, "beta.local")


def test_una_edicion_vieja_no_pisa_a_la_nueva(red, ana_sigue_a_beto):
    """Las ediciones pueden llegar desordenadas (otro transporte, reconciliación): gana la
    versión mayor, sin mirar relojes (D25, Conf. 6)."""
    alpha, beta = ana_sigue_a_beto
    hola = red.hacer("beta.local", beta.publicar("beto", "v1"))
    v2 = beta.editar("beto", hola.uri, "v2")
    v3 = beta.editar("beto", hola.uri, "v3")
    alpha.procesar(v3.entregas[0].actividad, "beta.local")
    alpha.procesar(v2.entregas[0].actividad, "beta.local")
    assert contenidos(alpha.linea_inicio("ana")) == ["v3"]


def test_el_tombstone_gana_sobre_la_edicion(red, ana_sigue_a_beto):
    """Caso límite de `plan.md` 10.4: edición y eliminación concurrentes."""
    alpha, beta = ana_sigue_a_beto
    hola = red.hacer("beta.local", beta.publicar("beto", "Hola"))
    update = beta.editar("beto", hola.uri, "Editada").entregas[0].actividad
    red.hacer("beta.local", beta.eliminar("beto", hola.uri))
    alpha.procesar(update, "beta.local")  # llega tarde, después del Delete
    assert alpha.linea_inicio("ana") == []
    assert hola.uri not in alpha._publicaciones


def test_un_update_sin_original_vale_como_create(red, ana_sigue_a_beto):
    """Si el `Create` se perdió (dead letter), la edición trae el `Note` entero."""
    alpha, beta = ana_sigue_a_beto
    hola = beta.publicar("beto", "Hola")  # el Create no se entrega
    update = beta.editar("beto", hola.valor.uri, "Hola (editada)").entregas[0].actividad
    alpha.procesar(update, "beta.local")
    assert contenidos(alpha.linea_inicio("ana")) == ["Hola (editada)"]


def test_una_edicion_no_cambia_la_visibilidad(red, ana_sigue_a_beto):
    alpha, beta = ana_sigue_a_beto
    privada = red.hacer("beta.local", beta.publicar("beto", "Privada", "followers"))
    update = beta.editar("beto", privada.uri, "Ahora pública").entregas[0].actividad
    update["object"]["visibility"] = "public"
    with pytest.raises(ActividadInvalida):
        alpha.procesar(update, "beta.local")


def test_la_edicion_llega_a_quien_pidio_el_original(red, ana_sigue_a_beto):
    """Gamma obtuvo el original por *pull* (D12): también recibe la edición."""
    alpha, beta = ana_sigue_a_beto
    gamma = red["gamma.local"]
    red.hacer("gamma.local", gamma.seguir("caro", "@ana@alpha.local"))
    hola = red.hacer("beta.local", beta.publicar("beto", "Hola"))
    red.hacer("alpha.local", alpha.republicar("ana", hola.uri))
    red.hacer("beta.local", beta.editar("beto", hola.uri, "Hola (editada)"))
    assert contenidos(gamma.linea_inicio("caro")) == ["Hola (editada)"]


def test_cambio_de_perfil_refresca_la_cache_remota(red, ana_sigue_a_beto):
    alpha, beta = ana_sigue_a_beto
    alpha.guardar_actor_remoto(beta.servir_actor("https://beta.local/users/beto"), "beta.local")
    red.hacer("beta.local", beta.actualizar_perfil("beto", nombre="Beto B."))
    assert alpha.nombres(["https://beta.local/users/beto"]) == {
        "https://beta.local/users/beto": "Beto B."
    }
