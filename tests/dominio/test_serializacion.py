"""Ida y vuelta del estado del núcleo por JSON (Etapa H, D20), sin Ray."""

from __future__ import annotations

import json

import pytest

from bluejay.dominio import actividades as act
from bluejay.dominio.serializacion import EstadoIncompatible, cargar, volcar
from bluejay.dominio.servidor import ServidorBlueJay

ANA = "https://alpha.local/users/ana"


def ida_y_vuelta(servidor: ServidorBlueJay) -> ServidorBlueJay:
    return cargar(json.loads(json.dumps(volcar(servidor))), servidor.dominio)


@pytest.fixture
def red_con_todo(red):
    """Un estado que usa todas las estructuras del núcleo."""
    alpha, beta, gamma = red["alpha.local"], red["beta.local"], red["gamma.local"]
    alpha.registrar_usuario("dani", "Dani", protegida=True)
    red.hacer("alpha.local", alpha.seguir("ana", "@beto@beta.local"))
    red.hacer("gamma.local", gamma.seguir("caro", "@ana@alpha.local"))
    red.hacer("alpha.local", alpha.seguir("ana", "@dani@alpha.local"))  # queda pendiente
    hola = red.hacer("beta.local", beta.publicar("beto", "Hola 👋"))
    red.hacer("beta.local", beta.publicar("beto", "Privada", "followers"))
    borrada = red.hacer("beta.local", beta.publicar("beto", "Se borra"))
    red.hacer("beta.local", beta.eliminar("beto", borrada.uri))
    red.hacer("alpha.local", alpha.republicar("ana", hola.uri))
    red.hacer("alpha.local", alpha.dar_me_gusta("ana", hola.uri))
    red.hacer("beta.local", beta.editar("beto", hola.uri, "Hola editado 👋"))  # D25
    red.hacer("beta.local", beta.publicar("beto", "Para @ana@alpha.local", "direct"))  # D27
    red.hacer("gamma.local", gamma.bloquear("caro", "@beto@beta.local"))  # D26
    alpha.guardar_actor_remoto(beta.servir_actor("https://beta.local/users/beto"), "beta.local")
    # Una republicación que espera a su original (D12): beta no responde.
    otra = red.hacer("beta.local", beta.publicar("beto", "Otra"))
    red.desconectar("beta.local")
    red.hacer("alpha.local", alpha.republicar("ana", otra.uri))
    assert gamma.dependencias_pendientes() == [otra.uri]
    return red


def test_ida_y_vuelta_conserva_todo(red_con_todo):
    for servidor in red_con_todo.servidores.values():
        copia = ida_y_vuelta(servidor)
        # Se comparan todos los atributos: si se agrega uno y no se serializa, falla aquí.
        for nombre, valor in vars(servidor).items():
            if nombre == "_inicio":
                continue
            assert getattr(copia, nombre) == valor, nombre
        assert {u: li.volcar() for u, li in copia._inicio.items()} == {
            u: li.volcar() for u, li in servidor._inicio.items()
        }


def test_el_escenario_usa_todas_las_estructuras(red_con_todo):
    """Sin esto, la prueba anterior podría pasar comparando colecciones vacías."""
    usadas = {
        nombre
        for servidor in red_con_todo.servidores.values()
        for nombre, valor in vars(servidor).items()
        if valor
    }
    assert usadas == set(vars(ServidorBlueJay("alpha.local")))


def test_restaurado_sigue_deduplicando_y_respeta_tombstones(red):
    alpha, beta = red["alpha.local"], red["beta.local"]
    red.hacer("alpha.local", alpha.seguir("ana", "@beto@beta.local"))
    resultado = beta.publicar("beto", "Hola")
    create = resultado.entregas[0].actividad
    red.hacer("beta.local", resultado)
    red.hacer("beta.local", beta.eliminar("beto", resultado.valor.uri))

    copia = ida_y_vuelta(alpha)
    copia.procesar(create, "beta.local")  # el mismo Create, otra vez (D7)
    # Con otro ID, la deduplicación no lo cubre: lo frena el tombstone (D13).
    copia.procesar(act.crear_create(resultado.valor) | {"id": create["id"] + "x"}, "beta.local")

    assert copia.linea_inicio("ana") == []


def test_restaurado_es_independiente_del_original():
    alpha = ServidorBlueJay("alpha.local")
    alpha.registrar_usuario("ana", "Ana")
    copia = ida_y_vuelta(alpha)
    copia.publicar("ana", "Solo en la copia")
    assert alpha.linea_inicio("ana") == []


def test_rechaza_otra_version_u_otro_dominio():
    datos = volcar(ServidorBlueJay("alpha.local"))
    with pytest.raises(EstadoIncompatible, match="versión"):
        cargar(datos | {"version": 99}, "alpha.local")
    with pytest.raises(EstadoIncompatible, match="alpha.local"):
        cargar(datos, "beta.local")
