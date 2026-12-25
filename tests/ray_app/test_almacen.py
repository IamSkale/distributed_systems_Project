"""`Almacen` (Etapa H, D20): SQLite sin Ray."""

from __future__ import annotations

import sqlite3

import pytest

from bluejay.dominio.modelos import Entrega
from bluejay.ray_app.almacen import Almacen


def entrega(n: int) -> Entrega:
    actividad = {"id": f"https://alpha.local/activities/{n}", "type": "Create", "actor": "x"}
    return Entrega("beta.local", actividad)


@pytest.fixture
def almacen(tmp_path):
    almacen = Almacen(tmp_path, "alpha.local")
    yield almacen
    almacen.cerrar()


def test_sobrevive_a_reabrir(tmp_path):
    primero = Almacen(tmp_path, "alpha.local")
    assert primero.leer_estado() is None
    assert primero.nueva_encarnacion() == 1
    primero.guardar("v1", [entrega(1), entrega(2)])
    primero.cerrar()

    segundo = Almacen(tmp_path, "alpha.local")
    assert segundo.leer_estado() == "v1"
    assert segundo.nueva_encarnacion() == 2
    assert [f.actividad for f in segundo.outbox()] == [entrega(1).actividad, entrega(2).actividad]
    segundo.cerrar()


def test_estado_y_entregas_son_una_transaccion(almacen):
    almacen.guardar("v1", [])
    invalida = entrega(2)
    object.__setattr__(invalida, "destino", None)  # viola NOT NULL a mitad de la transacción
    with pytest.raises(sqlite3.Error):
        almacen.guardar("v2", [entrega(1), invalida])
    assert almacen.leer_estado() == "v1"
    assert almacen.outbox() == []


def test_outbox_en_orden_y_por_lotes(almacen):
    almacen.guardar("v", [entrega(n) for n in range(5)])
    ids = [f.id for f in almacen.outbox()]
    assert ids == sorted(ids)
    assert [f.id for f in almacen.outbox(ids[1], 2)] == ids[2:4]


def test_confirmar_es_idempotente_y_no_reutiliza_ids(almacen):
    almacen.guardar("v", [entrega(1)])
    [fila] = almacen.outbox()
    almacen.confirmar([fila.id])
    almacen.confirmar([fila.id])
    assert almacen.outbox() == []
    almacen.guardar("v", [entrega(2)])
    # El entregador descarta ids ya vistos: reutilizar uno perdería la entrega.
    assert almacen.outbox()[0].id > fila.id


def test_exige_ruta_absoluta():
    with pytest.raises(ValueError, match="absoluto"):
        Almacen("data", "alpha.local")
