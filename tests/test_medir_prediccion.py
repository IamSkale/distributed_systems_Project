"""Pruebas de los cálculos de las mediciones."""

import pytest

from bluejay.medir import Resumen, convergencia_esperada
from bluejay.ray_app.config import ConfigRay

CONFIG = ConfigRay()


@pytest.mark.parametrize(
    ("offline", "esperada", "perdidas"),
    [
        (0.5, 0.5, 0),
        (2, 1, 0),
        (5, 2, 0),
        (10, 5, 0),
        (20, 11, 0),
        (40, 6, 1),
    ],
)
def test_convergencia_esperada(offline, esperada, perdidas):
    assert convergencia_esperada(offline, CONFIG, k=5) == (pytest.approx(esperada), perdidas)


def test_se_pierden_todas_si_el_corte_es_muy_largo():
    assert convergencia_esperada(1000, CONFIG, k=2) == (None, 2)


def test_resumen_percentiles_por_rango_mas_cercano():
    resumen = Resumen.de([float(i) for i in range(1, 101)])
    assert (resumen.n, resumen.p50, resumen.p95, resumen.maximo) == (100, 50.0, 95.0, 100.0)
    assert resumen.promedio == pytest.approx(50.5)
    assert Resumen.de([7.0]).p95 == 7.0
