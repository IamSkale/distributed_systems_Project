"""`convergencia_esperada` y `Resumen` de `bluejay/medir.py` (sin Ray)."""

import pytest

from bluejay.medir import Resumen, convergencia_esperada
from bluejay.ray_app.config import ConfigRay

CONFIG = ConfigRay()  # intentos en 0, 1, 3, 7, 15 y 31 s desde la desconexión


@pytest.mark.parametrize(
    ("offline", "esperada", "perdidas"),
    [
        (0.5, 0.5, 0),  # próximo intento en 1 s
        (2, 1, 0),  # en 3 s
        (5, 2, 0),  # en 7 s
        (10, 5, 0),  # en 15 s
        (20, 11, 0),  # en 31 s, el último intento de la cabeza
        # A los 31 s la cabeza va a dead letter; la siguiente empieza su calendario de cero:
        # 31, 32, 34, 38, 46 s.
        (40, 6, 1),
    ],
)
def test_convergencia_esperada(offline, esperada, perdidas):
    assert convergencia_esperada(offline, CONFIG, k=5) == (pytest.approx(esperada), perdidas)


def test_se_pierden_todas_si_el_corte_es_muy_largo():
    assert convergencia_esperada(1000, CONFIG, k=2) == (None, 2)


def test_resumen_percentiles_por_rango_mas_cercano():
    resumen = Resumen.de([float(i) for i in range(1, 101)])  # 1..100
    assert (resumen.n, resumen.p50, resumen.p95, resumen.maximo) == (100, 50.0, 95.0, 100.0)
    assert resumen.promedio == pytest.approx(50.5)
    assert Resumen.de([7.0]).p95 == 7.0
