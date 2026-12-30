"""Servidores conectados en memoria para las pruebas del dominio."""

import pytest

from bluejay.transporte_local import RedLocal as Red


@pytest.fixture
def red() -> Red:
    """Tres servidores con un usuario cada uno."""
    red = Red("alpha.local", "beta.local", "gamma.local")
    red["alpha.local"].registrar_usuario("ana", "Ana")
    red["beta.local"].registrar_usuario("beto", "Beto")
    red["gamma.local"].registrar_usuario("caro", "Caro")
    return red
