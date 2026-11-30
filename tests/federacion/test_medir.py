"""Los escenarios de `bluejay/medir.py` corren sobre actores de Ray y el informe se arma.

Con `config_paciente` los intentos son en 0; 0,1; 0,3; 0,7; 1,5 y 3,1 s: con gamma
offline 0,5 s, el próximo intento llega 0,2 s después de reconectar.
"""

import asyncio

import pytest

from bluejay.medir import (
    DOMINIOS,
    informe,
    medir_desconexion,
    medir_propagacion,
    preparar,
)
from tests.federacion.ayudas import config_paciente


@pytest.fixture
def config():
    return config_paciente()


def test_escenarios_e_informe(crear_servidores, config):
    async def cuerpo():
        # Un solo juego de servidores (el namespace es uno por prueba): al terminar la
        # propagación las colas están vacías, así que la desconexión empieza de cero.
        servidores = crear_servidores(*DOMINIOS)
        await preparar(servidores)
        propagacion = await medir_propagacion(servidores, 3, 4)  # cola de 5
        desconexion = await medir_desconexion(servidores, 0.5, 2, config)
        return propagacion, desconexion

    propagacion, desconexion = asyncio.run(cuerpo())

    for resumenes, n in ((propagacion.secuencial, 3), (propagacion.rafaga, 4)):
        assert set(resumenes) == {"alpha.local", "gamma.local"}
        assert all(r.n == n and 0 <= r.promedio <= r.p95 <= r.maximo for r in resumenes.values())

    assert desconexion.llegaron == 2
    assert desconexion.dead_letters == desconexion.perdidas_esperadas == 0
    assert desconexion.esperada == pytest.approx(0.2)
    # Medida con la hora de pared y la carga de la máquina: solo se exige que sea coherente.
    assert 0 < desconexion.convergencia < desconexion.esperada + 1.0

    texto = informe(propagacion, [desconexion], config, "uv run python -m bluejay.medir")
    assert texto.startswith("# Mediciones")
    assert "| 0.5 s | 2 | 2 |" in texto
