"""Etapa L: los escenarios automáticos de `bluejay.medir --cluster` sobre el clúster
simulado de tres nodos (en los dispositivos reales se corre igual)."""

from __future__ import annotations

import asyncio
from dataclasses import replace

from bluejay.medir_cluster import (
    informe,
    medir_desconexion,
    medir_propagacion,
    medir_rtt,
    preparar,
)


def test_escenarios_automaticos(crear_servidores, config, tmp_path):
    async def cuerpo():
        servidores = crear_servidores("alpha.local", "beta.local", "gamma.local")
        await preparar(servidores, "beta.local")
        rtt = await medir_rtt(servidores, n=5)
        propagacion = await medir_propagacion(servidores, "beta.local", 3)
        desconexion = await medir_desconexion(servidores, "beta.local", "gamma.local", 0.3, 2)
        return rtt, propagacion, desconexion

    rtt, propagacion, (convergencia, llegaron) = asyncio.run(cuerpo())
    assert set(rtt) == {"alpha.local", "beta.local", "gamma.local"}
    assert set(propagacion) == {"alpha.local", "gamma.local"}
    assert all(r.n == 3 and r.p50 > 0 for r in propagacion.values())
    assert llegaron == 2 and convergencia is not None

    texto = informe(
        {"alpha.local": "10.0.0.1"},
        rtt,
        propagacion,
        [(0.3, 2, convergencia, llegaron)],
        [],
        "beta.local",
        "gamma.local",
        replace(config, periodo_detector=1.0, periodo_reconciliacion=10.0),
        "uv run python -m bluejay.medir --cluster",
    )
    assert texto.startswith("# Mediciones entre dispositivos")
    assert "| 0.3 s | 2 | 2 |" in texto
