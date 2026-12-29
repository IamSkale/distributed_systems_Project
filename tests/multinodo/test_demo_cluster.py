"""Etapa M.7: el guion de `bluejay.demo --cluster` sobre el clúster simulado de tres nodos,
con el detector de fallos encendido y tiempos cortos."""

from __future__ import annotations

import asyncio
from dataclasses import replace

import pytest

from bluejay.demo_cluster import DemoCluster, recorrer_guion


@pytest.fixture
def config(config):
    return replace(config, periodo_detector=0.05, fallos_caida=2, intervalo_base=0.1)


def test_guion_de_la_entrega_2(crear_servidores):
    servidores = crear_servidores("alpha.local", "beta.local", "gamma.local")
    salida: list[str] = []
    demo = DemoCluster(servidores, imprimir=salida.append, timeout=15)
    asyncio.run(recorrer_guion(demo))
    texto = "\n".join(salida)
    assert "Hola desde beta (editado)" in texto
    assert "perfil de Caro visto por Ana en alpha.local: 0 publicaciones" in texto
    assert "Publicado con gamma caída" in texto
