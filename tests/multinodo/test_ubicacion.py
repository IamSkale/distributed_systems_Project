"""G.2: cada servidor y su entregador viven en el nodo que ofrece el recurso de su dominio
(D19), son `detached` y `levantar_servidores` es idempotente (`get_if_exists`)."""

from __future__ import annotations

import subprocess
import sys

import pytest
import ray

from bluejay.ray_app.excepciones import ServidorSinNodo
from bluejay.ray_app.servidor_actor import (
    levantar_servidores,
    nombre_entregador,
    recurso_de,
)

DOMINIOS = ("alpha.local", "beta.local", "gamma.local")  # los del clúster de conftest.py


def _nodo_con_recurso(recurso: str) -> str:
    nodos = [n["NodeID"] for n in ray.nodes() if n["Alive"] and recurso in n["Resources"]]
    assert len(nodos) == 1, f"{recurso} tendría que estar en un solo nodo: {nodos}"
    return nodos[0]


def test_recurso_de():
    assert recurso_de("beta.local") == "bluejay_beta"
    assert recurso_de("mi-server.example.org") == "bluejay_mi_server"
    with pytest.raises(ValueError):
        recurso_de(".local")


def test_dominios_que_comparten_recurso_se_rechazan(cluster, namespace):
    with pytest.raises(ValueError, match="bluejay_beta"):
        levantar_servidores(("beta.local", "beta.org"), namespace=namespace, multinodo=True)


def test_cada_servidor_vive_en_su_nodo(crear_servidores, namespace):
    servidores = crear_servidores(*DOMINIOS)

    nodos_servidores = set()
    for dominio, servidor in servidores.items():
        esperado = _nodo_con_recurso(recurso_de(dominio))
        entregador = ray.get_actor(nombre_entregador(dominio), namespace=namespace)
        assert ray.get(servidor.nodo.remote()) == esperado
        # El entregador comparte nodo con su servidor: un dominio de fallo por dispositivo.
        assert ray.get(entregador.nodo.remote()) == esperado
        nodos_servidores.add(esperado)

    assert len(nodos_servidores) == len(DOMINIOS)


def test_levantar_dos_veces_devuelve_los_mismos_actores(crear_servidores):
    primeros = crear_servidores("alpha.local", "beta.local")
    ray.get(primeros["beta.local"].llamar.remote("registrar_usuario", "beto", "Beto"))

    # Lo que hará `bluejay.nodo` al reiniciar la web de un dispositivo: recuperar, no crear.
    segundos = crear_servidores("alpha.local", "beta.local")

    for dominio in primeros:
        assert segundos[dominio]._actor_id == primeros[dominio]._actor_id
    usuarios = ray.get(segundos["beta.local"].llamar.remote("usuarios"))
    assert [u["handle"] for u in usuarios] == ["@beto@beta.local"]


def test_sobreviven_al_driver_que_los_creo(cluster, crear_servidores, namespace):
    """`detached`: otro proceso (como la web de un dispositivo) crea el servidor y termina;
    el servidor sigue vivo, con su estado, y se recupera por nombre."""
    driver = f"""
import bluejay, ray
from bluejay.ray_app.servidor_actor import levantar_servidores
ray.init(address={cluster.address!r}, log_to_driver=False)
s = levantar_servidores(("beta.local",), namespace={namespace!r}, multinodo=True)
ray.get(s["beta.local"].llamar.remote("registrar_usuario", "beto", "Beto"))
"""
    subprocess.run([sys.executable, "-c", driver], check=True, timeout=120)

    # El proceso que los creó ya terminó. `crear_servidores` los recupera (y los libera
    # al final de la prueba).
    beta = crear_servidores("beta.local")["beta.local"]
    usuarios = ray.get(beta.llamar.remote("usuarios"))
    assert [u["handle"] for u in usuarios] == ["@beto@beta.local"]


def test_sin_nodo_con_el_recurso_falla_con_timeout(cluster, namespace):
    with pytest.raises(ServidorSinNodo, match="bluejay_delta"):
        levantar_servidores(
            ("delta.local",), namespace=namespace, multinodo=True, timeout_arranque=1.0
        )
    # El actor queda pendiente en el GCS (se ubicaría si se uniera un nodo con
    # `bluejay_delta`); se mata para no dejarlo en el clúster de las pruebas.
    ray.kill(ray.get_actor("delta.local", namespace=namespace))
    ray.kill(ray.get_actor(nombre_entregador("delta.local"), namespace=namespace))
