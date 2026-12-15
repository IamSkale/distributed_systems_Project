"""Fixtures de la Etapa G (G.7): un clúster de Ray de tres nodos simulado en esta máquina
con `ray.cluster_utils.Cluster`, cada nodo con el recurso propio de un dominio (D19).

Mismos nombres de *fixture* que `tests/federacion/conftest.py` (`namespace`, `config`,
`crear_servidores`): así las pruebas de los flujos federados se reutilizan tal cual, solo
que cada servidor vive en su propio nodo.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterable

import pytest
import ray
from ray.actor import ActorHandle
from ray.cluster_utils import Cluster

from bluejay.ray_app.config import ConfigRay, config_pruebas
from bluejay.ray_app.servidor_actor import levantar_servidores, recurso_de

DOMINIOS = ("alpha.local", "beta.local", "gamma.local")
# Holgado: cada prueba crea y destruye dos actores por dominio, y cada uno pide 1.
CAPACIDAD_RECURSO = 100


@pytest.fixture(scope="session")
def cluster() -> Iterable[Cluster]:
    # Si otra carpeta de pruebas dejó un `ray.init` local en este proceso, se cierra:
    # el driver tiene que conectarse a este clúster.
    ray.shutdown()
    primero, *resto = DOMINIOS
    cluster = Cluster(
        initialize_head=True,
        head_node_args={"num_cpus": 1, "resources": {recurso_de(primero): CAPACIDAD_RECURSO}},
    )
    for dominio in resto:
        cluster.add_node(num_cpus=1, resources={recurso_de(dominio): CAPACIDAD_RECURSO})
    cluster.wait_for_nodes()
    ray.init(address=cluster.address, log_to_driver=False)
    yield cluster
    ray.shutdown()
    cluster.shutdown()


@pytest.fixture
def namespace() -> str:
    return f"multinodo-{uuid.uuid4()}"


@pytest.fixture
def config() -> ConfigRay:
    return config_pruebas()


@pytest.fixture
def crear_servidores(cluster: Cluster, namespace: str, config: ConfigRay) -> Iterable:
    creados: list[dict[str, ActorHandle]] = []

    def _crear(*dominios: str) -> dict[str, ActorHandle]:
        servidores = levantar_servidores(dominios, config, namespace, multinodo=True)
        creados.append(servidores)
        return servidores

    yield _crear

    # Los actores son `detached`: si no se matan, sobreviven a la prueba (y a este proceso).
    for servidores in creados:
        for actor in servidores.values():
            try:
                ray.get(actor.destruir.remote(), timeout=10)
            except Exception:  # noqa: BLE001 - mejor esfuerzo al limpiar
                pass
            ray.kill(actor)
