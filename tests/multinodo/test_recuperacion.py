"""Etapa H: se apaga un dispositivo con entregas pendientes y vuelve al clúster (D21).

Usa un nodo propio (`epsilon.local`) para no tocar los que comparten las demás pruebas.
"""

from __future__ import annotations

import time
from dataclasses import replace

import pytest
import ray

from bluejay.ray_app.servidor_actor import levantar_servidores, recurso_de
from tests.federacion.ayudas import config_paciente

EPSILON = "epsilon.local"


@pytest.fixture
def config(tmp_path):
    return replace(config_paciente(), directorio_datos=str(tmp_path), periodo_outbox=0.1)


@pytest.fixture
def dispositivo(cluster):
    """Enciende y apaga el dispositivo de epsilon."""

    class Dispositivo:
        nodo = None

        def encender(self) -> None:
            self.nodo = cluster.add_node(num_cpus=1, resources={recurso_de(EPSILON): 10})
            cluster.wait_for_nodes()

        def apagar(self) -> None:
            cluster.remove_node(self.nodo, allow_graceful=False)  # crash, no apagado ordenado
            self.nodo = None

    dispositivo = Dispositivo()
    dispositivo.encender()
    yield dispositivo
    if dispositivo.nodo is not None:
        dispositivo.apagar()


def esperar(condicion, timeout: float = 60.0) -> None:
    limite = time.monotonic() + timeout
    while True:
        try:
            if condicion():
                return
        except (ray.exceptions.RayActorError, ray.exceptions.GetTimeoutError):
            pass  # el nodo todavía no volvió
        assert time.monotonic() < limite, f"la condición no se cumplió en {timeout}s"
        time.sleep(0.1)


def test_el_dispositivo_vuelve_con_su_estado_y_converge(
    dispositivo, crear_servidores, namespace, config
):
    servidores = crear_servidores("alpha.local", EPSILON)
    alpha, epsilon = servidores["alpha.local"], servidores[EPSILON]

    def llamar(servidor, *args):
        return ray.get(servidor.llamar.remote(*args), timeout=2)

    def inicio_de_ana():
        linea = llamar(alpha, "linea_inicio", "ana")
        return [e.publicacion.contenido for e in reversed(linea)]

    llamar(alpha, "registrar_usuario", "ana", "Ana")
    llamar(epsilon, "registrar_usuario", "eva", "Eva")
    llamar(alpha, "seguir", "ana", "@eva@epsilon.local")
    esperar(lambda: llamar(alpha, "siguiendo", "ana"))

    ray.get(epsilon.set_online.remote(False))  # deja las entregas sin salir del dispositivo
    for contenido in ("Uno", "Dos"):
        llamar(epsilon, "publicar", "eva", contenido)

    dispositivo.apagar()
    # El resto del sistema sigue funcionando sin ese dispositivo.
    llamar(alpha, "publicar", "ana", "Sigo aquí")
    assert inicio_de_ana() == ["Sigo aquí"]

    dispositivo.encender()
    # Nadie vuelve a ejecutar `bluejay.nodo`: Ray reinicia los actores en su dispositivo.
    esperar(lambda: len(inicio_de_ana()) == 3)
    assert sorted(inicio_de_ana()) == ["Dos", "Sigo aquí", "Uno"]
    assert ray.get(epsilon.encarnacion.remote()) == 2
    assert [u["handle"] for u in llamar(epsilon, "usuarios")] == ["@eva@epsilon.local"]
    assert ray.get(epsilon.nodo.remote()) == dispositivo.nodo.node_id

    # Reabrir la web del dispositivo recupera el mismo servidor.
    otra_vez = levantar_servidores((EPSILON,), config, namespace, multinodo=True)[EPSILON]
    assert otra_vez._actor_id == epsilon._actor_id
