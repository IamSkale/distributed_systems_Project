"""`EntregadorActor`: una cola FIFO acotada por destino, con reintentos y *dead letter* (D6).

Desacopla al `ServidorActor` de sus destinos (D4): `encolar` no espera nada. Por cada
destino hay un bucle propio (una `asyncio.Task`) que solo intenta la cabeza de su cola; el
resto de los destinos sigue avanzando aunque uno esté atascado.

Las colas viven en memoria. Si el servidor persiste (D20), cada entrega viene de una fila de
su *outbox*: el servidor las pasa en orden con `encolar_lote`, y este actor le avisa cuando
termina cada una (entregada o *dead letter*) para que borre la fila. Si este actor se
reinicia, el servidor lo nota y le vuelve a pasar lo no confirmado (D21).

Cada entrega lleva su número de secuencia hacia ese destino (D23) y su firma (D24), que el
servidor calculó al guardarla: este actor solo las transporta.

**Destinos caídos (D22).** El detector de fallos del servidor le avisa con `marcar_caido` y
`marcar_vivo`. Con un destino caído, un intento fallido **no se cuenta**: no tiene sentido
agotar los reintentos contra algo que se sabe caído, y lo encolado espera a que vuelva (la
cola sigue acotada: si se llena, *load shedding*). Al verlo vivo otra vez, el bucle de ese
destino se despierta de inmediato, sin esperar al próximo *backoff*.
"""

from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass
from typing import Any

import ray

from bluejay.dominio.actividades import ActividadInvalida
from bluejay.ray_app.almacen import FilaOutbox
from bluejay.ray_app.config import ConfigRay
from bluejay.ray_app.directorio import Directorio
from bluejay.ray_app.excepciones import ERRORES_TRANSPORTE


@dataclass(slots=True)
class _Pendiente:
    actividad: dict[str, Any]
    intentos: int = 0
    id_outbox: int | None = None  # None: encolada a mano, sin outbox
    seq: int | None = None  # número hacia este destino (D23)
    firma: str | None = None  # D24


@dataclass(frozen=True, slots=True)
class DeadLetter:
    destino: str
    actividad: dict[str, Any]
    motivo: str


@ray.remote(num_cpus=0)
class EntregadorActor:
    def __init__(self, dominio_propio: str, directorio: Directorio, config: ConfigRay) -> None:
        self._dominio_propio = dominio_propio
        self._directorio = directorio
        self._config = config
        self._colas: dict[str, deque[_Pendiente]] = {}
        self._tareas: dict[str, asyncio.Task[None]] = {}
        # Acotada (D30): con el tope lleno se olvidan las más viejas, que de todos modos
        # la reconciliación (D23) puede recuperar. `_total_dead_letters` las cuenta todas.
        self._dead_letters: deque[DeadLetter] = deque(maxlen=config.maximo_dead_letters)
        self._total_dead_letters = 0
        self._caidos: set[str] = set()  # según el detector del servidor (D22)
        self._volvio: dict[str, asyncio.Event] = {}  # se activa al ver vivo a un destino
        self._en_marcha = asyncio.Event()
        self._en_marcha.set()
        self._ultimo_id = 0  # id de outbox más alto que aceptó esta instancia (D21)
        self._por_confirmar: list[int] = []
        self._tarea_confirmaciones: asyncio.Task[None] | None = None

    # --- API ------------------------------------------------------------------------

    def nodo(self) -> str:
        """ID del nodo de Ray donde corre (D19: tiene que ser el mismo que el de su servidor)."""
        return ray.get_runtime_context().get_node_id()

    def iniciar(self) -> None:
        """No-op idempotente: los bucles de entrega arrancan solos al encolar."""

    def pausar(self) -> None:
        self._en_marcha.clear()

    def reanudar(self) -> None:
        self._en_marcha.set()

    def encolar(self, destino: str, actividad: dict[str, Any]) -> None:
        self._encolar(destino, _Pendiente(actividad))

    def encolar_lote(self, desde: int, filas: list[FilaOutbox], en_marcha: bool) -> int:
        """Acepta las filas que siguen a `desde` y devuelve el último id aceptado.

        Si `desde` no es el último que aceptó esta instancia, no acepta nada: el que
        devuelve le dice al servidor desde dónde seguir. Cubre los dos reinicios (D21):

        - se reinició este actor: devuelve 0 y el servidor reenvía todo lo no confirmado;
        - se reinició el servidor (o se perdió una respuesta): devuelve un id mayor, y lo
          que ya está en estas colas no se encola dos veces.
        """
        self.reanudar() if en_marcha else self.pausar()
        if desde == self._ultimo_id:
            for fila in filas:
                pendiente = _Pendiente(
                    fila.actividad, id_outbox=fila.id, seq=fila.seq, firma=fila.firma
                )
                self._encolar(fila.destino, pendiente)
                self._ultimo_id = fila.id
        return self._ultimo_id

    def _encolar(self, destino: str, pendiente: _Pendiente) -> None:
        cola = self._colas.setdefault(destino, deque())
        if len(cola) >= self._config.tamano_cola:
            self._descartar(destino, pendiente, "cola llena")
            return
        cola.append(pendiente)
        tarea = self._tareas.get(destino)
        if tarea is None or tarea.done():
            self._tareas[destino] = asyncio.create_task(self._bucle(destino))

    # --- Detector de fallos (D22) --------------------------------------------------------

    def _evento_volvio(self, destino: str) -> asyncio.Event:
        return self._volvio.setdefault(destino, asyncio.Event())

    def marcar_caido(self, destino: str) -> None:
        self._caidos.add(destino)
        self._evento_volvio(destino).clear()

    def marcar_vivo(self, destino: str) -> None:
        self._caidos.discard(destino)
        self._evento_volvio(destino).set()  # despierta al bucle aunque esté en un backoff

    def caidos(self) -> list[str]:
        return sorted(self._caidos)

    async def _esperar(self, destino: str, segundos: float | None) -> None:
        """Duerme `segundos` (o hasta que vuelva, si es `None`), pero se despierta en cuanto
        el detector ve vivo al destino."""
        evento = self._evento_volvio(destino)
        evento.clear()
        try:
            await asyncio.wait_for(evento.wait(), timeout=segundos)
        except TimeoutError:
            pass

    # --- Observabilidad ------------------------------------------------------------------

    def pendientes(self) -> list[dict[str, Any]]:
        return [
            {
                "destino": destino,
                "tipo": pendiente.actividad["type"],
                "id": pendiente.actividad["id"],
                "intentos": pendiente.intentos,
                "seq": pendiente.seq,
            }
            for destino, cola in self._colas.items()
            for pendiente in cola
        ]

    def dead_letters(self) -> list[dict[str, Any]]:
        return [
            {
                "destino": d.destino,
                "tipo": d.actividad["type"],
                "id": d.actividad["id"],
                "motivo": d.motivo,
            }
            for d in self._dead_letters
        ]

    def total_dead_letters(self) -> int:
        return self._total_dead_letters

    # --- Fin de una entrega (D20, D21) ------------------------------------------------

    def _descartar(self, destino: str, pendiente: _Pendiente, motivo: str) -> None:
        self._dead_letters.append(DeadLetter(destino, pendiente.actividad, motivo))
        self._total_dead_letters += 1
        self._terminar(pendiente)

    def _terminar(self, pendiente: _Pendiente) -> None:
        if pendiente.id_outbox is None:
            return
        self._por_confirmar.append(pendiente.id_outbox)
        if self._tarea_confirmaciones is None or self._tarea_confirmaciones.done():
            self._tarea_confirmaciones = asyncio.create_task(self._bucle_confirmaciones())

    async def _bucle_confirmaciones(self) -> None:
        """Avisa al servidor propio, sin frenar las entregas. Insiste hasta lograrlo: el
        servidor puede estar reiniciándose. Si este actor muere antes, la fila queda en el
        outbox y se entrega otra vez; el receptor descarta el duplicado (D7)."""
        while self._por_confirmar:
            ids = list(self._por_confirmar)
            try:
                servidor = self._directorio.resolver(self._dominio_propio)
                await asyncio.wait_for(servidor.confirmar.remote(ids), timeout=self._config.timeout)
            except Exception:  # noqa: BLE001 - confirmar es idempotente: siempre se reintenta
                self._directorio.invalidar(self._dominio_propio)
                await asyncio.sleep(self._config.intervalo_base)
            else:
                del self._por_confirmar[: len(ids)]

    # --- Bucle de entrega por destino ------------------------------------------------

    async def _bucle(self, destino: str) -> None:
        cola = self._colas[destino]
        while cola:
            await self._en_marcha.wait()
            if not cola:
                break
            if destino in self._caidos:
                await self._esperar(destino, None)  # no gasta intentos (D22)
                continue
            pendiente = cola[0]
            try:
                actor = self._directorio.resolver(destino)
                await asyncio.wait_for(
                    actor.inbox.remote(
                        pendiente.actividad, self._dominio_propio, pendiente.seq, pendiente.firma
                    ),
                    timeout=self._config.timeout,
                )
            except ActividadInvalida as error:
                cola.popleft()
                self._descartar(destino, pendiente, str(error))
            except ERRORES_TRANSPORTE as error:
                self._directorio.invalidar(destino)
                if destino in self._caidos:
                    continue  # se sabe caído: espera a que vuelva sin contar el intento
                pendiente.intentos += 1
                if pendiente.intentos >= self._config.maximo_intentos:
                    motivo = f"máximo de intentos agotado ({error.__class__.__name__})"
                    cola.popleft()
                    self._descartar(destino, pendiente, motivo)
                else:
                    await self._esperar(destino, self._config.backoff(pendiente.intentos))
            except Exception as error:  # noqa: BLE001 - ver comentario
                # Cualquier otro error del receptor (p. ej., un fallo inesperado al procesar)
                # no se arregla reintentando: se trata como *poison pill* (D6, Conf. 4). Si no
                # se capturara, la tarea de este destino moriría con la actividad todavía en
                # la cabeza y la cola quedaría trabada para siempre.
                motivo = f"error inesperado ({error.__class__.__name__})"
                cola.popleft()
                self._descartar(destino, pendiente, motivo)
            else:
                cola.popleft()
                self._terminar(pendiente)
