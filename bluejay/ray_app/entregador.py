"""Actor que entrega actividades a otros servidores, con colas y reintentos."""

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
    id_outbox: int
    intentos: int = 0
    seq: int | None = None
    firma: str | None = None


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
        self._dead_letters: deque[DeadLetter] = deque(maxlen=config.maximo_dead_letters)
        self._total_dead_letters = 0
        self._caidos: set[str] = set()
        self._volvio: dict[str, asyncio.Event] = {}
        self._en_marcha = asyncio.Event()
        self._en_marcha.set()
        self._ultimo_id = 0
        self._por_confirmar: list[int] = []
        self._tarea_confirmaciones: asyncio.Task[None] | None = None

    # --- API ------------------------------------------------------------------------

    def nodo(self) -> str:
        """ID del nodo de Ray donde corre."""
        return ray.get_runtime_context().get_node_id()

    def pausar(self) -> None:
        self._en_marcha.clear()

    def reanudar(self) -> None:
        self._en_marcha.set()

    def encolar_lote(self, desde: int, filas: list[FilaOutbox], en_marcha: bool) -> int:
        """Encola las entregas siguientes y devuelve el último id aceptado."""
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

    # --- Detector de fallos --------------------------------------------------------

    def _evento_volvio(self, destino: str) -> asyncio.Event:
        return self._volvio.setdefault(destino, asyncio.Event())

    def marcar_caido(self, destino: str) -> None:
        self._caidos.add(destino)
        self._evento_volvio(destino).clear()

    def marcar_vivo(self, destino: str) -> None:
        self._caidos.discard(destino)
        self._evento_volvio(destino).set()

    async def _esperar(self, destino: str, segundos: float | None) -> None:
        """Espera un tiempo o hasta que el destino vuelva."""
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

    # --- Fin de una entrega ------------------------------------------------

    def _descartar(self, destino: str, pendiente: _Pendiente, motivo: str) -> None:
        self._dead_letters.append(DeadLetter(destino, pendiente.actividad, motivo))
        self._total_dead_letters += 1
        self._terminar(pendiente)

    def _terminar(self, pendiente: _Pendiente) -> None:
        self._por_confirmar.append(pendiente.id_outbox)
        if self._tarea_confirmaciones is None or self._tarea_confirmaciones.done():
            self._tarea_confirmaciones = asyncio.create_task(self._bucle_confirmaciones())

    async def _bucle_confirmaciones(self) -> None:
        """Avisa al servidor propio qué entregas terminaron."""
        while self._por_confirmar:
            ids = list(self._por_confirmar)
            try:
                servidor = self._directorio.resolver(self._dominio_propio)
                await asyncio.wait_for(servidor.confirmar.remote(ids), timeout=self._config.timeout)
            except Exception:  # noqa: BLE001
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
                await self._esperar(destino, None)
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
                    continue
                pendiente.intentos += 1
                if pendiente.intentos >= self._config.maximo_intentos:
                    motivo = f"máximo de intentos agotado ({error.__class__.__name__})"
                    cola.popleft()
                    self._descartar(destino, pendiente, motivo)
                else:
                    await self._esperar(destino, self._config.backoff(pendiente.intentos))
            except Exception as error:  # noqa: BLE001
                motivo = f"error inesperado ({error.__class__.__name__})"
                cola.popleft()
                self._descartar(destino, pendiente, motivo)
            else:
                cola.popleft()
                self._terminar(pendiente)
