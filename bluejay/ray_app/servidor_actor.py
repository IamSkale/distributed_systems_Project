"""`ServidorActor`: envuelve un `ServidorBlueJay` (D2) como actor asíncrono de Ray.

Cada operación llama al núcleo (síncrono, puro) y encola en su `EntregadorActor` las
entregas que el núcleo devuelve, sin esperarlas (D4). La resolución de dependencias (D12)
corre en una tarea de fondo para no bloquear el `inbox` que la originó.

**Persistencia (Etapa H, D20, D21).** Con `ConfigRay.directorio_datos`, cada cambio de estado
y las entregas que genera se guardan en una transacción de SQLite **antes** de responder. No
hay ningún `await` entre modificar el núcleo y guardar (`_guardar`), así que ninguna otra
llamada ve un estado que todavía no está en disco. Las entregas llegan al entregador desde
el *outbox*, por un único bucle (`_bucle_outbox`): eso conserva el orden FIFO (D6) aunque se
reinicie cualquiera de los dos actores. Al reiniciarse, el constructor recupera el estado.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import sqlite3
import time
from typing import Any

import ray
from ray.actor import ActorHandle
from ray.exceptions import ActorUnavailableError, RayActorError

from bluejay.dominio.actividades import ActividadInvalida
from bluejay.dominio.modelos import Entrega, dominio_de
from bluejay.dominio.serializacion import cargar, volcar
from bluejay.dominio.servidor import Resultado, ServidorBlueJay
from bluejay.ray_app.almacen import Almacen
from bluejay.ray_app.config import ConfigRay
from bluejay.ray_app.directorio import Directorio
from bluejay.ray_app.entregador import EntregadorActor
from bluejay.ray_app.excepciones import (
    ERRORES_TRANSPORTE,
    ServidorNoDisponible,
    ServidorSinNodo,
)

# Métodos de `ServidorBlueJay` que pueden invocarse por `llamar` (los de federación quedan
# fuera: tienen su propio método en el actor). Debe coincidir con `bluejay.web.backend.METODOS`;
# se duplica a propósito para que `ray_app` no dependa del paquete `web` (dirección de
# dependencia: web -> ray_app, nunca al revés).
METODOS = frozenset(
    {
        "registrar_usuario",
        "usuarios",
        "perfil",
        "nombres",
        "publicar",
        "eliminar",
        "republicar",
        "deshacer_republicacion",
        "seguir",
        "dejar_de_seguir",
        "solicitudes",
        "seguidores",
        "siguiendo",
        "aceptar",
        "rechazar",
        "linea_inicio",
        "linea_perfil",
        "estado",
        "dar_me_gusta",
        "likes",
    }
)

# Los que no cambian nada y por eso no se guardan (D20). Un método nuevo que no se agregue
# aquí se guarda: olvidarlo cuesta una escritura de más, no un dato perdido.
METODOS_LECTURA = frozenset(
    {
        "usuarios",
        "perfil",
        "nombres",
        "solicitudes",
        "seguidores",
        "siguiendo",
        "linea_inicio",
        "linea_perfil",
        "estado",
        "likes",
    }
)

LOTE_OUTBOX = 200  # filas del outbox por llamada al entregador

_log = logging.getLogger(__name__)


@ray.remote(num_cpus=0)
class ServidorActor:
    def __init__(
        self, dominio: str, directorio: Directorio, entregador: ActorHandle, config: ConfigRay
    ) -> None:
        self._dominio = dominio
        self._directorio = directorio
        self._entregador = entregador
        self._config = config
        self._online = True
        self._tarea_dependencias: asyncio.Task[None] | None = None
        self._hay_dependencias_nuevas = asyncio.Event()
        self._intentos_dependencia: dict[str, int] = {}
        self._proximo_intento_dependencia: dict[str, float] = {}  # reloj de asyncio

        self._almacen: Almacen | None = None
        self._encarnacion = 1
        self._ultimo_enviado = 0  # último id del outbox que aceptó el entregador
        self._hay_salida = asyncio.Event()
        if config.directorio_datos is None:
            self._nucleo = ServidorBlueJay(dominio, limite_caracteres=config.limite_caracteres)
            return
        self._almacen = Almacen(config.directorio_datos, dominio)
        guardado = self._almacen.leer_estado()
        if guardado is None:
            self._nucleo = ServidorBlueJay(dominio, limite_caracteres=config.limite_caracteres)
            guardado = self._serializar()
            self._almacen.guardar(guardado, [])
        else:
            self._nucleo = self._deserializar(guardado)
        self._guardado = guardado  # el último estado que está en disco
        self._encarnacion = self._almacen.nueva_encarnacion()
        self._tarea_outbox = asyncio.create_task(self._bucle_outbox())
        if self._nucleo.dependencias_pendientes():
            self._despertar_dependencias()

    # --- Persistencia (D20, D21) --------------------------------------------------------

    def _serializar(self) -> str:
        return json.dumps(volcar(self._nucleo), ensure_ascii=False, separators=(",", ":"))

    def _deserializar(self, texto: str) -> ServidorBlueJay:
        return cargar(json.loads(texto), self._dominio, self._config.limite_caracteres)

    def _guardar(self, entregas: list[Entrega] | None = None) -> None:
        """Guarda el estado y las entregas nuevas en una transacción, antes de confirmar.

        Es síncrono a propósito: se llama justo después de modificar el núcleo, sin
        `await` en el medio (D17). Si el disco falla, el núcleo vuelve al último estado
        guardado y la operación falla con `ServidorNoDisponible`: no se confirma nada que
        no esté en disco, y un remitente remoto lo reintenta (D6).
        """
        if self._almacen is None:
            return
        estado = self._serializar()
        if estado == self._guardado and not entregas:
            return
        try:
            self._almacen.guardar(estado, entregas or [])
        except sqlite3.Error as error:
            self._nucleo = self._deserializar(self._guardado)
            raise ServidorNoDisponible(f"{self._dominio} no pudo guardar: {error}") from error
        self._guardado = estado

    async def _bucle_outbox(self) -> None:
        """Pasa el outbox al entregador: cuando hay filas nuevas y cada `periodo_outbox`,
        para notar que el entregador se reinició y perdió sus colas."""
        while True:
            self._hay_salida.clear()
            try:
                await self._vaciar_outbox()
            except (*ERRORES_TRANSPORTE, sqlite3.Error) as error:
                _log.warning("%s: outbox sin entregar todavía (%r)", self._dominio, error)
                await asyncio.sleep(self._config.periodo_outbox)
                continue
            try:
                await asyncio.wait_for(self._hay_salida.wait(), timeout=self._config.periodo_outbox)
            except TimeoutError:
                pass

    async def _vaciar_outbox(self) -> None:
        assert self._almacen is not None
        while True:
            desde = self._ultimo_enviado
            filas = self._almacen.outbox(desde, LOTE_OUTBOX)
            self._ultimo_enviado = await asyncio.wait_for(
                self._entregador.encolar_lote.remote(desde, filas, self._online),
                timeout=self._config.timeout,
            )
            esperado = filas[-1].id if filas else desde
            if self._ultimo_enviado == esperado and len(filas) < LOTE_OUTBOX:
                return

    async def confirmar(self, ids: list[int]) -> None:
        """El entregador terminó con esas entregas (entregadas o *dead letter*)."""
        if self._almacen is not None:
            self._almacen.confirmar(ids)

    async def encarnacion(self) -> int:
        """Cuántas veces arrancó este servidor con esta base (D21, D22)."""
        return self._encarnacion

    # --- Utilidades -------------------------------------------------------------------

    def _exigir_online(self) -> None:
        if not self._online:
            raise ServidorNoDisponible(f"{self._nucleo.dominio} está offline")

    async def _encolar_entregas(self, entregas: list[Entrega]) -> None:
        if not entregas:
            return
        if self._almacen is not None:
            self._hay_salida.set()  # ya están en el outbox: las pasa `_bucle_outbox`
        else:
            await asyncio.gather(
                *(self._entregador.encolar.remote(e.destino, e.actividad) for e in entregas)
            )

    def _despertar_dependencias(self) -> None:
        self._hay_dependencias_nuevas.set()
        if self._tarea_dependencias is None or self._tarea_dependencias.done():
            self._tarea_dependencias = asyncio.create_task(self._bucle_dependencias())

    # --- API local (D2) ----------------------------------------------------------------

    async def llamar(self, metodo: str, *args: Any, **kwargs: Any) -> Any:
        if metodo not in METODOS:
            raise ValueError(f"Método no permitido: {metodo!r}")
        valor = getattr(self._nucleo, metodo)(*args, **kwargs)
        if metodo not in METODOS_LECTURA:
            self._guardar(valor.entregas if isinstance(valor, Resultado) else None)
        if isinstance(valor, Resultado):
            await self._encolar_entregas(valor.entregas)
            valor = valor.valor
        return valor

    # --- Federación: lo que llega de otros servidores ----------------------------------

    async def inbox(self, actividad: Any, dominio_remitente: str) -> None:
        self._exigir_online()
        entregas = self._nucleo.procesar(actividad, dominio_remitente)
        self._guardar(entregas)
        await self._encolar_entregas(entregas)
        if self._nucleo.dependencias_pendientes():
            self._despertar_dependencias()

    async def obtener_objeto(self, uri: str, dominio_solicitante: str) -> dict[str, Any] | None:
        self._exigir_online()
        objeto = self._nucleo.servir_objeto(uri, dominio_solicitante)
        self._guardar()  # quién la pidió: a ese servidor le tocará el `Delete` (D13)
        return objeto

    async def obtener_actor(self, uri: str) -> dict[str, Any] | None:
        self._exigir_online()
        return self._nucleo.servir_actor(uri)

    async def guardar_actor_remoto(self, persona: Any, origen: str) -> Any:
        actor = self._nucleo.guardar_actor_remoto(persona, origen)
        self._guardar()
        return actor

    # --- Resolución de dependencias (D12) -----------------------------------------------

    async def _bucle_dependencias(self) -> None:
        """Pide cada original pendiente a su origen; los que fallan esperan con *backoff*
        (D12) sin frenar a los demás. Un `Announce` nuevo despierta el bucle antes de tiempo."""
        bucle = asyncio.get_running_loop()
        while True:
            pendientes = self._nucleo.dependencias_pendientes()
            self._olvidar_dependencias_resueltas(pendientes)
            if not pendientes:
                return
            self._hay_dependencias_nuevas.clear()
            for uri in pendientes:
                if self._proximo_intento_dependencia.get(uri, 0.0) <= bucle.time():
                    await self._resolver_dependencia(uri)
            if not self._nucleo.dependencias_pendientes():
                continue
            proximos = [
                self._proximo_intento_dependencia.get(uri, 0.0)
                for uri in self._nucleo.dependencias_pendientes()
            ]
            espera = max(min(proximos) - bucle.time(), 0.0)
            try:
                await asyncio.wait_for(self._hay_dependencias_nuevas.wait(), timeout=espera)
            except TimeoutError:
                pass

    def _olvidar_dependencias_resueltas(self, pendientes: list[str]) -> None:
        """Limpia los contadores de dependencias que ya no están pendientes (por ejemplo,
        porque llegó un `Undo` o un `Delete` mientras se esperaba el original)."""
        vigentes = set(pendientes)
        for registro in (self._intentos_dependencia, self._proximo_intento_dependencia):
            for uri in [u for u in registro if u not in vigentes]:
                del registro[uri]

    async def _resolver_dependencia(self, uri: str) -> None:
        origen = dominio_de(uri)
        try:
            actor = self._directorio.resolver(origen)
            objeto = await asyncio.wait_for(
                actor.obtener_objeto.remote(uri, self._nucleo.dominio),
                timeout=self._config.timeout,
            )
        except ERRORES_TRANSPORTE:
            self._directorio.invalidar(origen)
            self._posponer_dependencia(uri)
            return
        # Al volver del `await` el núcleo decide con su estado actual (D17): si mientras
        # tanto llegó un `Undo` o un `Delete`, `recibir_objeto` descarta el original.
        try:
            if objeto is None:
                self._nucleo.descartar_dependencia(uri)
            else:
                try:
                    self._nucleo.recibir_objeto(objeto, origen)
                except ActividadInvalida:
                    self._nucleo.descartar_dependencia(uri)
            self._guardar()
        except ServidorNoDisponible:  # falló el disco: la dependencia sigue pendiente
            self._posponer_dependencia(uri)

    def _posponer_dependencia(self, uri: str) -> None:
        """Cuenta un intento fallido; al agotarlos, abandona la dependencia (D12)."""
        intentos = self._intentos_dependencia.get(uri, 0) + 1
        self._intentos_dependencia[uri] = min(intentos, self._config.maximo_intentos)
        self._proximo_intento_dependencia[uri] = (
            asyncio.get_running_loop().time()
            + self._config.backoff(self._intentos_dependencia[uri])
        )
        if intentos >= self._config.maximo_intentos:
            self._nucleo.descartar_dependencia(uri)
            try:
                self._guardar()
            except ServidorNoDisponible:
                pass  # sigue pendiente: se vuelve a intentar tras la espera

    # --- Disponibilidad y observabilidad -------------------------------------------------

    async def ping(self) -> bool:
        return True

    async def nodo(self) -> str:
        """ID del nodo de Ray donde corre este servidor (D19: observabilidad y pruebas)."""
        return ray.get_runtime_context().get_node_id()

    async def online(self) -> bool:
        return self._online

    async def set_online(self, online: bool) -> None:
        self._online = online
        try:
            if online:
                await self._entregador.reanudar.remote()
            else:
                await self._entregador.pausar.remote()
        except RayActorError:
            if self._almacen is None:
                raise
            # Se está reiniciando (D21): cada lote del outbox lleva el modo vigente.
        self._hay_salida.set()  # reafirma el modo aunque se cruzara con un lote en vuelo

    async def estado(self) -> dict[str, Any]:
        return self._nucleo.estado()

    async def transporte(self) -> dict[str, Any]:
        pendientes, dead_letters = await asyncio.gather(
            self._entregador.pendientes.remote(), self._entregador.dead_letters.remote()
        )
        return {"pendientes": pendientes, "dead_letters": dead_letters}

    async def entregador(self) -> ActorHandle:
        """Handle de su entregador (observabilidad y pruebas de fallos)."""
        return self._entregador

    async def destruir(self) -> None:
        """Termina su `EntregadorActor`: nada externo lo referencia por nombre, así que
        quien crea el par con `levantar_servidores` es quien debe pedir que se libere."""
        ray.kill(self._entregador)


PREFIJO_RECURSO = "bluejay_"


def recurso_de(dominio: str) -> str:
    """Recurso propio del nodo que aloja a `dominio` (D19): `beta.local` -> `bluejay_beta`.

    Se usa la primera etiqueta del dominio porque es lo que se escribe a mano en
    `ray start --resources=...` en cada dispositivo. Los caracteres que no son letras,
    dígitos ni `_` se cambian por `_`. Dos dominios con la misma primera etiqueta
    (`beta.local` y `beta.org`) comparten recurso: `levantar_servidores` lo rechaza.
    """
    etiqueta = dominio.split(".", 1)[0]
    if not etiqueta:
        raise ValueError(f"Dominio inválido: {dominio!r}")
    return PREFIJO_RECURSO + re.sub(r"[^0-9A-Za-z_]", "_", etiqueta)


def nombre_entregador(dominio: str) -> str:
    """Nombre del `EntregadorActor` de `dominio` en modo multinodo. `get_if_exists`
    necesita un nombre; el `:` evita que choque con el de un `ServidorActor` (un dominio
    no puede tenerlo)."""
    return f"entregador:{dominio}"


def levantar_servidores(
    dominios: tuple[str, ...],
    config: ConfigRay | None = None,
    namespace: str = "bluejay",
    *,
    multinodo: bool = False,
    timeout_arranque: float = 30.0,
) -> dict[str, ActorHandle]:
    """Crea (o, en modo multinodo, recupera) un `ServidorActor` y su `EntregadorActor`
    por cada dominio.

    Solo el `ServidorActor` se registra con el nombre del dominio (D16): es lo único que
    otros servidores resuelven. Devuelve los handles ya listos (`ping` respondido), para
    evitar la carrera entre crear un actor con nombre y que el registro en el GCS esté
    disponible para quien lo resuelva después.

    - `multinodo=False` (Entrega 1): los actores pertenecen al *driver* que los crea y
      mueren con él; Ray los ubica donde quiera (en la práctica, el único nodo).
    - `multinodo=True` (Entrega 2, D19): los dos actores de un dominio piden el recurso
      `recurso_de(dominio)`, así que Ray solo puede ubicarlos en el dispositivo de ese
      servidor (y el entregador queda junto a su servidor: un dominio de fallo por
      dispositivo, Conf. 3). Son `detached`: sobreviven al proceso que los creó (la web
      del dispositivo puede reiniciarse sin perder el servidor). Con `get_if_exists`, si
      ya existen se devuelven los mismos, de modo que llamar dos veces es idempotente;
      ojo: en ese caso se ignoran `config` y los demás argumentos del constructor.

    Con `config.directorio_datos` (D20, D21), los dos actores llevan `max_restarts=-1`: si
    mueren, Ray los reinicia cuando haya un nodo con su recurso y el servidor recupera su
    estado. Sin persistencia no se reinician: volverían vacíos. Solo se admite con
    `multinodo=True`: si no son `detached`, la única referencia al entregador es la de su
    servidor, y al morir este Ray destruye al entregador para siempre en vez de conservarlo.

    Si algún servidor no responde en `timeout_arranque` segundos se lanza
    `ServidorSinNodo` (D17). En modo multinodo el actor queda pendiente en el GCS y se
    ubicará solo si después se une un nodo con su recurso.
    """
    config = config or ConfigRay()
    if config.directorio_datos is not None and not multinodo:
        raise ValueError("La persistencia (directorio_datos) requiere multinodo=True")
    if multinodo:
        recursos = [recurso_de(d) for d in dominios]
        repetidos = {r for r in recursos if recursos.count(r) > 1}
        if repetidos:
            raise ValueError(f"Dominios que comparten recurso de nodo: {sorted(repetidos)}")
    directorio = Directorio(namespace)
    servidores: dict[str, ActorHandle] = {}
    for dominio in dominios:
        opciones_entregador: dict[str, Any] = {"namespace": namespace}
        opciones_servidor: dict[str, Any] = {"name": dominio, "namespace": namespace}
        if config.directorio_datos is not None:
            opciones_entregador["max_restarts"] = -1
            opciones_servidor["max_restarts"] = -1
        if multinodo:
            fijar = {
                "resources": {recurso_de(dominio): 1},
                "lifetime": "detached",
                "get_if_exists": True,
            }
            opciones_entregador |= fijar | {"name": nombre_entregador(dominio)}
            opciones_servidor |= fijar
        entregador = EntregadorActor.options(**opciones_entregador).remote(
            dominio, directorio, config
        )
        servidor = ServidorActor.options(**opciones_servidor).remote(
            dominio, directorio, entregador, config
        )
        servidores[dominio] = servidor
    _esperar_arranque(servidores, timeout_arranque, multinodo)
    return servidores


def _esperar_arranque(servidores: dict[str, ActorHandle], timeout: float, multinodo: bool) -> None:
    limite = time.monotonic() + timeout
    faltan = dict(servidores)
    while faltan:
        pings = {s.ping.remote(): dominio for dominio, s in faltan.items()}
        restante = max(limite - time.monotonic(), 0.0)
        listos, _ = ray.wait(list(pings), num_returns=len(pings), timeout=restante)
        for ref in listos:
            try:
                ray.get(ref)  # propaga un error del constructor, si lo hubo
            except ActorUnavailableError:
                continue  # reiniciándose (D21), p. ej., su nodo acaba de volver
            del faltan[pings[ref]]
        if time.monotonic() >= limite:
            break
        if faltan:
            time.sleep(0.1)
    if not faltan:
        return
    detalle = (
        "¿algún nodo del clúster ofrece su recurso? ("
        + ", ".join(f"{d}: {recurso_de(d)}" for d in sorted(faltan))
        + "; ver `ray status`)"
        if multinodo
        else "¿el clúster tiene recursos libres?"
    )
    raise ServidorSinNodo(f"No arrancaron en {timeout:g} s: {', '.join(sorted(faltan))}. {detalle}")
