"""`ServidorActor`: envuelve un `ServidorBlueJay` (D2) como actor asíncrono de Ray.

Cada operación llama al núcleo (síncrono, puro) y encola en su `EntregadorActor` las
entregas que el núcleo devuelve, sin esperarlas (D4). La resolución de dependencias (D12)
corre en una tarea de fondo para no bloquear el `inbox` que la originó.

**Persistencia (Etapa H, D20, D21).** Cada cambio de estado y las entregas que genera se
guardan en una transacción de SQLite **antes** de responder. No hay ningún `await` entre
modificar el núcleo y guardar (`_guardar`), así que ninguna otra llamada ve un estado que
todavía no está en disco. Las entregas llegan al entregador desde el *outbox*, por un único
bucle (`_bucle_outbox`): eso conserva el orden FIFO (D6) aunque se reinicie cualquiera de
los dos actores. Sin `ConfigRay.directorio_datos`, el *outbox* es una base SQLite en memoria:
el mismo camino de código, sin persistir el estado.

**Firmas y secuencias (Etapas I y J, D23, D24).** Al guardar una entrega se le asigna el
siguiente número de la secuencia hacia su destino y se firma junto con ese número. El
`inbox` verifica la firma con la clave pública del remitente y anota el número: si queda un
hueco, pide reconciliar.

**Tareas de fondo:** el *outbox*, las dependencias (D12), el detector de fallos (D22), la
reconciliación periódica (D23) y la poda (D30).
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import sqlite3
import time
from collections.abc import Coroutine
from datetime import timedelta
from typing import Any

import ray
from ray.actor import ActorHandle
from ray.exceptions import ActorUnavailableError, RayActorError

from bluejay.dominio.actividades import ActividadInvalida
from bluejay.dominio.detector import DetectorFallos, Evento
from bluejay.dominio.firmas import Firmante, canonico, generar_clave, verificar
from bluejay.dominio.modelos import Entrega, dominio_de
from bluejay.dominio.reconciliacion import RegistroEntrada
from bluejay.dominio.serializacion import cargar, volcar
from bluejay.dominio.servidor import Resultado, ServidorBlueJay
from bluejay.ray_app.almacen import Almacen, Saliente
from bluejay.ray_app.config import ConfigRay
from bluejay.ray_app.directorio import Directorio, ServidorDesconocido
from bluejay.ray_app.entregador import EntregadorActor
from bluejay.ray_app.excepciones import (
    ERRORES_TRANSPORTE,
    ServidorNoDisponible,
    ServidorSinNodo,
)

# Métodos de `ServidorBlueJay` que pueden invocarse por `llamar` (los de federación quedan
# fuera: tienen su propio método en el actor). `bluejay.web.backend` usa esta misma lista
# (dirección de dependencia: web -> ray_app, nunca al revés).
METODOS = frozenset(
    {
        "registrar_usuario",
        "credencial",
        "actualizar_perfil",
        "usuarios",
        "perfil",
        "nombres",
        "publicar",
        "editar",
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
        "bloquear",
        "desbloquear",
        "bloqueados",
        "linea_inicio",
        "linea_perfil",
        "linea_local",
        "linea_federada",
        "estado",
        "dar_me_gusta",
        "likes",
    }
)

# Los que no cambian nada y por eso no se guardan (D20). Un método nuevo que no se agregue
# aquí se guarda: olvidarlo cuesta una escritura de más, no un dato perdido.
METODOS_LECTURA = frozenset(
    {
        "credencial",
        "usuarios",
        "perfil",
        "nombres",
        "solicitudes",
        "seguidores",
        "siguiendo",
        "bloqueados",
        "linea_inicio",
        "linea_perfil",
        "linea_local",
        "linea_federada",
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
        self._ultimo_enviado = 0  # último id del outbox que aceptó el entregador
        self._hay_salida = asyncio.Event()
        self._tareas: set[asyncio.Task[Any]] = set()  # referencias: si no, el GC las corta

        # Estado del núcleo (D20).
        self._persistente = config.directorio_datos is not None
        if self._persistente:
            self._almacen = Almacen(config.directorio_datos, dominio)
        else:
            self._almacen = Almacen.en_memoria(dominio)
        guardado = self._almacen.leer_estado()
        if guardado is None:
            self._nucleo = ServidorBlueJay(dominio, limite_caracteres=config.limite_caracteres)
            if self._persistente:
                guardado = self._serializar()
                self._almacen.guardar(guardado, [])
        else:
            self._nucleo = self._deserializar(guardado)
        self._guardado = guardado  # el último estado que está en disco
        self._encarnacion = self._almacen.nueva_encarnacion()

        # Firmas (D24): la clave se crea una vez y vive con la base del servidor.
        clave = self._almacen.metadato("clave_privada")
        if clave is None:
            clave = generar_clave()
            self._almacen.guardar(None, [], {"clave_privada": clave})
        self._firmante = Firmante(clave)
        self._claves: dict[str, str] = {}  # clave pública de cada par, en caché

        # Secuencias y reconciliación (D23).
        self._secuencias = self._almacen.secuencias()
        entrada = self._almacen.metadato("entrada")
        self._entrada = RegistroEntrada.cargar(None if entrada is None else json.loads(entrada))
        self._entrada_guardada = self._volcar_entrada()
        self._reconciliando: set[str] = set()
        self._perdidas_confirmadas = 0  # lo que un hueco dio por perdido (fuera de la ventana)

        # Detector de fallos (D22).
        self._detector = DetectorFallos(config.fallos_sospecha, config.fallos_caida)

        self._en_fondo(self._bucle_outbox())
        self._en_fondo(self._bucle_reconciliacion())
        self._en_fondo(self._bucle_poda())
        if config.periodo_detector is not None:
            self._en_fondo(self._bucle_detector())
        if self._nucleo.dependencias_pendientes():
            self._despertar_dependencias()

    def _en_fondo(self, corrutina: Coroutine[Any, Any, Any]) -> None:
        tarea = asyncio.create_task(corrutina)
        self._tareas.add(tarea)
        tarea.add_done_callback(self._tareas.discard)

    # --- Persistencia (D20, D21) --------------------------------------------------------

    def _serializar(self) -> str:
        return json.dumps(volcar(self._nucleo), ensure_ascii=False, separators=(",", ":"))

    def _deserializar(self, texto: str) -> ServidorBlueJay:
        return cargar(json.loads(texto), self._dominio, self._config.limite_caracteres)

    def _volcar_entrada(self) -> str:
        return json.dumps(self._entrada.volcar(), sort_keys=True, separators=(",", ":"))

    def _numerar(self, entregas: list[Entrega]) -> list[Saliente]:
        """Número de secuencia hacia cada destino (D23) y firma (D24). No cambia los
        contadores: `_guardar` los actualiza recién cuando la transacción se confirmó."""
        siguiente = dict(self._secuencias)
        salientes = []
        for entrega in entregas:
            seq = siguiente.get(entrega.destino, 0) + 1
            siguiente[entrega.destino] = seq
            firma = self._firmante.firmar(
                canonico(entrega.actividad, self._dominio, entrega.destino, seq)
            )
            salientes.append(Saliente(entrega.destino, entrega.actividad, seq, firma))
        return salientes

    def _guardar(self, entregas: list[Entrega] | None = None, *, entrada: bool = False) -> None:
        """Guarda el estado, las entregas nuevas y (con `entrada`) el registro de secuencias
        recibidas en una transacción, antes de confirmar.

        Es síncrono a propósito: se llama justo después de modificar el núcleo, sin
        `await` en el medio (D17). Si el disco falla, el núcleo y el registro vuelven a lo
        último guardado y la operación falla con `ServidorNoDisponible`: no se confirma
        nada que no esté en disco, y un remitente remoto lo reintenta (D6).
        """
        salientes = self._numerar(entregas or [])
        metadatos = {}
        if entrada:
            texto = self._volcar_entrada()
            if texto != self._entrada_guardada:
                metadatos["entrada"] = texto
        estado = None
        if self._persistente:
            estado = self._serializar()
            if estado == self._guardado:
                estado = None
        if estado is None and not salientes and not metadatos:
            return
        try:
            self._almacen.guardar(estado, salientes, metadatos)
        except sqlite3.Error as error:
            if self._persistente:
                self._nucleo = self._deserializar(self._guardado)
            self._entrada = RegistroEntrada.cargar(json.loads(self._entrada_guardada))
            raise ServidorNoDisponible(f"{self._dominio} no pudo guardar: {error}") from error
        if estado is not None:
            self._guardado = estado
        if "entrada" in metadatos:
            self._entrada_guardada = metadatos["entrada"]
        for saliente in salientes:
            self._secuencias[saliente.destino] = saliente.seq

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
        self._almacen.confirmar(ids)

    async def encarnacion(self) -> int:
        """Cuántas veces arrancó este servidor con esta base (D21, D22)."""
        return self._encarnacion

    # --- Utilidades -------------------------------------------------------------------

    def _exigir_online(self) -> None:
        if not self._online:
            raise ServidorNoDisponible(f"{self._nucleo.dominio} está offline")

    async def _encolar_entregas(self, entregas: list[Entrega]) -> None:
        if entregas:
            self._hay_salida.set()  # ya están en el outbox: las pasa `_bucle_outbox`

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

    async def inbox(
        self,
        actividad: Any,
        dominio_remitente: str,
        seq: int | None = None,
        firma: str | None = None,
    ) -> None:
        self._exigir_online()
        await self._verificar_firma(actividad, dominio_remitente, seq, firma)
        self._exigir_online()  # D17: tras el `await`, se vuelve a mirar el estado actual
        try:
            entregas = self._nucleo.procesar(actividad, dominio_remitente)
        except ActividadInvalida:
            # Llegó, aunque sea inválida: no es un hueco y no hay que pedirla otra vez.
            if seq is not None:
                self._entrada.recibir(dominio_remitente, seq)
                self._guardar(entrada=True)
            raise
        hueco = seq is not None and self._entrada.recibir(dominio_remitente, seq)
        self._guardar(entregas, entrada=seq is not None)
        await self._encolar_entregas(entregas)
        if self._nucleo.dependencias_pendientes():
            self._despertar_dependencias()
        if hueco:
            self._reconciliar_en_fondo(dominio_remitente)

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

    # --- Firmas (D24) -----------------------------------------------------------------

    async def clave_publica(self) -> str:
        """Clave pública del servidor. La pide quien recibe sus actividades."""
        return self._firmante.publica_hex

    async def rotar_clave(self) -> str:
        """Cambia el par de claves (p. ej., si la privada se filtró) y devuelve la pública
        nueva. Lo que espera en el *outbox* y lo retenido para reconciliar se vuelve a
        firmar. Lo que el entregador ya tenía en memoria sale con la firma vieja: si el
        receptor ya pidió la clave nueva, va a *dead letter* y la reconciliación lo
        recupera con la firma nueva (D23)."""
        clave = generar_clave()
        firmante = Firmante(clave)
        self._almacen.refirmar(
            lambda destino, actividad, seq: firmante.firmar(
                canonico(actividad, self._dominio, destino, seq)
            ),
            {"clave_privada": clave},
        )
        self._firmante = firmante
        return firmante.publica_hex

    async def _pedir_clave(self, dominio: str) -> str:
        try:
            actor = self._directorio.resolver(dominio)
        except ServidorDesconocido:
            # Nadie con ese nombre en el clúster: no pudo haberla enviado él.
            raise ActividadInvalida(f"Remitente desconocido: {dominio!r}") from None
        try:
            clave = await asyncio.wait_for(
                actor.clave_publica.remote(), timeout=self._config.timeout
            )
        except ERRORES_TRANSPORTE as error:
            self._directorio.invalidar(dominio)
            raise ServidorNoDisponible(f"No se pudo obtener la clave de {dominio}") from error
        self._claves[dominio] = clave
        return clave

    async def _verificar_firma(
        self, actividad: Any, remitente: str, seq: int | None, firma: str | None
    ) -> None:
        """Una firma inválida es `ActividadInvalida`: va a *dead letter* sin reintentos.
        Si falla con la clave en caché, se pide de nuevo una vez (rotación de claves)."""
        if not self._config.exigir_firmas:
            return
        if not firma:
            raise ActividadInvalida("La actividad no viene firmada (D24)")
        mensaje = canonico(actividad, remitente, self._dominio, seq)
        clave = self._claves.get(remitente)
        if clave is not None and verificar(clave, mensaje, firma):
            return
        clave = await self._pedir_clave(remitente)
        if not verificar(clave, mensaje, firma):
            raise ActividadInvalida(f"Firma inválida: la actividad no es de {remitente} (D24)")

    # --- Reconciliación (D23) ---------------------------------------------------------

    async def reconciliar(self, solicitante: str, desde: int) -> dict[str, Any]:
        """`solicitante` dice que recibió de corrido hasta `desde`. Se le **vuelve a
        enviar** (por el *outbox*, firmado y a su actor verdadero) lo retenido después de
        ese número. No se devuelve el contenido: así nadie puede pedir lo de otro servidor
        haciéndose pasar por él. Responde qué número es el más viejo que se retiene, para
        que el solicitante sepa si algo quedó fuera de la ventana (D30)."""
        self._exigir_online()
        ultimo = self._secuencias.get(solicitante, 0)
        if desde >= ultimo:
            return {"ultimo": ultimo, "primero_retenido": None, "reenviadas": 0}
        retenidas, primero = self._almacen.enviadas_desde(solicitante, desde)
        en_camino = {f.seq for f in self._almacen.outbox() if f.destino == solicitante}
        reenviar = [s for s in retenidas if s.seq not in en_camino]
        if reenviar:
            self._almacen.reencolar(reenviar)
            self._hay_salida.set()
        return {"ultimo": ultimo, "primero_retenido": primero, "reenviadas": len(reenviar)}

    def _reconciliar_en_fondo(self, origen: str) -> None:
        """Una sola reconciliación en curso por origen."""
        if not self._config.reconciliar:
            return
        if origen == self._dominio or origen in self._reconciliando:
            return
        self._reconciliando.add(origen)
        self._en_fondo(self._reconciliar_con(origen))

    async def _reconciliar_con(self, origen: str) -> None:
        try:
            desde = self._entrada.consecutivo(origen)
            actor = self._directorio.resolver(origen)
            respuesta = await asyncio.wait_for(
                actor.reconciliar.remote(self._dominio, desde), timeout=self._config.timeout
            )
        except ERRORES_TRANSPORTE:
            self._directorio.invalidar(origen)
            return
        except Exception as error:  # noqa: BLE001 - de fondo: que no muera en silencio
            _log.warning("%s: no se pudo reconciliar con %s (%r)", self._dominio, origen, error)
            return
        finally:
            self._reconciliando.discard(origen)
        # Lo anterior al primer número retenido ya no existe en el origen: se da por perdido
        # (D30). Se decide con el registro de ahora, no con el de antes del `await` (D17).
        primero, ultimo = respuesta["primero_retenido"], respuesta["ultimo"]
        hasta = ultimo if primero is None else primero - 1
        perdidas = self._entrada.saltar(origen, hasta)
        if perdidas:
            self._perdidas_confirmadas += perdidas
            _log.warning("%s: %d actividades de %s se perdieron", self._dominio, perdidas, origen)
            try:
                self._guardar(entrada=True)
            except ServidorNoDisponible:
                pass  # queda el hueco: se reintenta en la próxima ronda

    def _pares_conocidos(self) -> set[str]:
        pares = self._nucleo.dominios_conocidos()
        pares |= set(self._entrada.origenes()) | set(self._secuencias)
        return pares - {self._dominio}

    async def _bucle_reconciliacion(self) -> None:
        """Una ronda al arrancar (tras un reinicio, D21) y después cada
        `periodo_reconciliacion`: cubre lo último que se perdió, que no deja hueco
        porque no llega nada después."""
        while True:
            if self._online:
                for par in sorted(self._pares_conocidos()):
                    self._reconciliar_en_fondo(par)
            if self._config.periodo_reconciliacion is None:
                return
            await asyncio.sleep(self._config.periodo_reconciliacion)

    # --- Detector de fallos (D22) -----------------------------------------------------

    async def latido(self, solicitante: str) -> int:
        """Respuesta al *ping* del detector: la encarnación. Offline no responde (D14)."""
        self._exigir_online()
        return self._encarnacion

    async def _bucle_detector(self) -> None:
        assert self._config.periodo_detector is not None
        while True:
            await asyncio.sleep(self._config.periodo_detector)
            if not self._online:
                continue  # desconectado (D14): no puede saber nada de los demás
            pares = sorted(self._pares_conocidos())
            await asyncio.gather(*(self._latir(par) for par in pares))

    async def _latir(self, par: str) -> None:
        self._detector.conocer(par)
        try:
            actor = self._directorio.resolver(par)
            encarnacion = await asyncio.wait_for(
                actor.latido.remote(self._dominio), timeout=self._config.timeout
            )
        except Exception:  # noqa: BLE001 - cualquier falla del ping es una sospecha
            self._directorio.invalidar(par)
            if self._detector.fallo(par) is Evento.CAYO:
                await self._avisar_entregador("marcar_caido", par)
            return
        evento = self._detector.exito(par, encarnacion, time.time())
        if evento in (Evento.REVIVIO, Evento.REINICIO):
            await self._avisar_entregador("marcar_vivo", par)
            self._reconciliar_en_fondo(par)

    async def _avisar_entregador(self, metodo: str, par: str) -> None:
        try:
            await asyncio.wait_for(
                getattr(self._entregador, metodo).remote(par), timeout=self._config.timeout
            )
        except ERRORES_TRANSPORTE:
            pass  # reiniciándose: asume a todos vivos, y el próximo ping lo corrige

    # --- Límites de crecimiento (D30) -------------------------------------------------

    async def _bucle_poda(self) -> None:
        while True:
            await asyncio.sleep(self._config.periodo_poda)
            try:
                self.podar()
            except (ServidorNoDisponible, sqlite3.Error) as error:
                _log.warning("%s: no se pudo podar (%r)", self._dominio, error)

    def podar(self) -> dict[str, int]:
        """Poda el núcleo y lo retenido para reconciliar, con la misma ventana (D30)."""
        ventana = self._config.ventana_retencion
        podado = self._nucleo.podar(timedelta(seconds=ventana))
        self._guardar()
        podado["enviadas"] = self._almacen.podar_enviadas(
            time.time() - ventana, self._config.retencion_salida
        )
        return podado

    async def podar_ahora(self) -> dict[str, int]:
        """Para las pruebas: no esperar a `periodo_poda`."""
        return self.podar()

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
            if not self._persistente:
                raise
            # Se está reiniciando (D21): cada lote del outbox lleva el modo vigente.
        self._hay_salida.set()  # reafirma el modo aunque se cruzara con un lote en vuelo
        if online:
            # Al volver puede haberse perdido algo (D14): se reconcilia con todos (D23).
            for par in sorted(self._pares_conocidos()):
                self._reconciliar_en_fondo(par)

    async def estado(self) -> dict[str, Any]:
        return self._nucleo.estado()

    async def transporte(self) -> dict[str, Any]:
        """Lo que sale de este servidor y lo que sabe de sus pares (pantalla Configuración)."""
        pendientes, dead_letters, total = await asyncio.gather(
            self._entregador.pendientes.remote(),
            self._entregador.dead_letters.remote(),
            self._entregador.total_dead_letters.remote(),
        )
        # Las del outbox que el entregador todavía no tomó también están pendientes.
        vistas = {(p["destino"], p["id"]) for p in pendientes}
        vistas |= {(d["destino"], d["id"]) for d in dead_letters}
        pendientes += [
            {
                "destino": f.destino,
                "tipo": f.actividad["type"],
                "id": f.actividad["id"],
                "intentos": 0,
                "seq": f.seq,
            }
            for f in self._almacen.outbox(self._ultimo_enviado)
            if (f.destino, f.actividad["id"]) not in vistas
        ]
        return {
            "pendientes": pendientes,
            "dead_letters": dead_letters,
            "total_dead_letters": total,
            "encarnacion": self._encarnacion,
            "pares": self._detector.volcar(),
            "reconciliacion": {
                "enviadas": dict(sorted(self._secuencias.items())),
                "recibidas": {o: self._entrada.consecutivo(o) for o in self._entrada.origenes()},
                "con_hueco": [o for o in self._entrada.origenes() if self._entrada.hay_hueco(o)],
                "perdidas": self._perdidas_confirmadas,
            },
        }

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
