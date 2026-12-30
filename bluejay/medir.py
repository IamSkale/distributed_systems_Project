"""Mediciones de propagación, desconexión y costos en un solo nodo."""

from __future__ import annotations

import argparse
import asyncio
import math
import os
import platform
import statistics
import sys
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import ray
from ray.actor import ActorHandle

from bluejay.dominio.modelos import ahora
from bluejay.medir_costos import (
    CostoFanOut,
    CostoFirmas,
    CostoPersistencia,
    costo_fan_out,
    costo_firmas,
    costo_persistencia,
)
from bluejay.ray_app.config import ConfigRay
from bluejay.ray_app.servidor_actor import levantar_servidores

ALPHA, BETA, GAMMA = "alpha.local", "beta.local", "gamma.local"
DOMINIOS = (ALPHA, BETA, GAMMA)
BETO = "https://beta.local/users/beto"

OFFLINE_POR_DEFECTO = (2.0, 5.0, 10.0, 20.0, 40.0)

# Configuraciones que se comparan al medir una desconexión.
SOLO_REINTENTOS = "solo reintentos (D6)"
CON_DETECTOR = "detector + reconciliación (D22, D23)"


def config_entrega_1() -> ConfigRay:
    """Configuración que solo usa reintentos."""
    return ConfigRay(periodo_detector=None, reconciliar=False)


CONFIGS = {SOLO_REINTENTOS: config_entrega_1, CON_DETECTOR: ConfigRay}


# --- Resultados ---------------------------------------------------------------------


@dataclass(frozen=True)
class Resumen:
    """Estadísticas de una serie de retardos, en segundos."""

    n: int
    promedio: float
    p50: float
    p95: float
    maximo: float

    @classmethod
    def de(cls, retardos: list[float]) -> Resumen:
        if not retardos:
            raise ValueError("no hay retardos que resumir")
        ordenados = sorted(retardos)
        return cls(
            n=len(ordenados),
            promedio=statistics.fmean(ordenados),
            p50=_percentil(ordenados, 50),
            p95=_percentil(ordenados, 95),
            maximo=ordenados[-1],
        )


def _percentil(ordenados: list[float], p: float) -> float:
    """Percentil de una lista ordenada."""
    indice = max(0, min(len(ordenados) - 1, math.ceil(p / 100 * len(ordenados)) - 1))
    return ordenados[indice]


@dataclass(frozen=True)
class ResultadoPropagacion:
    secuencial: dict[str, Resumen]
    rafaga: dict[str, Resumen]
    rafaga_aceptacion: float
    rafaga_duracion: float


@dataclass(frozen=True)
class Costos:
    persistencia: list[CostoPersistencia]
    firmas: CostoFirmas
    fan_out: list[CostoFanOut]


@dataclass(frozen=True)
class ResultadoDesconexion:
    offline: float
    publicadas: int
    llegaron: int
    dead_letters: int
    convergencia: float | None
    esperada: float | None
    perdidas_esperadas: int
    alpha: Resumen
    modo: str = SOLO_REINTENTOS


# --- Predicción ------------------------------------------------------------------------


def convergencia_esperada(offline: float, config: ConfigRay, k: int) -> tuple[float | None, int]:
    """Estima la convergencia y las pérdidas según los reintentos."""
    t = 0.0
    perdidas = 0
    intentos = 0
    while perdidas < k:
        if t >= offline:
            return t - offline, perdidas
        intentos += 1
        if intentos >= config.maximo_intentos:
            perdidas += 1
            intentos = 0
        else:
            t += config.backoff(intentos)
    return None, perdidas


# --- Escenarios -------------------------------------------------------------------------


async def _esperar(condicion: Callable[[], Awaitable[bool]], timeout: float, que: str) -> None:
    inicio = time.monotonic()
    while not await condicion():
        if time.monotonic() - inicio > timeout:
            raise TimeoutError(f"no se cumplió a tiempo: {que}")
        await asyncio.sleep(0.002)


async def preparar(servidores: dict[str, ActorHandle]) -> None:
    """Crea los usuarios y seguimientos necesarios para medir."""
    alpha, beta, gamma = servidores[ALPHA], servidores[BETA], servidores[GAMMA]
    await beta.llamar.remote("registrar_usuario", "beto", "Beto")
    await alpha.llamar.remote("registrar_usuario", "ana", "Ana")
    await gamma.llamar.remote("registrar_usuario", "caro", "Caro")
    await alpha.llamar.remote("seguir", "ana", "@beto@beta.local")
    await gamma.llamar.remote("seguir", "caro", "@beto@beta.local")

    async def listos() -> bool:
        seguidores = await beta.llamar.remote("seguidores", "beto")
        pendientes = (await beta.transporte.remote())["pendientes"]
        siguiendo = [
            await alpha.llamar.remote("siguiendo", "ana"),
            await gamma.llamar.remote("siguiendo", "caro"),
        ]
        return len(seguidores) == 2 and pendientes == [] and siguiendo == [[BETO], [BETO]]

    await _esperar(listos, 10.0, "los seguimientos iniciales")


async def _publicaciones(servidor: ActorHandle) -> int:
    return (await servidor.estado.remote())["publicaciones"]


async def _retardos(
    servidor: ActorHandle, username: str, uris: set[str], limite: int
) -> dict[str, float]:
    """Retardo de cada publicación en llegar al servidor."""
    linea = await servidor.llamar.remote("linea_inicio", username, limite)
    return {
        e.publicacion.uri: (e.publicacion.recibida - e.publicacion.publicada).total_seconds()
        for e in linea
        if e.publicacion.uri in uris
    }


async def medir_propagacion(
    servidores: dict[str, ActorHandle], n_secuencial: int, n_rafaga: int
) -> ResultadoPropagacion:
    alpha, beta, gamma = servidores[ALPHA], servidores[BETA], servidores[GAMMA]
    destinos = ((ALPHA, alpha, "ana"), (GAMMA, gamma, "caro"))

    async def llegaron(cuantas: int) -> bool:
        return all([await _publicaciones(s) >= cuantas for _, s, _ in destinos])

    async def resumir(uris: list[str], total: int) -> dict[str, Resumen]:
        resumen = {}
        for dominio, servidor, username in destinos:
            retardos = await _retardos(servidor, username, set(uris), total + 10)
            resumen[dominio] = Resumen.de(list(retardos.values()))
        return resumen

    # Publicaciones de a una.
    secuenciales = []
    for i in range(n_secuencial):
        publicacion = await beta.llamar.remote("publicar", "beto", f"secuencial {i}")
        secuenciales.append(publicacion.uri)
        await _esperar(lambda i=i: llegaron(i + 1), 10.0, f"la publicación secuencial {i}")
    secuencial = await resumir(secuenciales, n_secuencial)

    # Publicaciones en ráfaga.
    total = n_secuencial + n_rafaga
    inicio = time.monotonic()
    publicadas = await asyncio.gather(
        *(beta.llamar.remote("publicar", "beto", f"ráfaga {i}") for i in range(n_rafaga))
    )
    rafagas = [p.uri for p in publicadas]
    await _esperar(lambda: llegaron(total), 60.0, "la ráfaga completa")
    duracion = time.monotonic() - inicio
    rafaga = await resumir(rafagas, total)
    horas = [p.publicada for p in publicadas]
    aceptacion = (max(horas) - min(horas)).total_seconds()

    return ResultadoPropagacion(secuencial, rafaga, aceptacion, duracion)


async def medir_desconexion(
    servidores: dict[str, ActorHandle],
    offline: float,
    k: int,
    config: ConfigRay,
    modo: str = SOLO_REINTENTOS,
) -> ResultadoDesconexion:
    alpha, beta, gamma = servidores[ALPHA], servidores[BETA], servidores[GAMMA]

    await gamma.set_online.remote(False)
    desconexion = time.monotonic()
    uris = []
    for i in range(k):
        publicacion = await beta.llamar.remote("publicar", "beto", f"con gamma offline {i}")
        uris.append(publicacion.uri)

    await asyncio.sleep(max(0.0, offline - (time.monotonic() - desconexion)))
    reconexion: datetime = ahora()
    await gamma.set_online.remote(True)

    async def cola_vacia() -> bool:
        return (await beta.transporte.remote())["pendientes"] == []

    calendario = sum(config.backoff(i) for i in range(1, config.maximo_intentos))
    await _esperar(cola_vacia, offline + calendario * k + 10.0, "que se vacíe la cola de beta")
    if config.reconciliar:

        async def llego_todo() -> bool:
            linea = await gamma.llamar.remote("linea_inicio", "caro", k + 10)
            return set(uris) <= {e.publicacion.uri for e in linea}

        try:
            await _esperar(llego_todo, 15.0, "la reconciliación")
        except TimeoutError:
            pass

    llegadas = await gamma.llamar.remote("linea_inicio", "caro", k + 10)
    recibidas = [e.publicacion.recibida for e in llegadas if e.publicacion.uri in set(uris)]
    convergencia = (max(recibidas) - reconexion).total_seconds() if recibidas else None
    dead_letters = (await beta.transporte.remote())["total_dead_letters"]
    retardos_alpha = await _retardos(alpha, "ana", set(uris), k + 10)
    if config.periodo_detector is None:
        esperada, perdidas_esperadas = convergencia_esperada(offline, config, k)
    else:
        esperada, perdidas_esperadas = config.periodo_detector, 0

    return ResultadoDesconexion(
        offline=offline,
        publicadas=k,
        llegaron=len(recibidas),
        dead_letters=dead_letters,
        convergencia=convergencia,
        esperada=esperada,
        perdidas_esperadas=perdidas_esperadas,
        alpha=Resumen.de(list(retardos_alpha.values())),
        modo=modo,
    )


# --- Informe ----------------------------------------------------------------------------


def _ms(segundos: float | None) -> str:
    return "—" if segundos is None else f"{segundos * 1000:.1f} ms"


def _s(segundos: float | None) -> str:
    return "—" if segundos is None else f"{segundos:.2f} s"


def _entorno(config: ConfigRay) -> list[str]:
    esperas = ", ".join(f"{config.backoff(i):g}" for i in range(1, config.maximo_intentos))
    return [
        f"- Fecha: {ahora():%Y-%m-%d %H:%M} UTC",
        f"- Máquina: {platform.system()} {platform.release()}, {os.cpu_count()} CPU lógicas",
        f"- Python {platform.python_version()}, Ray {ray.__version__}, un solo nodo",
        f"- `ConfigRay`: {config.maximo_intentos} intentos con esperas de {esperas} s, "
        f"*timeout* de {config.timeout:g} s, cola de {config.tamano_cola} por destino",
        "- Detector de fallos (D22): "
        + (
            "desactivado"
            if config.periodo_detector is None
            else f"*ping* cada {config.periodo_detector:g} s, caído tras "
            f"{config.fallos_caida} fallos seguidos"
        )
        + ". Reconciliación periódica (D23): "
        + (
            "desactivada"
            if config.periodo_reconciliacion is None or not config.reconciliar
            else f"cada {config.periodo_reconciliacion:g} s"
        ),
    ]


def informe(
    propagacion: ResultadoPropagacion,
    desconexiones: list[ResultadoDesconexion],
    config: ConfigRay,
    comando: str,
    costos: Costos | None = None,
) -> str:
    calendario = sum(config.backoff(i) for i in range(1, config.maximo_intentos))
    lineas = [
        "# Mediciones",
        "",
        "Retardo de propagación, convergencia tras una desconexión y costos de las "
        "decisiones, **en un solo nodo**. Las mediciones entre dispositivos reales salen de "
        "`bluejay.medir --cluster` (`mediciones_cluster.md`).",
        "",
        f"> Archivo generado por `{comando}`. No editarlo a mano: volver a correr el script.",
        "",
        "## Entorno",
        "",
        *_entorno(config),
        "",
        "## Cómo se mide",
        "",
        "El retardo de una publicación es `recibida − publicada` de la copia que guarda el "
        "receptor. `publicada` es la hora de pared de beta al publicar y `recibida`, la del "
        "receptor al guardarla, justo antes de insertarla en las líneas de inicio (D8). Incluye "
        "todo el camino: encolar en el `EntregadorActor`, esperar en la cola, la llamada al "
        "`inbox` y el procesamiento en el receptor.",
        "",
        "Restar horas de pared de procesos distintos solo es válido porque los tres servidores "
        "corren en la misma máquina y comparten el reloj. Entre máquinas, la resta incluiría el "
        "**desfase** entre sus relojes, y la hora de pared puede ajustarse o saltar (Conf. 6). "
        "Para la prueba con varias máquinas (F.3) habría que medir desde un solo proceso con un "
        "reloj monotónico (ida y vuelta) o acotar el desfase sincronizando los relojes "
        "(Cristian o Berkeley; Conf. 6). Para medir un intervalo dentro de una máquina, "
        "Conf. 6 recomienda el reloj monotónico, no la hora de pared.",
        "",
        "## 1. Propagación sin fallos",
        "",
        "Ana (alpha) y Caro (gamma) siguen a Beto (beta). **De a una:** Beto publica y el "
        "script espera a que llegue a los dos servidores antes de la siguiente. **En ráfaga:** "
        "las N publicaciones se piden a beta a la vez, sin esperar ninguna.",
        "",
        "| Modo | Destino | n | Promedio | p50 | p95 | Máximo |",
        "|---|---|---|---|---|---|---|",
    ]
    for modo, resumenes in (("De a una", propagacion.secuencial), ("Ráfaga", propagacion.rafaga)):
        for destino, r in resumenes.items():
            lineas.append(
                f"| {modo} | {destino} | {r.n} | {_ms(r.promedio)} | {_ms(r.p50)} | "
                f"{_ms(r.p95)} | {_ms(r.maximo)} |"
            )
    n_rafaga = next(iter(propagacion.rafaga.values())).n
    aceptadas_por_segundo = n_rafaga / max(propagacion.rafaga_aceptacion, 1e-9)
    por_segundo = n_rafaga / propagacion.rafaga_duracion
    lineas += [
        "",
        f"Beta aceptó las {n_rafaga} publicaciones de la ráfaga en "
        f"{_s(propagacion.rafaga_aceptacion)} ({aceptadas_por_segundo:.0f} por segundo): el "
        "actor atiende sus llamadas de a una (Conf. 2), así que la ráfaga no entra a las colas "
        f"de golpe. Llegaron completas a los dos destinos en {_s(propagacion.rafaga_duracion)} "
        f"({por_segundo:.0f} por segundo).",
        "",
        "**Lectura.**",
        "- **De a una**, el retardo es el costo de las dos llamadas entre actores (servidor → "
        "entregador → `inbox` del receptor) más el procesamiento. Ninguna espera en cola.",
        "- **En ráfaga**, cada cola por destino entrega de a una: solo se intenta la cabeza "
        "(D6). Mientras beta publica más rápido de lo que una cola entrega, la diferencia se "
        "acumula como atraso: las primeras publicaciones llegan en milisegundos y las "
        "siguientes esperan a todas las anteriores hacia el mismo destino. El retardo crece "
        "hasta que los dos ritmos se igualan. Es el precio del orden FIFO por destino (orden "
        "por clave, Conf. 4). Las dos colas (beta → alpha y beta → gamma) avanzan en paralelo, "
        "por eso los dos destinos tienen retardos parecidos.",
        "- En un solo nodo, los actores de los tres servidores comparten las mismas CPU: los "
        "ritmos de la ráfaga dependen de la máquina y no son los de un despliegue real.",
        "- La cola acotada (D6) pone un techo: con más de "
        f"{config.tamano_cola} pendientes hacia un destino, lo nuevo va a *dead letter* en lugar "
        "de seguir acumulando retardo y memoria (Conf. 3).",
        "",
        "## 2. Convergencia tras una desconexión",
        "",
        "Gamma se desconecta X segundos (`set_online(False)`, D14). Apenas se desconecta, Beto "
        "publica K veces. Después gamma se reconecta y se mide cuánto tarda en tener todo lo "
        "que le corresponde. Cada X se mide con las dos configuraciones:",
        "",
        f"- **{SOLO_REINTENTOS}**: la Entrega 1. La columna *esperada* es lo que predice el "
        "calendario de reintentos de D6 (`convergencia_esperada` en `bluejay/medir.py`).",
        f"- **{CON_DETECTOR}**: la Entrega 2. Lo *esperado* es, como mucho, un período del "
        "detector: el próximo *ping* que responde despierta al entregador.",
        "",
        "| Modo | Offline | K | Llegaron a gamma | *Dead letters* | Convergencia esperada | "
        "Convergencia medida | Retardo a alpha (p95) |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for d in desconexiones:
        perdidas = f"{d.dead_letters} (esperadas: {d.perdidas_esperadas})"
        esperada = _s(d.esperada) if d.modo == SOLO_REINTENTOS else f"≤ {_s(d.esperada)}"
        lineas.append(
            f"| {d.modo} | {d.offline:g} s | {d.publicadas} | {d.llegaron} | {perdidas} | "
            f"{esperada} | {_s(d.convergencia)} | {_ms(d.alpha.p95)} |"
        )
    intentos = [0.0]
    for i in range(1, config.maximo_intentos):
        intentos.append(intentos[-1] + config.backoff(i))
    instantes = ", ".join(f"{t:g}" for t in intentos)
    lineas += [
        "",
        "**Lectura.**",
        f"- El entregador de beta intenta la cabeza de la cola hacia gamma en los segundos "
        f"{instantes} desde la desconexión. Al reconectarse, gamma no recibe nada hasta el "
        "**próximo intento**: la convergencia es lo que falta para ese intento, no un tiempo "
        "fijo. Por eso no crece de forma pareja con X: depende de en qué parte del calendario "
        "cae la reconexión. El peor caso es reconectarse justo después de un intento.",
        "- Cuando la cabeza llega, el resto de la cola sale enseguida, en orden. Las K "
        "publicaciones llegan casi juntas.",
        f"- **Solo reintentos:** con más de {calendario:g} s offline, la cabeza agota sus "
        f"{config.maximo_intentos} intentos y va a *dead letter*: gamma nunca la recibe. Cada "
        "actividad tiene su propio contador, así que la siguiente empieza su calendario desde "
        f"cero: se pierde **una por cada {calendario:g} s** de corte, no toda la cola.",
        f"- **Con detector y reconciliación:** a los {config.fallos_caida} *pings* fallidos "
        "gamma figura caída y el entregador deja de gastar intentos (D22): no hay *dead "
        "letters*, sin importar cuánto dure el corte. Al volver, el primer *ping* que responde "
        "despierta la cola, así que la convergencia ya no depende de en qué punto del "
        "calendario cae la reconexión. Si algo se hubiera perdido igual, la reconciliación "
        "lo pide al reconectar (D23).",
        "- **Alpha no se entera** del corte de gamma: su retardo queda en milisegundos, porque "
        "cada destino tiene su propia cola (D6) y publicar no espera a nadie (D4).",
        "",
        *(_seccion_costos(costos) if costos else []),
        "## 4. Compromisos",
        "",
        "- **Disponibilidad antes que consistencia** (CAP, Conf. 1). Mientras gamma está "
        "desconectado, beta y alpha siguen funcionando sin demora, y gamma también para sus "
        "usuarios (D14). El costo es que gamma queda desactualizado: la consistencia es "
        "**eventual**, y el retardo hasta converger depende del calendario de reintentos.",
        "- **Retardo de convergencia frente a carga sobre un servidor caído.** Reintentar más "
        "seguido acorta la convergencia, pero insiste más sobre un destino que no responde. El "
        "*backoff* exponencial (Conf. 1) espera poco ante cortes breves y cada vez más ante "
        "cortes largos. Con los valores de producción (minutos a horas, D6) la convergencia "
        "tras un corte largo se mediría en minutos.",
        "- **Durabilidad frente a memoria.** Rendirse tras "
        f"{config.maximo_intentos} intentos y acotar la cola evita que un destino que no vuelve "
        "consuma memoria sin límite (Conf. 3). En la Entrega 1 eso perdía mensajes; con la "
        "reconciliación (*push-pull*, Conf. 5; D23) se recuperan mientras sigan dentro de la "
        "ventana de retención del origen (D30). El costo es disco en el origen y una ronda "
        "periódica de reconciliación por par.",
        "- **Detectar antes frente a falsas sospechas.** Un *ping* más frecuente o menos "
        "fallos para declarar caído reaccionan antes, pero confunden más seguido un servidor "
        "lento con uno caído (Conf. 5). Como el detector solo deja de gastar intentos y nunca "
        "descarta nada, una falsa sospecha cuesta retardo, no mensajes.",
        "- **Orden frente a retardo.** El FIFO por destino garantiza que un `Delete` nunca "
        "adelanta a su `Create` (D13), pero serializa: en ráfaga, el retardo de cada "
        "publicación incluye el de todas las anteriores hacia el mismo destino.",
        "",
    ]
    return "\n".join(lineas)


def _seccion_costos(costos: Costos) -> list[str]:
    lineas = [
        "## 3. Costos de las decisiones",
        "",
        "Medidos en este proceso con un reloj monotónico, sin Ray (`bluejay/medir_costos.py`). "
        "Son medianas.",
        "",
        "**Persistencia (D20).** Cada operación que modifica serializa el estado completo y lo "
        "guarda en SQLite con `synchronous=FULL` (transacción + `fsync`) antes de responder:",
        "",
        "| Publicaciones en el servidor | Tamaño del estado | Serializar | Guardar | Total |",
        "|---|---|---|---|---|",
    ]
    for c in costos.persistencia:
        lineas.append(
            f"| {c.publicaciones} | {c.bytes_estado / 1024:.0f} KiB | {c.serializar_ms:.2f} ms | "
            f"{c.guardar_ms:.2f} ms | {c.serializar_ms + c.guardar_ms:.2f} ms |"
        )
    f = costos.firmas
    lineas += [
        "",
        "El costo crece con el tamaño del estado, no con lo que cambió: es el precio de "
        "guardar el núcleo entero (D20). Para una demo con cientos de publicaciones son "
        "milisegundos; con decenas de miles convendría pasar a tablas por entidad, como "
        "anticipa D20.",
        "",
        f"**Firmas (D24).** Firmar una actividad: {f.firmar_us:.0f} µs. Verificarla: "
        f"{f.verificar_us:.0f} µs. Frente al milisegundo de una llamada entre actores, es "
        "despreciable.",
        "",
        "**Fan-out al escribir (D5, D8).** Beto tiene N seguidores repartidos en M servidores "
        "y publica:",
        "",
        "| Seguidores | Servidores | Entregas con *shared inbox* | Sin él (una por seguidor) "
        "| `publicar` en el núcleo |",
        "|---|---|---|---|---|",
    ]
    for c in costos.fan_out:
        lineas.append(
            f"| {c.seguidores} | {c.servidores} | {c.entregas} | {c.seguidores} | "
            f"{c.publicar_ms:.2f} ms |"
        )
    lineas += [
        "",
        "Con *shared inbox* las entregas crecen con los **servidores**, no con los seguidores: "
        "es lo que hace viable el *fan-out* al escribir en una federación. El receptor reparte "
        "a sus usuarios localmente (D8).",
        "",
    ]
    return lineas


def medir_costos() -> Costos:
    directorio = Path(__file__).resolve().parents[1] / "data"
    return Costos(
        persistencia=costo_persistencia((0, 100, 1000, 5000), directorio),
        firmas=costo_firmas(),
        fan_out=costo_fan_out(1000, (1, 10, 100)),
    )


# --- CLI ----------------------------------------------------------------------------------


async def _con_servidores(config: ConfigRay, cuerpo: Callable[[dict[str, ActorHandle]], Any]):
    """Ejecuta un escenario con servidores nuevos y los libera al terminar."""
    servidores = levantar_servidores(DOMINIOS, config, namespace=f"medir-{uuid.uuid4()}")
    try:
        await preparar(servidores)
        return await cuerpo(servidores)
    finally:
        for actor in servidores.values():
            await actor.destruir.remote()
            ray.kill(actor)


async def _medir_todo(args: argparse.Namespace, config: ConfigRay) -> str:
    print(f"Propagación sin fallos: {args.secuencial} de a una, {args.rafaga} en ráfaga…")
    propagacion = await _con_servidores(
        config, lambda s: medir_propagacion(s, args.secuencial, args.rafaga)
    )
    for modo, resumenes in (("de a una", propagacion.secuencial), ("ráfaga", propagacion.rafaga)):
        for destino, r in resumenes.items():
            print(f"  {modo:9} -> {destino}: promedio {_ms(r.promedio)}, p95 {_ms(r.p95)}")

    desconexiones = []
    for offline in args.offline:
        for modo, crear_config in CONFIGS.items():
            config_modo = crear_config()
            print(f"Gamma offline {offline:g} s con {args.k} publicaciones, {modo}…")
            resultado = await _con_servidores(
                config_modo,
                lambda s, offline=offline, c=config_modo, m=modo: medir_desconexion(
                    s, offline, args.k, c, m
                ),
            )
            desconexiones.append(resultado)
            print(
                f"  convergencia {_s(resultado.convergencia)} "
                f"(esperada {_s(resultado.esperada)}), "
                f"{resultado.llegaron}/{resultado.publicadas} llegaron, "
                f"{resultado.dead_letters} dead letters"
            )

    print("Costos (persistencia, firmas, fan-out)…")
    costos = medir_costos()

    comando = "uv run python -m bluejay.medir"
    if sys.argv[1:]:
        comando += " " + " ".join(sys.argv[1:])
    return informe(propagacion, desconexiones, config, comando, costos)


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if "--cluster" in argv:
        from bluejay.medir_cluster import main as main_cluster

        return main_cluster([a for a in argv if a != "--cluster"])
    parser = argparse.ArgumentParser(description="Mediciones de Blue Jay en un solo nodo")
    parser.add_argument("--secuencial", type=int, default=100, help="publicaciones de a una")
    parser.add_argument("--rafaga", type=int, default=500, help="publicaciones en ráfaga")
    parser.add_argument(
        "--offline",
        type=float,
        nargs="+",
        default=list(OFFLINE_POR_DEFECTO),
        help="segundos que gamma pasa desconectado (un escenario por valor)",
    )
    parser.add_argument("--k", type=int, default=5, help="publicaciones con gamma offline")
    parser.add_argument("--salida", type=Path, default=Path("docs/mediciones.md"))
    args = parser.parse_args(argv)

    config = ConfigRay()
    if args.rafaga > config.tamano_cola:
        parser.error(f"--rafaga no puede superar el tamaño de la cola ({config.tamano_cola})")
    ray.init(log_to_driver=False, include_dashboard=False)
    try:
        texto = asyncio.run(_medir_todo(args, config))
    finally:
        ray.shutdown()
    args.salida.write_text(texto, encoding="utf-8")
    print(f"Resultados en {args.salida}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
