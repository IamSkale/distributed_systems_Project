"""Costos puntuales de las decisiones de la Entrega 2, medidos sin Ray (Etapa L).

- **Persistencia (D20):** cuánto cuesta guardar el estado completo en SQLite con
  `synchronous=FULL`, según cuántas publicaciones tiene el servidor. Es la latencia que la
  Etapa H agregó a cada operación que modifica.
- **Firmas (D24):** cuánto cuesta firmar y verificar una actividad.
- **Fan-out (D5, D8):** cuántas entregas genera una publicación con N seguidores repartidos
  en M servidores, con *shared inbox* (una por servidor) y sin él (una por seguidor), y
  cuánto tarda `publicar`.

Todo se mide con `time.perf_counter` (reloj monotónico, Conf. 6) en este proceso.
"""

from __future__ import annotations

import json
import shutil
import statistics
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

from bluejay.dominio import actividades as act
from bluejay.dominio.firmas import Firmante, canonico, generar_clave, verificar
from bluejay.dominio.modelos import uri_actor
from bluejay.dominio.serializacion import volcar
from bluejay.dominio.servidor import ServidorBlueJay
from bluejay.ray_app.almacen import Almacen


@dataclass(frozen=True)
class CostoPersistencia:
    publicaciones: int
    bytes_estado: int
    serializar_ms: float  # mediana
    guardar_ms: float  # mediana: transacción + fsync


@dataclass(frozen=True)
class CostoFirmas:
    firmar_us: float  # mediana, microsegundos
    verificar_us: float


@dataclass(frozen=True)
class CostoFanOut:
    seguidores: int
    servidores: int
    entregas: int  # con shared inbox (lo que hace Blue Jay, D5)
    publicar_ms: float  # mediana de `publicar` en el núcleo


def _mediana_ms(funcion, repeticiones: int) -> float:
    tiempos = []
    for _ in range(repeticiones):
        inicio = time.perf_counter()
        funcion()
        tiempos.append((time.perf_counter() - inicio) * 1000)
    return statistics.median(tiempos)


def costo_persistencia(
    tamanos: tuple[int, ...], directorio: Path, repeticiones: int = 30
) -> list[CostoPersistencia]:
    """`directorio` tiene que estar en un disco real (no en `tmpfs`) para medir el `fsync`."""
    resultados = []
    base = directorio / f"medicion-{uuid.uuid4().hex[:8]}"
    try:
        for n in tamanos:
            servidor = ServidorBlueJay("alpha.local")
            servidor.registrar_usuario("ana", "Ana")
            for i in range(n):
                servidor.publicar("ana", f"Publicación de prueba número {i} " + "x" * 80)
            almacen = Almacen(base.resolve(), f"n{n}.local")
            estado = json.dumps(volcar(servidor), ensure_ascii=False, separators=(",", ":"))
            resultados.append(
                CostoPersistencia(
                    publicaciones=n,
                    bytes_estado=len(estado.encode()),
                    serializar_ms=_mediana_ms(
                        lambda s=servidor: json.dumps(
                            volcar(s), ensure_ascii=False, separators=(",", ":")
                        ),
                        repeticiones,
                    ),
                    guardar_ms=_mediana_ms(
                        lambda a=almacen, e=estado: a.guardar(e, []), repeticiones
                    ),
                )
            )
            almacen.cerrar()
    finally:
        shutil.rmtree(base, ignore_errors=True)
    return resultados


def costo_firmas(repeticiones: int = 2000) -> CostoFirmas:
    firmante = Firmante(generar_clave())
    actividad = act.crear_follow(uri_actor("alpha.local", "ana"), uri_actor("beta.local", "beto"))
    mensaje = canonico(actividad, "alpha.local", "beta.local", 1)
    firma = firmante.firmar(mensaje)
    return CostoFirmas(
        firmar_us=_mediana_ms(
            lambda: firmante.firmar(canonico(actividad, "alpha.local", "beta.local", 1)),
            repeticiones,
        )
        * 1000,
        verificar_us=_mediana_ms(
            lambda: verificar(firmante.publica_hex, mensaje, firma), repeticiones
        )
        * 1000,
    )


def costo_fan_out(
    seguidores: int, servidores: tuple[int, ...], repeticiones: int = 20
) -> list[CostoFanOut]:
    """Beto (beta) con `seguidores` seguidores remotos repartidos en M servidores."""
    resultados = []
    for m in servidores:
        beta = ServidorBlueJay("beta.local")
        beta.registrar_usuario("beto", "Beto")
        beto = uri_actor("beta.local", "beto")
        for i in range(seguidores):
            dominio = f"s{i % m}.remoto"
            beta.procesar(act.crear_follow(uri_actor(dominio, f"u{i}"), beto), dominio)
        entregas = len(beta.publicar("beto", "¿A cuántos servidores llega?").entregas)
        resultados.append(
            CostoFanOut(
                seguidores=seguidores,
                servidores=m,
                entregas=entregas,
                publicar_ms=_mediana_ms(lambda b=beta: b.publicar("beto", "Otra"), repeticiones),
            )
        )
    return resultados
