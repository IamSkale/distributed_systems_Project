"""Mide el costo de guardar el estado, firmar actividades y repartir publicaciones."""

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
    serializar_ms: float
    guardar_ms: float


@dataclass(frozen=True)
class CostoFirmas:
    firmar_us: float
    verificar_us: float


@dataclass(frozen=True)
class CostoFanOut:
    seguidores: int
    servidores: int
    entregas: int
    publicar_ms: float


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
    """Tiempo de guardar el estado según la cantidad de publicaciones."""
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
    """Entregas que genera una publicación según los servidores destino."""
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
