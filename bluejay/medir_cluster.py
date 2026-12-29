"""Mediciones entre dispositivos reales (Etapa L, D31).

    uv run python -m bluejay.medir --cluster [--nodos alpha beta gamma] [--n 50]
        [--offline 2 5 10] [--k 5] [--manual] [--salida docs/mediciones_cluster.md]

Se ejecuta en **un** dispositivo ya unido al clúster (`ray start ...`, ver
`docs/despliegue.md`). Crea servidores **propios de la medición** (`alpha.medicion`,
`beta.medicion`, ...) en un *namespace* nuevo: piden el mismo recurso que los de la demo
(`bluejay_alpha`, ...), así que cada uno vive en el dispositivo de su nombre, pero no tocan
los datos de la demo. Persisten en `~/.local/share/bluejay-medicion/<id>` de cada
dispositivo (D20), como un servidor de verdad.

**Un solo reloj (D31).** Entre dispositivos no se pueden restar horas de pared: incluirían
el desfase entre sus relojes (Conf. 6). Todos los tiempos los toma este proceso con
`time.perf_counter` (monotónico): marca antes de pedir la acción y cuando **observa** el
efecto consultando al destino. El resultado incluye una consulta de ida y vuelta al destino
(se informa aparte, como "RTT"), y por eso es una cota superior del retardo real.

Escenarios:

1. **RTT** de este proceso a cada servidor (`ping`).
2. **Propagación**: el servidor del segundo nodo publica N veces de a una; se mide cuándo
   aparece cada publicación en los demás.
3. **Desconexión simulada** (`set_online`, D14) de X segundos del último nodo, con la
   configuración de la Entrega 2 (detector y reconciliación).
4. **Corte real** (`--manual`): el operador apaga o desconecta el dispositivo del último
   nodo y lo vuelve a unir; se mide cuánto tarda en volver a responder su servidor
   (reinicio del actor, D21) y en tener todo lo publicado mientras tanto.

Lo que no se puede automatizar (apagar un equipo, cortar el wifi) lo hace una persona: el
script espera a que presione Enter.
"""

from __future__ import annotations

import argparse
import asyncio
import platform
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

import ray
from ray.actor import ActorHandle

from bluejay.dominio.modelos import ahora
from bluejay.medir import Resumen
from bluejay.ray_app.config import ConfigRay
from bluejay.ray_app.servidor_actor import levantar_servidores, recurso_de

SUFIJO = "medicion"


@dataclass(frozen=True)
class ResultadoCorte:
    offline: float  # segundos que el operador tuvo el dispositivo fuera
    recuperacion: float | None  # desde "volvió" hasta que su servidor responde
    convergencia: float | None  # desde "volvió" hasta tener las K publicaciones
    publicadas: int
    llegaron: int


async def _cuando(condicion, timeout: float, intervalo: float = 0.002) -> float | None:
    """Segundos (reloj monotónico) hasta que `condicion` se cumple, o `None`."""
    inicio = time.perf_counter()
    while time.perf_counter() - inicio < timeout:
        try:
            if await condicion():
                return time.perf_counter() - inicio
        except Exception:  # noqa: BLE001 - el destino puede estar caído o reiniciándose
            pass
        await asyncio.sleep(intervalo)
    return None


async def _publicaciones(servidor: ActorHandle) -> int:
    return (await asyncio.wait_for(servidor.estado.remote(), timeout=2.0))["publicaciones"]


async def preparar(servidores: dict[str, ActorHandle], origen: str) -> None:
    """El usuario `autor` del origen es seguido por un `lector` en cada otro servidor."""
    await servidores[origen].llamar.remote("registrar_usuario", "autor", "Autor")
    for dominio, servidor in servidores.items():
        if dominio == origen:
            continue
        await servidor.llamar.remote("registrar_usuario", "lector", "Lector")
        await servidor.llamar.remote("seguir", "lector", f"@autor@{origen}")

    async def listos() -> bool:
        seguidores = await servidores[origen].llamar.remote("seguidores", "autor")
        return len(seguidores) == len(servidores) - 1

    if await _cuando(listos, 30.0, 0.05) is None:
        raise SystemExit("Los seguimientos iniciales no se completaron en 30 s.")


async def medir_rtt(servidores: dict[str, ActorHandle], n: int = 50) -> dict[str, Resumen]:
    resultado = {}
    for dominio, servidor in servidores.items():
        tiempos = []
        for _ in range(n):
            inicio = time.perf_counter()
            await servidor.ping.remote()
            tiempos.append(time.perf_counter() - inicio)
        resultado[dominio] = Resumen.de(tiempos)
    return resultado


async def medir_propagacion(
    servidores: dict[str, ActorHandle], origen: str, n: int
) -> dict[str, Resumen]:
    destinos = {d: s for d, s in servidores.items() if d != origen}
    retardos: dict[str, list[float]] = {d: [] for d in destinos}
    base = {d: await _publicaciones(s) for d, s in destinos.items()}
    for i in range(n):
        inicio = time.perf_counter()
        await servidores[origen].llamar.remote("publicar", "autor", f"medición {i}")
        for dominio, servidor in destinos.items():

            async def llego(s=servidor, d=dominio, i=i) -> bool:
                return await _publicaciones(s) >= base[d] + i + 1

            if await _cuando(llego, 30.0) is None:
                raise SystemExit(f"La publicación {i} no llegó a {dominio} en 30 s.")
            retardos[dominio].append(time.perf_counter() - inicio)
    return {d: Resumen.de(r) for d, r in retardos.items()}


async def medir_desconexion(
    servidores: dict[str, ActorHandle], origen: str, destino: str, offline: float, k: int
) -> tuple[float | None, int]:
    """`set_online(False)` del destino durante `offline` s. Devuelve la convergencia desde
    la reconexión y cuántas de las K llegaron."""
    servidor = servidores[destino]
    base = await _publicaciones(servidor)
    await servidor.set_online.remote(False)
    inicio = time.perf_counter()
    for i in range(k):
        await servidores[origen].llamar.remote("publicar", "autor", f"con {destino} offline {i}")
    await asyncio.sleep(max(0.0, offline - (time.perf_counter() - inicio)))
    await servidor.set_online.remote(True)

    async def todo() -> bool:
        return await _publicaciones(servidor) >= base + k

    convergencia = await _cuando(todo, 60.0, 0.005)
    return convergencia, await _publicaciones(servidor) - base


async def medir_corte_real(
    servidores: dict[str, ActorHandle], origen: str, destino: str, k: int
) -> ResultadoCorte:
    servidor = servidores[destino]
    base = await _publicaciones(servidor)
    input(
        f"\n>>> Apagá o desconectá el dispositivo de {destino} (o `uv run ray stop` en él) "
        "y presioná Enter… "
    )
    caida = time.perf_counter()
    for i in range(k):
        await servidores[origen].llamar.remote("publicar", "autor", f"con {destino} caído {i}")
    input(
        f">>> Volvé a unir ese dispositivo al clúster (`uv run ray start --address=... "
        f"--resources='{{\"{recurso_de(destino)}\": 10}}'`) y presioná Enter… "
    )
    vuelta = time.perf_counter()

    async def responde() -> bool:
        return await asyncio.wait_for(servidor.ping.remote(), timeout=2.0)

    async def todo() -> bool:
        return await _publicaciones(servidor) >= base + k

    recuperacion = await _cuando(responde, 180.0, 0.1)
    convergencia = None
    if await _cuando(todo, 180.0, 0.05) is not None:
        convergencia = time.perf_counter() - vuelta
    try:
        llegaron = await _publicaciones(servidor) - base
    except Exception:  # noqa: BLE001 - no volvió
        llegaron = 0
    return ResultadoCorte(
        offline=vuelta - caida,
        recuperacion=recuperacion,
        convergencia=convergencia,
        publicadas=k,
        llegaron=llegaron,
    )


# --- Informe ------------------------------------------------------------------------------


def _ms(segundos: float | None) -> str:
    return "—" if segundos is None else f"{segundos * 1000:.1f} ms"


def _s(segundos: float | None) -> str:
    return "—" if segundos is None else f"{segundos:.2f} s"


def _tabla(resumenes: dict[str, Resumen]) -> list[str]:
    lineas = ["| Servidor | n | Promedio | p50 | p95 | Máximo |", "|---|---|---|---|---|---|"]
    for dominio, r in resumenes.items():
        lineas.append(
            f"| {dominio} | {r.n} | {_ms(r.promedio)} | {_ms(r.p50)} | {_ms(r.p95)} | "
            f"{_ms(r.maximo)} |"
        )
    return lineas


def informe(
    nodos: dict[str, str],
    rtt: dict[str, Resumen],
    propagacion: dict[str, Resumen],
    desconexiones: list[tuple[float, int, float | None, int]],
    cortes: list[ResultadoCorte],
    origen: str,
    destino: str,
    config: ConfigRay,
    comando: str,
) -> str:
    lineas = [
        "# Mediciones entre dispositivos",
        "",
        f"> Archivo generado por `{comando}`. No editarlo a mano. El método está en el "
        "docstring de `bluejay/medir_cluster.py`.",
        "",
        "## Entorno",
        "",
        f"- Fecha: {ahora():%Y-%m-%d %H:%M} UTC",
        f"- Medido desde: {platform.node()} ({platform.system()} {platform.release()})",
        f"- Ray {ray.__version__}, {len(ray.nodes())} nodos en el clúster",
        "- Servidores de medición y nodo de cada uno:",
        *(f"  - `{d}`: {ip}" for d, ip in nodos.items()),
        f"- Detector: *ping* cada {config.periodo_detector:g} s, caído tras "
        f"{config.fallos_caida} fallos. Persistencia activada (D20).",
        "",
        "## Cómo se mide",
        "",
        "Con **un solo reloj**: el de este proceso (`time.perf_counter`, monotónico). Nunca se "
        "restan horas de dos dispositivos (D31, Conf. 6). Cada tiempo va desde que este "
        "proceso pide la acción hasta que **observa** el efecto consultando al destino, así "
        "que incluye una consulta de ida y vuelta: es una cota superior del retardo real. El "
        "RTT de la tabla 1 da la escala de esa consulta.",
        "",
        "## 1. RTT de este proceso a cada servidor",
        "",
        *_tabla(rtt),
        "",
        f"## 2. Propagación: `{origen}` publica de a una",
        "",
        *_tabla(propagacion),
        "",
        "Incluye: `publicar` en el origen (con su escritura en SQLite, D20), el paso por el "
        "*outbox* y el entregador, la llamada al `inbox` del destino (con la verificación de "
        "la firma, D24, y su propia escritura) y la consulta de este proceso que lo observa.",
        "",
        f"## 3. Desconexión simulada de `{destino}` (`set_online`, D14)",
        "",
        "| Offline | K | Llegaron | Convergencia desde la reconexión |",
        "|---|---|---|---|",
        *(f"| {x:g} s | {k} | {n} | {_s(c)} |" for x, k, c, n in desconexiones),
        "",
    ]
    if cortes:
        lineas += [
            f"## 4. Corte real del dispositivo de `{destino}`",
            "",
            "| Fuera del clúster | K | Llegaron | Servidor responde tras volver (D21) | "
            "Convergencia tras volver |",
            "|---|---|---|---|---|",
            *(
                f"| {_s(c.offline)} | {c.publicadas} | {c.llegaron} | {_s(c.recuperacion)} | "
                f"{_s(c.convergencia)} |"
                for c in cortes
            ),
            "",
            "La recuperación incluye que el GCS note que el nodo volvió, que Ray reinicie el "
            "actor en él y que el constructor cargue el estado de SQLite (D21).",
            "",
        ]
    return "\n".join(lineas)


# --- CLI -----------------------------------------------------------------------------------


def _nodo_de(servidor: ActorHandle) -> str:
    nodo = ray.get(servidor.nodo.remote(), timeout=10)
    return next((n["NodeManagerAddress"] for n in ray.nodes() if n["NodeID"] == nodo), nodo[:8])


async def _medir(args: argparse.Namespace, servidores, config: ConfigRay, comando: str) -> str:
    dominios = list(servidores)
    origen, destino = dominios[1], dominios[-1]
    nodos = {d: _nodo_de(s) for d, s in servidores.items()}
    print("Servidores:", ", ".join(f"{d} en {ip}" for d, ip in nodos.items()))
    await preparar(servidores, origen)

    print("RTT…")
    rtt = await medir_rtt(servidores)
    print(f"Propagación ({args.n} publicaciones de {origen})…")
    propagacion = await medir_propagacion(servidores, origen, args.n)
    for d, r in propagacion.items():
        print(f"  -> {d}: p50 {_ms(r.p50)}, p95 {_ms(r.p95)}")

    desconexiones = []
    for offline in args.offline:
        print(f"{destino} offline {offline:g} s…")
        convergencia, llegaron = await medir_desconexion(
            servidores, origen, destino, offline, args.k
        )
        desconexiones.append((offline, args.k, convergencia, llegaron))
        print(f"  convergencia {_s(convergencia)}, {llegaron}/{args.k}")

    cortes = []
    if args.manual:
        cortes.append(await medir_corte_real(servidores, origen, destino, args.k))
        print(f"  {cortes[-1]}")

    return informe(nodos, rtt, propagacion, desconexiones, cortes, origen, destino, config, comando)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Mediciones entre dispositivos (D31)")
    parser.add_argument(
        "--nodos",
        nargs="+",
        default=["alpha", "beta", "gamma"],
        help="etiquetas de los nodos (el recurso de cada uno es bluejay_<etiqueta>)",
    )
    parser.add_argument("--n", type=int, default=50, help="publicaciones de a una")
    parser.add_argument("--offline", type=float, nargs="*", default=[2.0, 5.0, 10.0])
    parser.add_argument("--k", type=int, default=5)
    parser.add_argument("--manual", action="store_true", help="incluir el corte real guiado")
    parser.add_argument("--address", default="auto")
    parser.add_argument("--salida", type=Path, default=Path("docs/mediciones_cluster.md"))
    args = parser.parse_args(argv)
    comando = " ".join(["uv run python -m bluejay.medir --cluster", *(argv or [])])
    if len(args.nodos) < 2:
        parser.error("Hacen falta al menos dos nodos")

    ray.init(address=args.address, namespace=f"medir-{uuid.uuid4()}", log_to_driver=False)
    servidores: dict[str, ActorHandle] = {}
    try:
        disponibles = ray.cluster_resources()
        dominios = tuple(f"{n}.{SUFIJO}" for n in args.nodos)
        faltan = [recurso_de(d) for d in dominios if recurso_de(d) not in disponibles]
        if faltan:
            raise SystemExit(f"Ningún nodo ofrece {', '.join(faltan)} (ver `ray status`).")
        config = ConfigRay(
            directorio_datos=f"~/.local/share/bluejay-medicion/{uuid.uuid4().hex[:8]}"
        )
        servidores = levantar_servidores(dominios, config, multinodo=True)
        texto = asyncio.run(_medir(args, servidores, config, comando))
    finally:
        for servidor in servidores.values():
            try:
                ray.get(servidor.destruir.remote(), timeout=10)
            except Exception:  # noqa: BLE001 - mejor esfuerzo
                pass
            ray.kill(servidor, no_restart=True)
        ray.shutdown()
    args.salida.write_text(texto, encoding="utf-8")
    print(f"Resultados en {args.salida}")
    return 0
