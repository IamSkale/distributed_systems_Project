"""Arranca el servidor de este dispositivo y su web."""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

import ray
import uvicorn

from bluejay.ray_app.config import ConfigRay
from bluejay.ray_app.excepciones import ServidorSinNodo
from bluejay.ray_app.servidor_actor import levantar_servidores, recurso_de
from bluejay.web.app import crear_app
from bluejay.web.backend import SEMILLAS_POR_DOMINIO, BackendRay, sembrar_dominio

DIRECTORIO_DATOS = Path(__file__).resolve().parents[1] / "data"


def _argumentos(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m bluejay.nodo",
        description="Servidor federado de Blue Jay en este dispositivo, con su web.",
    )
    parser.add_argument("--dominio", required=True, help="p. ej., beta.local")
    parser.add_argument(
        "--semilla",
        action="store_true",
        help="cargar los datos de ejemplo del dominio si el servidor está vacío",
    )
    parser.add_argument(
        "--datos",
        type=Path,
        default=DIRECTORIO_DATOS,
        help="directorio de la base SQLite del servidor (por defecto, data/ del proyecto)",
    )
    parser.add_argument(
        "--host",
        default="0.0.0.0",
        help="dirección de la web (por defecto 0.0.0.0: accesible desde la red local)",
    )
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument(
        "--address", default="auto", help="clúster de Ray (por defecto, el de este dispositivo)"
    )
    parser.add_argument("--namespace", default="bluejay")
    parser.add_argument(
        "--timeout-arranque",
        type=float,
        default=30.0,
        help="segundos que se espera a que el servidor arranque (D17)",
    )
    return parser.parse_args(argv)


def _conectar(address: str, namespace: str) -> None:
    try:
        ray.init(address=address, namespace=namespace)
    except ConnectionError as error:
        raise SystemExit(
            f"No hay un clúster de Ray en {address!r} ({error}).\n"
            "Primero uní este dispositivo al clúster con `uv run ray start ...` "
            "(ver docs/despliegue.md)."
        ) from None


def _nodos_con_recurso(recurso: str) -> list[dict]:
    return [n for n in ray.nodes() if n.get("Alive") and recurso in n.get("Resources", {})]


def _avisar_ubicacion(dominio: str) -> None:
    """Avisa si el servidor no va a vivir en este dispositivo."""
    recurso = recurso_de(dominio)
    propio = ray.get_runtime_context().get_node_id()
    nodos = _nodos_con_recurso(recurso)
    if any(n["NodeID"] == propio for n in nodos):
        return
    if nodos:
        ips = ", ".join(n["NodeManagerAddress"] for n in nodos)
        print(
            f"Aviso: este dispositivo no ofrece {recurso!r}; el servidor {dominio} "
            f"vivirá en {ips}.",
            file=sys.stderr,
        )
    else:
        print(
            f"Aviso: ningún nodo del clúster ofrece {recurso!r}. Este dispositivo tiene que "
            f"unirse con `--resources='{{\"{recurso}\": 10}}'` (ver `ray status`).",
            file=sys.stderr,
        )


def main(argv: list[str] | None = None) -> None:
    args = _argumentos(argv)
    dominio = args.dominio
    recurso_de(dominio)
    if args.semilla and dominio not in SEMILLAS_POR_DOMINIO:
        raise SystemExit(
            f"No hay datos de ejemplo para {dominio!r} "
            f"(hay para: {', '.join(SEMILLAS_POR_DOMINIO)}). Arrancá sin --semilla."
        )

    _conectar(args.address, args.namespace)
    try:
        _avisar_ubicacion(dominio)
        try:
            servidor = levantar_servidores(
                (dominio,),
                ConfigRay(directorio_datos=str(args.datos.resolve())),
                args.namespace,
                multinodo=True,
                timeout_arranque=args.timeout_arranque,
            )[dominio]
        except ServidorSinNodo as error:
            raise SystemExit(str(error)) from None

        nodo = ray.get(servidor.nodo.remote(), timeout=ConfigRay().timeout)
        ip = next((n["NodeManagerAddress"] for n in ray.nodes() if n["NodeID"] == nodo), "¿?")
        print(f"Servidor {dominio} listo en el nodo {nodo[:8]} ({ip}).")
        if args.host in ("0.0.0.0", "::"):
            print(f"Web: http://{ray.util.get_node_ip_address()}:{args.port}/")
        else:
            print(f"Web: http://{args.host}:{args.port}/")

        backend = BackendRay((dominio,), args.namespace, conectar=True)
        if args.semilla:
            if asyncio.run(sembrar_dominio(backend, dominio)):
                print(f"Datos de ejemplo cargados en {dominio}.")
            else:
                print(f"{dominio} ya tenía usuarios: no se cargan datos de ejemplo.")
        app = crear_app(backend, semilla=False, exigir_sesion=True)
        uvicorn.run(app, host=args.host, port=args.port)
    finally:
        ray.shutdown()


if __name__ == "__main__":
    main()
