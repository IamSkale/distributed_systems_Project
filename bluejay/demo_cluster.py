"""Guion de la demo de la Entrega 2 en el clúster real, por terminal (Etapa M, tarea 7).

    uv run python -m bluejay.demo --cluster [--pausa] [--nodos alpha beta gamma]

Es el respaldo de la demo en los navegadores (`plan_entrega_2.md`, sección 5): recorre los
mismos pasos contra servidores repartidos en los dispositivos, imprimiendo las líneas de
tiempo y midiendo cada propagación con el reloj de este proceso (D31).

Crea servidores **propios de la demo** (`alpha.demo`, `beta.demo`, `gamma.demo`) en un
*namespace* nuevo. Piden el mismo recurso que los de `bluejay.nodo` (`bluejay_alpha`, ...),
así que cada uno vive en el dispositivo de su nombre, pero no tocan los datos de los
servidores de la demo en el navegador y el guion se puede repetir. Al terminar se borran.

`recorrer_guion` recibe los servidores ya levantados: la prueba
`tests/multinodo/test_demo_cluster.py` lo corre sobre el clúster simulado.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import uuid
from typing import Any

import ray
from ray.actor import ActorHandle

from bluejay.demo import Demo, GuionFallido, _esperar_enter, _formatear
from bluejay.dominio.modelos import uri_actor
from bluejay.dominio.servidor import ErrorOperacion
from bluejay.ray_app.config import ConfigRay
from bluejay.ray_app.servidor_actor import levantar_servidores, recurso_de

SUFIJO = "demo"


class DemoCluster(Demo):
    """El `Demo` de la Entrega 1 con dominios elegibles (los del clúster)."""

    def __init__(self, servidores: dict[str, ActorHandle], **kwargs: Any) -> None:
        super().__init__(servidores, **kwargs)
        self.alpha, self.beta, self.gamma = list(servidores)
        self.ana = uri_actor(self.alpha, "ana")
        self.beto = uri_actor(self.beta, "beto")
        self.caro = uri_actor(self.gamma, "caro")

    async def mostrar_lineas(self) -> None:
        for dominio, username in ((self.alpha, "ana"), (self.beta, "beto"), (self.gamma, "caro")):
            elementos = await self.inicio(dominio, username)
            self.imprimir(f"  Inicio de @{username}@{dominio} ({len(elementos)}):")
            if not elementos:
                self.imprimir("      (vacío)")
            for elemento in elementos:
                texto = _formatear(elemento)
                if elemento.publicacion.editada is not None:
                    texto += "  (editada)"
                self.imprimir(f"      {texto}")

    async def estado_par(self, desde: str, par: str) -> str | None:
        pares = (await self.servidores[desde].transporte.remote())["pares"]
        return next((p["estado"] for p in pares if p["dominio"] == par), None)


async def recorrer_guion(demo: DemoCluster) -> None:
    """La sección 5 de `plan_entrega_2.md`, sin el registro con contraseña (es de la web)."""
    a, b, g = demo.alpha, demo.beta, demo.gamma

    await demo.paso("Cada servidor en su dispositivo (D19)")
    for dominio, servidor in demo.servidores.items():
        nodo = await servidor.nodo.remote()
        ip = next((n["NodeManagerAddress"] for n in ray.nodes() if n["NodeID"] == nodo), "?")
        demo.nota(f"{dominio}: nodo {nodo[:8]} ({ip}), recurso {recurso_de(dominio)}")

    await demo.paso("Crear a Ana, Beto (cuenta protegida) y Caro")
    await demo.llamar(a, "registrar_usuario", "ana", "Ana")
    await demo.llamar(b, "registrar_usuario", "beto", "Beto", protegida=True)
    await demo.llamar(g, "registrar_usuario", "caro", "Caro")

    await demo.paso("Ana pide seguir a Beto -> Beto acepta desde su dispositivo. Caro sigue a Ana")
    await demo.llamar(a, "seguir", "ana", f"@beto@{b}")

    async def llego_la_solicitud() -> bool:
        return await demo.llamar(b, "solicitudes", "beto") == [demo.ana]

    await demo.esperar(f"el Follow llega a {b}", llego_la_solicitud)
    await demo.llamar(b, "aceptar", "beto", demo.ana)
    await demo.llamar(g, "seguir", "caro", f"@ana@{a}")

    async def todos_aceptados() -> bool:
        return await demo.llamar(a, "siguiendo", "ana") == [demo.beto] and await demo.llamar(
            g, "siguiendo", "caro"
        ) == [demo.ana]

    await demo.esperar("los dos Accept vuelven", todos_aceptados)

    await demo.paso("Beto publica -> Ana la ve. Ana republica -> Caro la ve")
    hola = await demo.llamar(b, "publicar", "beto", "Hola desde beta")

    async def ana_la_ve() -> bool:
        return hola.uri in await demo.uris_inicio(a, "ana")

    await demo.esperar("el Create llega al inicio de Ana", ana_la_ve)
    await demo.llamar(a, "republicar", "ana", hola.uri)

    async def caro_la_ve() -> bool:
        return hola.uri in await demo.uris_inicio(g, "caro")

    await demo.esperar(f"Announce a {g} + original pedido a {b} (D12)", caro_la_ve)
    await demo.mostrar_lineas()

    await demo.paso("Beto edita la publicación -> la edición llega a alpha y gamma (D25)")
    await demo.llamar(b, "editar", "beto", hola.uri, "Hola desde beta (editado)")

    async def editada_en_ambos() -> bool:
        for dominio, username in ((a, "ana"), (g, "caro")):
            linea = await demo.inicio(dominio, username)
            if not any(e.publicacion.version == 2 for e in linea):
                return False
        return True

    await demo.esperar("el Update llega a los dos", editada_en_ambos)

    await demo.paso("Beto publica 'solo seguidores' -> Ana la ve, Caro no")
    privada = await demo.llamar(b, "publicar", "beto", "Solo para mis seguidores", "followers")

    async def ana_ve_la_privada() -> bool:
        return privada.uri in await demo.uris_inicio(a, "ana")

    await demo.esperar("la privada llega al inicio de Ana", ana_ve_la_privada)
    if privada.uri in await demo.uris_inicio(g, "caro"):
        raise GuionFallido("Caro ve una publicación 'solo seguidores' de Beto")
    await demo.mostrar_lineas()

    await demo.paso("Caro bloquea a Ana -> Ana deja de ver el perfil de Caro (D26)")
    await demo.llamar(g, "publicar", "caro", "Algo de Caro")
    await demo.llamar(g, "bloquear", "caro", f"@ana@{a}")

    async def alpha_se_entero() -> bool:
        perfil = await demo.llamar(a, "perfil", f"@caro@{g}", "ana")
        return perfil["te_bloquea"]

    await demo.esperar(f"el Block llega a {a}", alpha_se_entero)
    vistas = await demo.llamar(a, "linea_perfil", f"@caro@{g}", "ana")
    demo.nota(f"perfil de Caro visto por Ana en {a}: {len(vistas)} publicaciones")
    demo.nota(f"Caro ya no sigue a Ana: {await demo.llamar(g, 'siguiendo', 'caro')}")

    await demo.paso(f"{g} se cae -> {b} lo ve caído -> Beto publica y elimina -> vuelve")
    await demo.llamar(g, "desbloquear", "caro", f"@ana@{a}")
    await demo.llamar(g, "seguir", "caro", f"@beto@{b}")

    async def pidio_seguir() -> bool:
        return demo.caro in await demo.llamar(b, "solicitudes", "beto")

    await demo.esperar(f"la solicitud de Caro llega a {b} (Beto es protegida)", pidio_seguir)
    await demo.llamar(b, "aceptar", "beto", demo.caro)

    async def caro_sigue_a_beto() -> bool:
        return demo.beto in await demo.llamar(g, "siguiendo", "caro")

    await demo.esperar(f"Caro sigue a Beto (para que {b} le envíe)", caro_sigue_a_beto)
    await demo.servidores[g].set_online.remote(False)

    async def b_lo_ve_caido() -> bool:
        return await demo.estado_par(b, g) == "caido"

    await demo.esperar(f"el detector de {b} marca caído a {g} (D22)", b_lo_ve_caido, False)
    nueva = await demo.llamar(b, "publicar", "beto", "Publicado con gamma caída")
    borrar = await demo.llamar(b, "publicar", "beto", "Esta se borra con gamma caída")
    await demo.llamar(b, "eliminar", "beto", borrar.uri)
    transporte = await demo.servidores[b].transporte.remote()
    demo.nota(
        f"cola de {b}: {len(transporte['pendientes'])} pendientes, sin gastar intentos; "
        f"{transporte['total_dead_letters']} dead letters"
    )
    await demo.servidores[g].set_online.remote(True)

    async def gamma_convergio() -> bool:
        uris = await demo.uris_inicio(g, "caro")
        return nueva.uri in uris and borrar.uri not in uris

    await demo.esperar(f"{g} converge al volver", gamma_convergio)
    await demo.mostrar_lineas()

    await demo.paso("Retardos observados en esta demo (un solo reloj, D31)")
    ancho = max(len(descripcion) for descripcion, _ in demo.retardos)
    for descripcion, segundos in demo.retardos:
        demo.imprimir(f"  {descripcion:<{ancho}}  {segundos * 1000:8.0f} ms")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Guion de la demo en el clúster real")
    parser.add_argument("--pausa", action="store_true", help="Enter entre pasos")
    parser.add_argument("--nodos", nargs=3, default=["alpha", "beta", "gamma"])
    parser.add_argument("--address", default="auto")
    args = parser.parse_args(argv)

    ray.init(address=args.address, namespace=f"demo-{uuid.uuid4()}", log_to_driver=False)
    servidores: dict[str, ActorHandle] = {}
    try:
        dominios = tuple(f"{n}.{SUFIJO}" for n in args.nodos)
        faltan = [recurso_de(d) for d in dominios if recurso_de(d) not in ray.cluster_resources()]
        if faltan:
            raise SystemExit(f"Ningún nodo ofrece {', '.join(faltan)} (ver `ray status`).")
        config = ConfigRay(directorio_datos=f"~/.local/share/bluejay-demo/{uuid.uuid4().hex[:8]}")
        servidores = levantar_servidores(dominios, config, multinodo=True)
        demo = DemoCluster(servidores, pausa=_esperar_enter if args.pausa else None, timeout=30)
        try:
            asyncio.run(recorrer_guion(demo))
        except (GuionFallido, ErrorOperacion) as error:
            print(f"\nLa demo falló: {error}", file=sys.stderr)
            return 1
        print("\nDemo completa.")
        return 0
    finally:
        for servidor in servidores.values():
            try:
                ray.get(servidor.destruir.remote(), timeout=10)
            except Exception:  # noqa: BLE001 - mejor esfuerzo
                pass
            ray.kill(servidor, no_restart=True)
        ray.shutdown()
