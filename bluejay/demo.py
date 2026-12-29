"""Guion de la demo de la Entrega 1 (plan_entrega_1.md, sección 5).

`uv run python -m bluejay.demo [--pausa]`
`uv run python -m bluejay.demo --cluster [--pausa]`: el guion de la Entrega 2 en el clúster
real (`bluejay/demo_cluster.py`).

Levanta alpha, beta y gamma como actores de Ray y recorre los diez pasos del guion,
imprimiendo las líneas de tiempo de Ana, Beto y Caro en cada uno. La propagación entre
servidores es asíncrona (D4): después de cada acción el guion **espera** a que el efecto
llegue al otro servidor, mide cuánto tardó y falla si no llega a tiempo.

`recorrer_guion` recibe los servidores ya levantados para que una prueba pueda correr el
mismo guion con tiempos cortos (`tests/federacion/test_demo.py`).
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

import ray
from ray.actor import ActorHandle

from bluejay.dominio.modelos import handle_desde_uri
from bluejay.dominio.servidor import ErrorOperacion
from bluejay.ray_app.config import ConfigRay
from bluejay.ray_app.servidor_actor import levantar_servidores

ALPHA, BETA, GAMMA = "alpha.local", "beta.local", "gamma.local"
DOMINIOS = (ALPHA, BETA, GAMMA)
ANA = "https://alpha.local/users/ana"
BETO = "https://beta.local/users/beto"
CARO = "https://gamma.local/users/caro"

# Usuario que se muestra en cada servidor: (dominio, username).
USUARIOS = ((ALPHA, "ana"), (BETA, "beto"), (GAMMA, "caro"))

Imprimir = Callable[[str], None]


class GuionFallido(RuntimeError):
    """Un efecto esperado no llegó a tiempo: la demo no puede seguir."""


@dataclass
class Demo:
    servidores: dict[str, ActorHandle]
    imprimir: Imprimir = print
    pausa: Callable[[], Awaitable[None]] | None = None
    timeout: float = 10.0
    retardos: list[tuple[str, float]] = field(default_factory=list)
    _paso: int = 0

    # --- Acceso a los servidores -----------------------------------------------------

    async def llamar(self, dominio: str, metodo: str, *args: Any, **kwargs: Any) -> Any:
        return await self.servidores[dominio].llamar.remote(metodo, *args, **kwargs)

    async def inicio(self, dominio: str, username: str) -> list[Any]:
        return await self.llamar(dominio, "linea_inicio", username)

    async def uris_inicio(self, dominio: str, username: str) -> list[str]:
        return [e.publicacion.uri for e in await self.inicio(dominio, username)]

    # --- Presentación ------------------------------------------------------------------

    async def paso(self, titulo: str) -> None:
        if self._paso and self.pausa is not None:
            await self.pausa()
        self._paso += 1
        self.imprimir("")
        self.imprimir(f"=== Paso {self._paso}. {titulo} " + "=" * max(0, 60 - len(titulo)))

    def nota(self, texto: str) -> None:
        self.imprimir(f"  · {texto}")

    async def mostrar_lineas(self) -> None:
        for dominio, username in USUARIOS:
            elementos = await self.inicio(dominio, username)
            self.imprimir(f"  Inicio de @{username}@{dominio} ({len(elementos)}):")
            if not elementos:
                self.imprimir("      (vacío)")
            for elemento in elementos:
                self.imprimir(f"      {_formatear(elemento)}")

    # --- Esperas -----------------------------------------------------------------------

    async def esperar(
        self,
        descripcion: str,
        condicion: Callable[[], Awaitable[bool]],
        es_propagacion: bool = True,
    ) -> float:
        """Espera activa hasta que `condicion` se cumpla y devuelve cuánto tardó. Si es una
        propagación entre servidores, la registra para la tabla del paso 10."""
        inicio = time.monotonic()
        while not await condicion():
            if time.monotonic() - inicio >= self.timeout:
                raise GuionFallido(f"no se cumplió a tiempo: {descripcion}")
            await asyncio.sleep(0.01)
        segundos = time.monotonic() - inicio
        if es_propagacion:
            self.retardos.append((descripcion, segundos))
        self.nota(f"{descripcion}: {segundos * 1000:.0f} ms")
        return segundos


def _formatear(elemento: Any) -> str:
    publicacion = elemento.publicacion
    texto = f"{handle_desde_uri(publicacion.autor)}: {publicacion.contenido!r}"
    if str(publicacion.visibilidad) == "followers":
        texto += "  [solo seguidores]"
    if elemento.republicacion is not None:
        texto += f"  (republicado por {handle_desde_uri(elemento.republicacion.actor)})"
    return texto


async def recorrer_guion(demo: Demo) -> None:
    """Los diez pasos de la sección 5 de plan_entrega_1.md."""
    alpha, gamma = demo.servidores[ALPHA], demo.servidores[GAMMA]

    # 1 -------------------------------------------------------------------------------
    await demo.paso("Levantar alpha.local, beta.local y gamma.local")
    for dominio in DOMINIOS:
        estado = await demo.servidores[dominio].estado.remote()
        demo.nota(f"{dominio}: actor de Ray con estado propio ({estado['usuarios']} usuarios)")

    # 2 -------------------------------------------------------------------------------
    await demo.paso("Crear a Ana, Beto (cuenta protegida) y Caro")
    await demo.llamar(ALPHA, "registrar_usuario", "ana", "Ana")
    await demo.llamar(BETA, "registrar_usuario", "beto", "Beto", protegida=True)
    await demo.llamar(GAMMA, "registrar_usuario", "caro", "Caro")
    demo.nota("@ana@alpha.local, @beto@beta.local (protegida), @caro@gamma.local")

    # 3 -------------------------------------------------------------------------------
    await demo.paso("Ana pide seguir a Beto -> pendiente -> Beto acepta")
    seguimiento = await demo.llamar(ALPHA, "seguir", "ana", "@beto@beta.local")
    demo.nota(f"en alpha, el seguimiento de Ana queda '{seguimiento.estado}'")

    async def beta_recibio_la_solicitud() -> bool:
        return await demo.llamar(BETA, "solicitudes", "beto") == [ANA]

    await demo.esperar("el Follow llega a beta", beta_recibio_la_solicitud)
    demo.nota("Beto tiene una solicitud pendiente de @ana@alpha.local y la acepta")
    await demo.llamar(BETA, "aceptar", "beto", ANA)

    async def ana_sigue_a_beto() -> bool:
        return await demo.llamar(ALPHA, "siguiendo", "ana") == [BETO]

    await demo.esperar("el Accept llega a alpha", ana_sigue_a_beto)

    # 4 -------------------------------------------------------------------------------
    await demo.paso("Caro sigue a Ana")
    await demo.llamar(GAMMA, "seguir", "caro", "@ana@alpha.local")

    async def caro_sigue_a_ana() -> bool:
        return await demo.llamar(GAMMA, "siguiendo", "caro") == [ANA]

    await demo.esperar("Follow a alpha y Accept automático de vuelta a gamma", caro_sigue_a_ana)

    # 5 -------------------------------------------------------------------------------
    await demo.paso("Beto publica (pública) -> aparece en el inicio de Ana")
    hola = await demo.llamar(BETA, "publicar", "beto", "Hola desde beta")

    async def ana_ve_hola() -> bool:
        return hola.uri in await demo.uris_inicio(ALPHA, "ana")

    await demo.esperar("el Create llega al inicio de Ana", ana_ve_hola)
    await demo.mostrar_lineas()

    # 6 -------------------------------------------------------------------------------
    await demo.paso("Ana republica -> Caro la ve en gamma")
    await demo.llamar(ALPHA, "republicar", "ana", hola.uri)
    demo.nota("gamma no tiene el original: guarda el Announce y se lo pide a beta (D12)")

    async def caro_ve_la_republicacion() -> bool:
        return hola.uri in await demo.uris_inicio(GAMMA, "caro")

    await demo.esperar("Announce a gamma + original pedido a beta", caro_ve_la_republicacion)
    await demo.mostrar_lineas()

    # 7 -------------------------------------------------------------------------------
    await demo.paso("Beto publica 'solo seguidores' -> Ana la ve, Caro no")
    privada = await demo.llamar(BETA, "publicar", "beto", "Solo para mis seguidores", "followers")

    async def ana_ve_la_privada() -> bool:
        return privada.uri in await demo.uris_inicio(ALPHA, "ana")

    await demo.esperar("la publicación llega al inicio de Ana", ana_ve_la_privada)
    try:
        await demo.llamar(ALPHA, "republicar", "ana", privada.uri)
    except ErrorOperacion as error:
        # Ray la envuelve en un `RayTaskError` (con el traceback remoto); `cause` es la
        # excepción original del núcleo.
        demo.nota(f"Ana intenta republicarla y alpha lo rechaza: {getattr(error, 'cause', error)}")
    else:
        raise GuionFallido("se pudo republicar una publicación 'solo seguidores'")
    estado_gamma = await gamma.estado.remote()
    demo.nota(
        f"gamma nunca la recibió: no tiene seguidores de Beto "
        f"({estado_gamma['publicaciones']} publicación guardada, la de la republicación)"
    )
    await demo.mostrar_lineas()

    # 8 -------------------------------------------------------------------------------
    await demo.paso("Beto elimina la primera publicación -> desaparece en alpha y gamma")
    await demo.llamar(BETA, "eliminar", "beto", hola.uri)
    demo.nota("el Delete va a alpha (la recibió) y a gamma (la pidió) (D13)")

    async def desaparecio_en_ambos() -> bool:
        en_alpha = hola.uri in await demo.uris_inicio(ALPHA, "ana")
        en_gamma = hola.uri in await demo.uris_inicio(GAMMA, "caro")
        return not en_alpha and not en_gamma

    await demo.esperar("el Delete llega a alpha y a gamma", desaparecio_en_ambos)
    await demo.mostrar_lineas()

    # 9 -------------------------------------------------------------------------------
    await demo.paso("gamma se desconecta -> Ana publica -> gamma se reconecta")
    await gamma.set_online.remote(False)
    demo.nota("gamma offline: no recibe actividades, pero sus usuarios siguen operando (D14)")
    mientras = await demo.llamar(ALPHA, "publicar", "ana", "Publicado con gamma desconectado")

    async def alpha_reintenta() -> bool:
        pendientes = (await alpha.transporte.remote())["pendientes"]
        return any(p["destino"] == GAMMA and p["intentos"] >= 1 for p in pendientes)

    await demo.esperar(
        "alpha detecta la falla y programa un reintento", alpha_reintenta, es_propagacion=False
    )
    for pendiente in (await alpha.transporte.remote())["pendientes"]:
        demo.nota(
            f"cola alpha -> {pendiente['destino']}: {pendiente['tipo']}, "
            f"{pendiente['intentos']} intento(s) fallido(s)"
        )
    if mientras.uri in await demo.uris_inicio(GAMMA, "caro"):
        raise GuionFallido("la publicación llegó a gamma estando offline")
    demo.nota("Caro todavía no la ve")
    await demo.mostrar_lineas()

    await gamma.set_online.remote(True)
    demo.nota("gamma se reconecta")

    async def caro_ve_la_nueva() -> bool:
        return mientras.uri in await demo.uris_inicio(GAMMA, "caro")

    await demo.esperar("gamma converge (próximo reintento de alpha)", caro_ve_la_nueva)
    transporte = await alpha.transporte.remote()
    demo.nota(
        f"cola de alpha: {len(transporte['pendientes'])} pendientes, "
        f"{len(transporte['dead_letters'])} dead letters"
    )
    await demo.mostrar_lineas()

    # 10 ------------------------------------------------------------------------------
    await demo.paso("Retardos de propagación observados en esta demo")
    ancho = max(len(descripcion) for descripcion, _ in demo.retardos)
    for descripcion, segundos in demo.retardos:
        demo.imprimir(f"  {descripcion:<{ancho}}  {segundos * 1000:8.0f} ms")
    demo.nota("con reintentos cada 1, 2, 4, 8 y 16 s, la convergencia de gamma depende de")
    demo.nota("cuánto estuvo offline: espera al próximo reintento de alpha (D6)")


async def _esperar_enter() -> None:
    await asyncio.to_thread(input, "\n  [Enter para seguir] ")


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if "--cluster" in argv:  # Entrega 2: en los dispositivos reales (`bluejay/demo_cluster.py`)
        from bluejay.demo_cluster import main as main_cluster

        return main_cluster([a for a in argv if a != "--cluster"])
    parser = argparse.ArgumentParser(description="Guion de la demo de Blue Jay (Entrega 1)")
    parser.add_argument(
        "--pausa", action="store_true", help="esperar Enter entre un paso y el siguiente"
    )
    args = parser.parse_args(argv)

    ray.init(log_to_driver=False, include_dashboard=False)
    try:
        servidores = levantar_servidores(DOMINIOS, ConfigRay(), namespace="bluejay-demo")
        demo = Demo(servidores, pausa=_esperar_enter if args.pausa else None)
        try:
            asyncio.run(recorrer_guion(demo))
        except GuionFallido as error:
            print(f"\nLa demo falló: {error}", file=sys.stderr)
            return 1
        print("\nDemo completa.")
        return 0
    finally:
        ray.shutdown()


if __name__ == "__main__":
    sys.exit(main())
