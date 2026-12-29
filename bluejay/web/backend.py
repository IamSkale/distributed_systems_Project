"""El *backend* de la API web: a qué se conectan las rutas.

Las rutas no saben si debajo hay núcleos en el mismo proceso o actores de Ray: solo ven el
protocolo `Backend`, cuyos métodos son asíncronos y llaman a los métodos de
`ServidorBlueJay` por nombre. Hay dos implementaciones con las mismas firmas, y ni las
rutas ni el frontend saben cuál tienen debajo: es la misma separación de dominio y
transporte de D2 (Conf. 2), un nivel más arriba.

- `BackendLocal` usa `RedLocal`: entrega síncrona, sin *backoff*, sin Ray.
- `BackendRay` hace `await actor.<metodo>.remote(...)` sobre un `ServidorActor` por dominio
  (Etapa D): entrega asíncrona con reintentos, colas acotadas y *dead letter* (D4, D6).
  Se elige con `BLUEJAY_BACKEND=ray` (ver `bluejay/web/app.py`).
"""

from __future__ import annotations

import asyncio
import functools
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Protocol

import ray
from ray.actor import ActorHandle
from ray.exceptions import RayActorError

from bluejay.dominio.actividades import ActividadInvalida
from bluejay.dominio.modelos import dominio_de
from bluejay.dominio.servidor import Resultado
from bluejay.ray_app.config import ConfigRay
from bluejay.ray_app.directorio import Directorio
from bluejay.ray_app.directorio import ServidorDesconocido as DominioNoRegistrado
from bluejay.ray_app.excepciones import ServidorNoDisponible

# Los métodos de `ServidorBlueJay` que la API puede invocar (los de federación quedan
# fuera). Se importan de `ray_app` (web -> ray_app es la dirección permitida): una sola lista.
from bluejay.ray_app.servidor_actor import METODOS, levantar_servidores
from bluejay.transporte_local import RedLocal
from bluejay.web.sesiones import hashear_clave

DOMINIOS_DEMO = ("alpha.local", "beta.local", "gamma.local")

# Contraseña de los usuarios de ejemplo (D29). Es de la demo: está en `docs/despliegue.md`.
CLAVE_SEMILLA = "bluejay"


@functools.cache
def _hash_semilla() -> str:
    """Un solo *hash* para todos los usuarios de ejemplo: argon2 es lento a propósito."""
    return hashear_clave(CLAVE_SEMILLA)


class ServidorDesconocido(LookupError):
    """No hay ningún servidor con ese dominio."""


class Backend(Protocol):
    async def dominios(self) -> list[str]: ...

    async def llamar(self, dominio: str, metodo: str, *args: Any, **kwargs: Any) -> Any:
        """Ejecuta `ServidorBlueJay.<metodo>` en `dominio`, encola sus entregas y devuelve
        el valor (no el `Resultado`)."""

    async def nombres(self, dominio: str, uris: list[str]) -> dict[str, str | None]:
        """Como `ServidorBlueJay.nombres`, pidiendo al origen los actores que no conoce."""

    async def online(self, dominio: str) -> bool: ...

    async def set_online(self, dominio: str, online: bool) -> None:
        """Modo *offline* (D14): las operaciones locales siguen; la federación se detiene."""

    async def transporte(self, dominio: str) -> dict[str, Any]:
        """Entregas pendientes y *dead letters* que salen de `dominio` (observabilidad)."""


class BackendLocal:
    """Núcleos en el mismo proceso conectados con `RedLocal`."""

    def __init__(self, dominios: tuple[str, ...] = DOMINIOS_DEMO) -> None:
        self.red = RedLocal(*dominios)

    def _exigir(self, dominio: str) -> None:
        if dominio not in self.red:
            raise ServidorDesconocido(f"No existe el servidor {dominio!r}")

    async def dominios(self) -> list[str]:
        return list(self.red.servidores)

    async def llamar(self, dominio: str, metodo: str, *args: Any, **kwargs: Any) -> Any:
        self._exigir(dominio)
        if metodo not in METODOS:
            raise ValueError(f"Método no permitido: {metodo!r}")
        valor = getattr(self.red[dominio], metodo)(*args, **kwargs)
        if isinstance(valor, Resultado):
            valor = self.red.hacer(dominio, valor)
        return valor

    async def nombres(self, dominio: str, uris: list[str]) -> dict[str, str | None]:
        self._exigir(dominio)
        servidor = self.red[dominio]
        nombres = servidor.nombres(uris)
        for uri, nombre in nombres.items():
            origen = dominio_de(uri)
            if nombre is not None or origen not in self.red:
                continue
            if dominio in self.red.desconectados or origen in self.red.desconectados:
                continue
            # obtener_actor: caché de actores remotos (Etapa D, tarea 6).
            persona = self.red[origen].servir_actor(uri)
            if persona is not None:
                try:
                    nombres[uri] = servidor.guardar_actor_remoto(persona, origen).nombre
                except ActividadInvalida:
                    pass
        return nombres

    async def online(self, dominio: str) -> bool:
        self._exigir(dominio)
        return dominio not in self.red.desconectados

    async def set_online(self, dominio: str, online: bool) -> None:
        self._exigir(dominio)
        if online:
            self.red.reconectar(dominio)
        else:
            self.red.desconectar(dominio)

    async def transporte(self, dominio: str) -> dict[str, Any]:
        """Misma forma que la de `ServidorActor.transporte`. `RedLocal` no tiene detector de
        fallos ni reconciliación (D22, D23): esas partes van vacías."""
        self._exigir(dominio)
        dead_letters = [d for d in self.red.dead_letters if d.remitente == dominio]
        return {
            "total_dead_letters": len(dead_letters),
            "encarnacion": 1,
            "pares": [],
            "reconciliacion": None,
            "pendientes": [
                {"destino": e.destino, "tipo": e.actividad["type"], "id": e.id_actividad}
                for _, e in self.red.pendientes(dominio)
            ],
            "dead_letters": [
                {
                    "destino": d.entrega.destino,
                    "tipo": d.entrega.actividad["type"],
                    "id": d.entrega.id_actividad,
                    "motivo": d.motivo,
                }
                for d in dead_letters
            ],
        }


class BackendRay:
    """`ServidorActor` de Ray, uno por dominio (Etapa D). Mismas firmas que `BackendLocal`;
    las rutas de la API no saben cuál de los dos tienen debajo (D2, un nivel más arriba).

    Dos modos:

    - **Creación** (Entrega 1, por defecto): crea los servidores de `dominios` con
      `levantar_servidores` y los libera en `cerrar`.
    - **Conexión** (`conectar=True`, Entrega 2, G.3): no crea nada; resuelve por nombre
      (`Directorio`, D16) los servidores que ya levantó `bluejay.nodo` y atiende solo a
      `dominios` (en la práctica, el del dispositivo). Los demás dominios se usan solo
      para pedirles actores remotos (`obtener_actor`), igual que hace la federación.
      `cerrar` no los destruye: son `detached` y pertenecen al nodo, no a la web.
    """

    def __init__(
        self,
        dominios: tuple[str, ...] = DOMINIOS_DEMO,
        namespace: str = "bluejay",
        config: ConfigRay | None = None,
        *,
        conectar: bool = False,
    ) -> None:
        self._dominios = dominios
        self._config = config or ConfigRay()
        self._conectado = conectar
        self._directorio = Directorio(namespace)
        if conectar:
            try:
                self._actores: dict[str, ActorHandle] = {
                    d: self._directorio.resolver(d) for d in dominios
                }
            except DominioNoRegistrado as error:
                raise ServidorDesconocido(
                    f"{error}: ¿se arrancó `bluejay.nodo` para ese dominio en el clúster?"
                ) from None
        else:
            self._actores = levantar_servidores(dominios, self._config, namespace)

    def _exigir(self, dominio: str) -> ActorHandle:
        try:
            return self._actores[dominio]
        except KeyError:
            raise ServidorDesconocido(f"No existe el servidor {dominio!r}") from None

    def _remoto(self, dominio: str) -> ActorHandle | None:
        """Handle de otro servidor, para `obtener_actor`. En modo conexión se resuelve por
        nombre en el GCS (D16); `None` si no existe (es un dominio que no está en el
        clúster: el nombre queda sin resolver, como cuando el origen está caído)."""
        if dominio in self._actores:
            return self._actores[dominio]
        if not self._conectado:
            return None
        try:
            return self._directorio.resolver(dominio)
        except DominioNoRegistrado:
            return None

    async def _esperar(self, objeto_ref: Any) -> Any:
        try:
            return await asyncio.wait_for(objeto_ref, timeout=self._config.timeout)
        except RayActorError as error:
            raise ServidorDesconocido(f"El servidor no responde: {error}") from error

    async def dominios(self) -> list[str]:
        return list(self._dominios)

    async def llamar(self, dominio: str, metodo: str, *args: Any, **kwargs: Any) -> Any:
        actor = self._exigir(dominio)
        return await self._esperar(actor.llamar.remote(metodo, *args, **kwargs))

    async def nombres(self, dominio: str, uris: list[str]) -> dict[str, str | None]:
        actor = self._exigir(dominio)
        nombres = await self._esperar(actor.llamar.remote("nombres", uris))
        for uri, nombre in nombres.items():
            if nombre is not None:
                continue
            origen = dominio_de(uri)
            remoto = self._remoto(origen)
            if remoto is None:
                continue
            # obtener_actor: caché de actores remotos (Etapa D, tarea 6).
            try:
                persona = await self._esperar(remoto.obtener_actor.remote(uri))
            except (ServidorNoDisponible, ServidorDesconocido, TimeoutError):
                # Tras un `RayActorError` se vuelve a resolver la próxima vez (D16).
                self._directorio.invalidar(origen)
                continue
            if persona is None:
                continue
            try:
                actor_remoto = await self._esperar(
                    actor.guardar_actor_remoto.remote(persona, origen)
                )
            except ActividadInvalida:
                continue
            nombres[uri] = actor_remoto.nombre
        return nombres

    async def online(self, dominio: str) -> bool:
        actor = self._exigir(dominio)
        return await self._esperar(actor.online.remote())

    async def set_online(self, dominio: str, online: bool) -> None:
        actor = self._exigir(dominio)
        await self._esperar(actor.set_online.remote(online))

    async def transporte(self, dominio: str) -> dict[str, Any]:
        actor = self._exigir(dominio)
        return await self._esperar(actor.transporte.remote())

    async def cerrar(self) -> None:
        """Libera los `ServidorActor` y sus `EntregadorActor` (fuera del protocolo `Backend`:
        solo lo usa quien creó el backend, p. ej., una prueba al terminar). En modo
        conexión solo suelta los handles: los servidores siguen vivos en su nodo."""
        if self._conectado:
            self._actores.clear()
            return
        for actor in self._actores.values():
            try:
                await self._esperar(actor.destruir.remote())
            except (ServidorDesconocido, TimeoutError):
                pass
            ray.kill(actor)
        self._actores.clear()


async def _esperar_propagacion(
    obtener: Callable[[], Awaitable[list[Any]]], minimo: int = 1
) -> None:
    """Con `BackendLocal` la entrega ya está resuelta cuando `llamar` vuelve (síncrono);
    con `BackendRay` viaja por el `EntregadorActor` (D4, asíncrono), así que el guion de
    la demo tiene que esperarla antes de depender de su efecto (p. ej., antes de
    `aceptar` una solicitud o de publicar algo que otro dominio debe recibir)."""
    for _ in range(100):
        if len(await obtener()) >= minimo:
            return
        await asyncio.sleep(0.05)
    raise TimeoutError("sembrar: una entrega no llegó a tiempo")


@dataclass(frozen=True)
class SemillaDominio:
    """Datos de ejemplo de **un** dominio: usuarios, seguimientos entre ellos y
    publicaciones (todo local: no depende de que los demás servidores estén arriba)."""

    usuarios: tuple[tuple[str, str, bool], ...]  # (username, nombre, protegida)
    seguimientos: tuple[tuple[str, str], ...] = ()  # (username, @seguido@mismo.dominio)
    publicaciones: tuple[tuple[str, str, str], ...] = ()  # (username, texto, visibilidad)


# La parte local de los datos de `sembrar` (G.5), repartida por dominio. Las relaciones
# entre dominios (Ana sigue a Beto, Caro sigue a Ana, la republicación) no se siembran:
# en varios dispositivos cada servidor arranca cuando arranca su dispositivo, y se hacen
# en vivo durante la demo (plan_entrega_2.md, sección 5), que es justamente lo que se
# quiere mostrar.
SEMILLAS_POR_DOMINIO: dict[str, SemillaDominio] = {
    "alpha.local": SemillaDominio(
        usuarios=(("ana", "Ana", False), ("dani", "Dani", False)),
        seguimientos=(("dani", "@ana@alpha.local"),),
        publicaciones=(("ana", "Probando Blue Jay desde alpha", "public"),),
    ),
    "beta.local": SemillaDominio(
        usuarios=(("beto", "Beto", True),),
        publicaciones=(
            ("beto", "Hola desde beta 👋", "public"),
            ("beto", "Esto solo lo ven mis seguidores", "followers"),
        ),
    ),
    "gamma.local": SemillaDominio(usuarios=(("caro", "Caro", False),)),
}


async def sembrar_dominio(backend: Backend, dominio: str) -> bool:
    """Carga los datos de ejemplo de `dominio` si el servidor está vacío (G.5).

    Devuelve `False` sin tocar nada si ya tiene usuarios: el servidor es `detached` y
    puede seguir vivo de una ejecución anterior de `bluejay.nodo`, así que volver a
    arrancar con `--semilla` no debe fallar ni duplicar nada (idempotencia, Conf. 4).
    """
    try:
        semilla = SEMILLAS_POR_DOMINIO[dominio]
    except KeyError:
        disponibles = ", ".join(SEMILLAS_POR_DOMINIO)
        raise ValueError(
            f"No hay datos de ejemplo para {dominio!r} (hay para: {disponibles})"
        ) from None
    if await backend.llamar(dominio, "usuarios"):
        return False
    for username, nombre, protegida in semilla.usuarios:
        await backend.llamar(
            dominio, "registrar_usuario", username, nombre, protegida, _hash_semilla()
        )
    for username, seguido in semilla.seguimientos:
        await backend.llamar(dominio, "seguir", username, seguido)
    for username, texto, visibilidad in semilla.publicaciones:
        await backend.llamar(dominio, "publicar", username, texto, visibilidad)
    return True


async def sembrar(backend: Backend) -> None:
    """Datos de ejemplo: el comienzo del guion de la demo (plan_entrega_1.md, sección 5)."""
    a, b, g = DOMINIOS_DEMO
    clave = _hash_semilla()
    await backend.llamar(a, "registrar_usuario", "ana", "Ana", clave_hash=clave)
    await backend.llamar(a, "registrar_usuario", "dani", "Dani", clave_hash=clave)
    await backend.llamar(b, "registrar_usuario", "beto", "Beto", protegida=True, clave_hash=clave)
    await backend.llamar(g, "registrar_usuario", "caro", "Caro", clave_hash=clave)

    await backend.llamar(a, "seguir", "ana", "@beto@beta.local")
    await _esperar_propagacion(lambda: backend.llamar(b, "solicitudes", "beto"))
    await backend.llamar(b, "aceptar", "beto", "https://alpha.local/users/ana")

    await backend.llamar(g, "seguir", "caro", "@ana@alpha.local")
    await backend.llamar(a, "seguir", "dani", "@ana@alpha.local")
    await _esperar_propagacion(lambda: backend.llamar(a, "seguidores", "ana"), minimo=2)

    hola = await backend.llamar(b, "publicar", "beto", "Hola desde beta 👋")
    await backend.llamar(b, "publicar", "beto", "Esto solo lo ven mis seguidores", "followers")
    # Ana solo puede republicar lo que alpha ya recibió. Las dos publicaciones de Beto
    # viajan por la misma cola beta -> alpha (FIFO por destino, D6): con ver dos basta.
    await _esperar_propagacion(lambda: backend.llamar(a, "linea_inicio", "ana"), minimo=2)
    await backend.llamar(a, "publicar", "ana", "Probando Blue Jay desde alpha")
    await backend.llamar(a, "republicar", "ana", hola.uri)
