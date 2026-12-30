"""Conexión de la API web con los servidores, en memoria o sobre Ray."""

from __future__ import annotations

import asyncio
import functools
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Protocol

import ray
from ray.actor import ActorHandle
from ray.exceptions import RayActorError, RayTaskError

from bluejay.dominio.actividades import ActividadInvalida
from bluejay.dominio.modelos import dominio_de
from bluejay.dominio.servidor import Resultado
from bluejay.ray_app.config import ConfigRay
from bluejay.ray_app.directorio import Directorio
from bluejay.ray_app.directorio import ServidorDesconocido as DominioNoRegistrado
from bluejay.ray_app.excepciones import ServidorNoDisponible
from bluejay.ray_app.servidor_actor import METODOS, levantar_servidores
from bluejay.transporte_local import RedLocal
from bluejay.web.sesiones import hashear_clave

DOMINIOS_DEMO = ("alpha.local", "beta.local", "gamma.local")

# Contraseña de los usuarios de ejemplo.
CLAVE_SEMILLA = "bluejay"


@functools.cache
def _hash_semilla() -> str:
    """Hash de la contraseña de los usuarios de ejemplo."""
    return hashear_clave(CLAVE_SEMILLA)


class ServidorDesconocido(LookupError):
    """No hay ningún servidor con ese dominio."""


class Backend(Protocol):
    async def dominios(self) -> list[str]: ...

    async def llamar(self, dominio: str, metodo: str, *args: Any, **kwargs: Any) -> Any:
        """Ejecuta una operación en un servidor y devuelve su valor."""

    async def nombres(self, dominio: str, uris: list[str]) -> dict[str, str | None]:
        """Nombre visible de cada actor."""

    async def online(self, dominio: str) -> bool: ...

    async def set_online(self, dominio: str, online: bool) -> None:
        """Conecta o desconecta un servidor."""

    async def transporte(self, dominio: str) -> dict[str, Any]:
        """Estado de las entregas de un servidor."""


class BackendLocal:
    """Servidores en el mismo proceso."""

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
        """Estado de las entregas de un servidor."""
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
    """Servidores como actores de Ray, creados aquí o ya existentes."""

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
        """Actor de otro servidor, o `None` si no existe."""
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
            raise ServidorNoDisponible(
                "El servidor no responde. Prueba de nuevo en unos segundos."
            ) from error
        except RayTaskError as error:
            # El texto de la excepción de Ray es el rastro completo: se lanza la original.
            if isinstance(error.cause, Exception):
                raise error.cause from error
            raise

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
            try:
                persona = await self._esperar(remoto.obtener_actor.remote(uri))
            except (ServidorNoDisponible, ServidorDesconocido, TimeoutError):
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
        """Libera los servidores creados por este backend."""
        if self._conectado:
            self._actores.clear()
            return
        for actor in self._actores.values():
            try:
                await self._esperar(actor.destruir.remote())
            except (ServidorNoDisponible, TimeoutError):
                pass
            ray.kill(actor)
        self._actores.clear()


async def _esperar_propagacion(
    obtener: Callable[[], Awaitable[list[Any]]], minimo: int = 1
) -> None:
    """Espera a que una entrega surta efecto."""
    for _ in range(100):
        if len(await obtener()) >= minimo:
            return
        await asyncio.sleep(0.05)
    raise TimeoutError("sembrar: una entrega no llegó a tiempo")


@dataclass(frozen=True)
class SemillaDominio:
    """Datos de ejemplo de un dominio."""

    usuarios: tuple[tuple[str, str, bool], ...]
    seguimientos: tuple[tuple[str, str], ...] = ()
    publicaciones: tuple[tuple[str, str, str], ...] = ()


# Datos de ejemplo de cada dominio.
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
    """Carga los datos de ejemplo de un dominio si está vacío."""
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
    """Carga los datos de ejemplo de la demo."""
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
    await _esperar_propagacion(lambda: backend.llamar(a, "linea_inicio", "ana"), minimo=2)
    await backend.llamar(a, "publicar", "ana", "Probando Blue Jay desde alpha")
    await backend.llamar(a, "republicar", "ana", hola.uri)
