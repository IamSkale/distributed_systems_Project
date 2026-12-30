"""Localiza el actor de cada servidor por su dominio."""

from __future__ import annotations

import ray
from ray.actor import ActorHandle


class ServidorDesconocido(LookupError):
    """No hay ningún servidor registrado con ese dominio."""


class Directorio:
    """Resuelve dominios a actores y guarda el resultado en caché."""

    def __init__(self, namespace: str) -> None:
        self._namespace = namespace
        self._cache: dict[str, ActorHandle] = {}

    def resolver(self, dominio: str) -> ActorHandle:
        handle = self._cache.get(dominio)
        if handle is not None:
            return handle
        try:
            handle = ray.get_actor(dominio, namespace=self._namespace)
        except ValueError:
            raise ServidorDesconocido(f"No existe el servidor {dominio!r}") from None
        self._cache[dominio] = handle
        return handle

    def invalidar(self, dominio: str) -> None:
        self._cache.pop(dominio, None)
