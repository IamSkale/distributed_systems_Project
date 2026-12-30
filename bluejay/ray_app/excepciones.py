"""Errores de la capa de Ray."""

from __future__ import annotations

from ray.exceptions import RayActorError

from bluejay.ray_app.directorio import ServidorDesconocido


class ServidorNoDisponible(Exception):
    """El servidor no puede atender en este momento."""


class ServidorSinNodo(RuntimeError):
    """Un servidor no arrancó a tiempo."""


# Errores que se pueden reintentar.
ERRORES_TRANSPORTE = (RayActorError, ServidorNoDisponible, ServidorDesconocido, TimeoutError)
