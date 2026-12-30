"""Reglas de visibilidad: quién ve una publicación y a qué servidores se envía."""

from __future__ import annotations

from collections.abc import Iterable

from bluejay.dominio.modelos import Publicacion, Visibilidad, dominio_de

ABIERTAS = frozenset({Visibilidad.PUBLICA, Visibilidad.NO_LISTADA})


def puede_ver(
    publicacion: Publicacion,
    observador: str | None,
    seguidores_aceptados: Iterable[str],
) -> bool:
    """Indica si el observador puede ver la publicación."""
    if publicacion.visibilidad in ABIERTAS:
        return True
    if observador is None:
        return False
    if observador == publicacion.autor:
        return True
    if publicacion.visibilidad is Visibilidad.DIRECTA:
        return observador in publicacion.menciones
    return observador in set(seguidores_aceptados)


def destinos(seguidores_aceptados: Iterable[str], dominio_local: str) -> set[str]:
    """Servidores remotos con algún seguidor aceptado."""
    return {dominio_de(uri) for uri in seguidores_aceptados} - {dominio_local}


def destinos_de(
    publicacion: Publicacion, seguidores_aceptados: Iterable[str], dominio_local: str
) -> set[str]:
    """Servidores remotos a los que se envía una publicación."""
    if publicacion.visibilidad is Visibilidad.DIRECTA:
        return {dominio_de(uri) for uri in publicacion.menciones} - {dominio_local}
    return destinos(seguidores_aceptados, dominio_local)


def servidor_puede_ver(
    publicacion: Publicacion, dominio: str, seguidores_aceptados: Iterable[str]
) -> bool:
    """Indica si un servidor puede obtener la publicación."""
    if publicacion.visibilidad in ABIERTAS:
        return True
    return dominio in destinos_de(publicacion, seguidores_aceptados, "")
