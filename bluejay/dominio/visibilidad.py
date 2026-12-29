"""Reglas de visibilidad (docs/visibilidad.md).

Funciones puras: reciben lo que el servidor sabe (quiénes son seguidores aceptados) y
responden quién puede ver una publicación y a qué servidores se envía. La regla de
privacidad se aplica en los dos extremos (docs/visibilidad.md, sección 2):

- **al enviar**: `destinos_de` nunca incluye un servidor que no tenga a quién mostrársela;
- **al leer**: `puede_ver` filtra por observador.

Un seguimiento `pending` no cuenta como seguidor para ningún efecto. Los bloqueos (D26) los
aplica el servidor encima de estas reglas: aquí no se conocen.

| Visibilidad | Quién la ve | A qué servidores va |
|---|---|---|
| pública, no listada | cualquiera | los de sus seguidores aceptados |
| solo seguidores | el autor y sus seguidores aceptados | los de sus seguidores aceptados |
| directa | el autor y los mencionados | **solo** los de los mencionados (D27) |
"""

from __future__ import annotations

from collections.abc import Iterable

from bluejay.dominio.modelos import Publicacion, Visibilidad, dominio_de

ABIERTAS = frozenset({Visibilidad.PUBLICA, Visibilidad.NO_LISTADA})


def puede_ver(
    publicacion: Publicacion,
    observador: str | None,
    seguidores_aceptados: Iterable[str],
) -> bool:
    """¿Puede `observador` (URI de un actor, o `None` si es anónimo) ver la publicación?

    `seguidores_aceptados` son las URIs de los seguidores aceptados del autor que conoce
    este servidor. Cada servidor solo conoce su parte del grafo: en un receptor basta con
    saber si el observador local sigue al autor (docs/visibilidad.md, sección 4).
    """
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
    """Servidores remotos con al menos un seguidor aceptado: una sola entrega por
    servidor, no una por seguidor (*shared inbox*, D5). El receptor calcula después a
    qué usuarios locales le llega."""
    return {dominio_de(uri) for uri in seguidores_aceptados} - {dominio_local}


def destinos_de(
    publicacion: Publicacion, seguidores_aceptados: Iterable[str], dominio_local: str
) -> set[str]:
    """Servidores remotos a los que se envía una publicación (docs/visibilidad.md, 2).

    Una "directa" va solo a los servidores de los mencionados (*fan-out* dirigido, D27):
    nunca a los de los seguidores. Las demás, a los de los seguidores aceptados, y ninguna
    sale hacia un servidor donde el autor no tenga seguidores aceptados.
    """
    if publicacion.visibilidad is Visibilidad.DIRECTA:
        return {dominio_de(uri) for uri in publicacion.menciones} - {dominio_local}
    return destinos(seguidores_aceptados, dominio_local)


def servidor_puede_ver(
    publicacion: Publicacion, dominio: str, seguidores_aceptados: Iterable[str]
) -> bool:
    """¿Puede el servidor `dominio` obtener la publicación con `obtener_objeto` (D12)?

    Es la misma regla que `destinos_de`: pedirla no abre una puerta trasera.
    """
    if publicacion.visibilidad in ABIERTAS:
        return True
    return dominio in destinos_de(publicacion, seguidores_aceptados, "")
