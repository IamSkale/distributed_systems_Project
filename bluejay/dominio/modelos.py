"""Modelos del dominio e identificadores."""

from __future__ import annotations

import re
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any
from urllib.parse import urlparse

USERNAME_RE = re.compile(r"^[a-z0-9_]{1,30}$")
DOMINIO_RE = re.compile(r"^[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)*$")
HANDLE_RE = re.compile(r"^@?(?P<username>[^@\s]+)@(?P<dominio>[^@\s]+)$")
# Mención con la forma `@usuario@dominio`.
MENCION_RE = re.compile(
    r"(?<![\w@])@(?P<username>[a-z0-9_]{1,30})@(?P<dominio>[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?)"
)


class Visibilidad(StrEnum):
    """Niveles de visibilidad de una publicación."""

    PUBLICA = "public"
    NO_LISTADA = "unlisted"
    SEGUIDORES = "followers"
    DIRECTA = "direct"


class EstadoSeguimiento(StrEnum):
    PENDIENTE = "pending"
    ACEPTADO = "accepted"


# --- Utilidades: fechas, validación e identificadores ---------------------------


def ahora() -> datetime:
    return datetime.now(UTC)


def validar_username(username: str) -> str:
    if not USERNAME_RE.fullmatch(username):
        raise ValueError(
            f"Nombre de usuario inválido: {username!r}. "
            "Solo se permiten minúsculas, números y '_' (de 1 a 30 caracteres)."
        )
    return username


def validar_dominio(dominio: str) -> str:
    if not DOMINIO_RE.fullmatch(dominio):
        raise ValueError(f"Dominio inválido: {dominio!r}")
    return dominio


def _exigir_zona_horaria(nombre: str, valor: datetime) -> None:
    if valor.tzinfo is None:
        raise ValueError(f"{nombre} debe tener zona horaria (usar UTC), se recibió {valor!r}")


def uri_actor(dominio: str, username: str) -> str:
    return f"https://{validar_dominio(dominio)}/users/{validar_username(username)}"


def uri_publicacion(dominio: str) -> str:
    """Genera la URI de una publicación nueva."""
    return f"https://{validar_dominio(dominio)}/posts/{uuid.uuid4()}"


def uri_actividad(dominio: str) -> str:
    """Genera la URI de una actividad nueva."""
    return f"https://{validar_dominio(dominio)}/activities/{uuid.uuid4()}"


def dominio_de(uri: str) -> str:
    """Servidor de origen de una URI."""
    dominio = urlparse(uri).hostname
    if not dominio:
        raise ValueError(f"URI sin dominio: {uri!r}")
    return dominio


def parsear_handle(handle: str) -> tuple[str, str]:
    """Separa un handle en usuario y dominio."""
    coincidencia = HANDLE_RE.fullmatch(handle.strip())
    if not coincidencia:
        raise ValueError(f"Handle inválido: {handle!r}. Formato esperado: @usuario@servidor")
    username = validar_username(coincidencia["username"])
    dominio = validar_dominio(coincidencia["dominio"])
    return username, dominio


def uri_desde_handle(handle: str) -> str:
    username, dominio = parsear_handle(handle)
    return uri_actor(dominio, username)


def extraer_menciones(texto: str) -> tuple[str, ...]:
    """Actores mencionados en un texto."""
    menciones: dict[str, None] = {}
    for coincidencia in MENCION_RE.finditer(texto.lower()):
        try:
            menciones[uri_actor(coincidencia["dominio"], coincidencia["username"])] = None
        except ValueError:
            continue
    return tuple(menciones)


def handle_desde_uri(uri: str) -> str:
    """Convierte la URI de un actor en su handle."""
    partes = urlparse(uri)
    segmentos = partes.path.strip("/").split("/")
    if len(segmentos) != 2 or segmentos[0] != "users" or not partes.hostname:
        raise ValueError(f"No es la URI de un actor: {uri!r}")
    return f"@{segmentos[1]}@{partes.hostname}"


# --- Actores ---------------------------------------------------------------------


@dataclass(slots=True)
class Usuario:
    """Usuario alojado en este servidor."""

    username: str
    dominio: str
    nombre: str
    protegida: bool = False
    creado: datetime = field(default_factory=ahora)
    clave_hash: str | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        validar_username(self.username)
        validar_dominio(self.dominio)
        _exigir_zona_horaria("creado", self.creado)

    @property
    def uri(self) -> str:
        return uri_actor(self.dominio, self.username)

    @property
    def handle(self) -> str:
        return f"@{self.username}@{self.dominio}"


@dataclass(slots=True)
class ActorRemoto:
    """Copia en caché de un usuario de otro servidor."""

    uri: str
    nombre: str
    protegida: bool = False
    obtenido: datetime = field(default_factory=ahora)

    def __post_init__(self) -> None:
        handle_desde_uri(self.uri)
        _exigir_zona_horaria("obtenido", self.obtenido)

    @property
    def dominio(self) -> str:
        return dominio_de(self.uri)

    @property
    def handle(self) -> str:
        return handle_desde_uri(self.uri)


# --- Contenido -------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Publicacion:
    """Publicación propia o copia recibida de otro servidor."""

    uri: str
    autor: str
    contenido: str
    visibilidad: Visibilidad
    publicada: datetime
    recibida: datetime = field(default_factory=ahora)
    menciones: tuple[str, ...] = ()
    version: int = 1
    editada: datetime | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "visibilidad", Visibilidad(self.visibilidad))
        object.__setattr__(self, "menciones", tuple(self.menciones))
        _exigir_zona_horaria("publicada", self.publicada)
        _exigir_zona_horaria("recibida", self.recibida)
        if self.editada is not None:
            _exigir_zona_horaria("editada", self.editada)
        if not isinstance(self.version, int) or self.version < 1:
            raise ValueError(f"Versión inválida: {self.version!r}")
        dominio_de(self.uri)
        handle_desde_uri(self.autor)
        for mencion in self.menciones:
            handle_desde_uri(mencion)

    @property
    def dominio_origen(self) -> str:
        return dominio_de(self.uri)

    @property
    def es_republicable(self) -> bool:
        """Indica si se puede republicar."""
        return self.visibilidad in (Visibilidad.PUBLICA, Visibilidad.NO_LISTADA)

    @property
    def es_listada(self) -> bool:
        """Indica si aparece en las líneas local y federada."""
        return self.visibilidad is Visibilidad.PUBLICA

    @property
    def clave_orden(self) -> tuple[datetime, str]:
        """Clave para ordenar en una línea de tiempo."""
        return (self.publicada, self.uri)


@dataclass(frozen=True, slots=True)
class Republicacion:
    """Republicación de una publicación, propia o ajena."""

    uri: str
    actor: str
    publicacion: str
    publicada: datetime
    recibida: datetime = field(default_factory=ahora)

    def __post_init__(self) -> None:
        _exigir_zona_horaria("publicada", self.publicada)
        _exigir_zona_horaria("recibida", self.recibida)
        dominio_de(self.uri)
        dominio_de(self.publicacion)
        handle_desde_uri(self.actor)

    @property
    def clave_orden(self) -> tuple[datetime, str]:
        return (self.publicada, self.uri)


@dataclass(frozen=True, slots=True)
class Tombstone:
    """Marca de una publicación eliminada."""

    uri: str
    eliminada: datetime = field(default_factory=ahora)

    def __post_init__(self) -> None:
        dominio_de(self.uri)
        _exigir_zona_horaria("eliminada", self.eliminada)


# --- Relaciones ------------------------------------------------------------------


@dataclass(slots=True)
class Seguimiento:
    """Relación de seguimiento entre dos usuarios."""

    seguidor: str
    seguido: str
    estado: EstadoSeguimiento = EstadoSeguimiento.PENDIENTE
    actividad: str | None = None
    creado: datetime = field(default_factory=ahora)

    def __post_init__(self) -> None:
        handle_desde_uri(self.seguidor)
        handle_desde_uri(self.seguido)
        if self.seguidor == self.seguido:
            raise ValueError("Un usuario no puede seguirse a sí mismo")
        self.estado = EstadoSeguimiento(self.estado)
        _exigir_zona_horaria("creado", self.creado)

    @property
    def aceptado(self) -> bool:
        return self.estado is EstadoSeguimiento.ACEPTADO

    def aceptar(self) -> None:
        self.estado = EstadoSeguimiento.ACEPTADO


# --- Comunicación entre servidores -----------------------------------------------


@dataclass(frozen=True, slots=True)
class Entrega:
    """Actividad pendiente de entregar a otro servidor."""

    destino: str
    actividad: dict[str, Any] = field(hash=False)
    seq: int | None = None

    def __post_init__(self) -> None:
        validar_dominio(self.destino)
        for campo in ("id", "type", "actor"):
            if campo not in self.actividad:
                raise ValueError(f"La actividad no tiene el campo obligatorio {campo!r}")

    @property
    def id_actividad(self) -> str:
        return self.actividad["id"]
