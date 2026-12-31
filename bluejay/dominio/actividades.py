"""Actividades que intercambian los servidores: construcción, validación y conversión."""

from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from bluejay.dominio.modelos import (
    ActorRemoto,
    Publicacion,
    Republicacion,
    Usuario,
    Visibilidad,
    dominio_de,
    handle_desde_uri,
    uri_actividad,
)

Actividad = dict[str, Any]


class ActividadInvalida(ValueError):
    """La actividad no cumple el formato esperado."""


class Tipo(StrEnum):
    CREATE = "Create"
    UPDATE = "Update"
    DELETE = "Delete"
    ANNOUNCE = "Announce"
    UNDO = "Undo"
    FOLLOW = "Follow"
    ACCEPT = "Accept"
    REJECT = "Reject"
    BLOCK = "Block"
    LIKE = "Like"


NOTE = "Note"
PERSON = "Person"
TOMBSTONE = "Tombstone"
LIKES = "Likes"
TIPOS_DESHACIBLES = {Tipo.FOLLOW, Tipo.ANNOUNCE, Tipo.BLOCK, Tipo.LIKE}


# --- Fechas ----------------------------------------------------------------------


def fecha_a_texto(valor: datetime) -> str:
    """Convierte una fecha a texto ISO 8601 en UTC."""
    if valor.tzinfo is None:
        raise ValueError(f"La fecha debe tener zona horaria: {valor!r}")
    return valor.astimezone(UTC).isoformat().replace("+00:00", "Z")


def texto_a_fecha(texto: str) -> datetime:
    """Convierte texto ISO 8601 a fecha."""
    try:
        valor = datetime.fromisoformat(texto)
    except (TypeError, ValueError) as error:
        raise ActividadInvalida(f"Fecha inválida: {texto!r}") from error
    if valor.tzinfo is None:
        raise ActividadInvalida(f"Fecha sin zona horaria: {texto!r}")
    return valor.astimezone(UTC)


# --- Construcción ----------------------------------------------------------------


def _resumen(actividad: Actividad) -> Actividad:
    """Copia mínima de una actividad para incrustarla en otra."""
    return {k: actividad[k] for k in ("id", "type", "actor", "object")}


def note(publicacion: Publicacion) -> dict[str, Any]:
    """Representa una publicación como objeto `Note`."""
    objeto: dict[str, Any] = {
        "id": publicacion.uri,
        "type": NOTE,
        "attributedTo": publicacion.autor,
        "content": publicacion.contenido,
        "visibility": str(publicacion.visibilidad),
        "published": fecha_a_texto(publicacion.publicada),
        "mentions": list(publicacion.menciones),
        "version": publicacion.version,
    }
    if publicacion.editada is not None:
        objeto["updated"] = fecha_a_texto(publicacion.editada)
    return objeto


def tombstone(uri_publicacion: str) -> dict[str, str]:
    """Representa una publicación eliminada."""
    return {"id": uri_publicacion, "type": TOMBSTONE}


def persona(usuario: Usuario) -> dict[str, Any]:
    """Representa un usuario local como objeto `Person`."""
    return {
        "id": usuario.uri,
        "type": PERSON,
        "preferredUsername": usuario.username,
        "name": usuario.nombre,
        "manuallyApprovesFollowers": usuario.protegida,
    }


def crear_create(publicacion: Publicacion) -> Actividad:
    return {
        "id": uri_actividad(publicacion.dominio_origen),
        "type": str(Tipo.CREATE),
        "actor": publicacion.autor,
        "published": fecha_a_texto(publicacion.publicada),
        "object": note(publicacion),
    }


def crear_update(publicacion: Publicacion) -> Actividad:
    """Edición de una publicación."""
    return {
        "id": uri_actividad(publicacion.dominio_origen),
        "type": str(Tipo.UPDATE),
        "actor": publicacion.autor,
        "object": note(publicacion),
    }


def crear_update_persona(usuario: Usuario) -> Actividad:
    """Cambio de perfil de un usuario."""
    return {
        "id": uri_actividad(usuario.dominio),
        "type": str(Tipo.UPDATE),
        "actor": usuario.uri,
        "object": persona(usuario),
    }


def crear_block(actor: str, bloqueado: str) -> Actividad:
    """Bloqueo de un usuario."""
    return {
        "id": uri_actividad(dominio_de(actor)),
        "type": str(Tipo.BLOCK),
        "actor": actor,
        "object": bloqueado,
    }


def crear_like(actor: str, uri_publicacion: str) -> Actividad:
    """ "Me gusta" a una publicación."""
    return {
        "id": uri_actividad(dominio_de(actor)),
        "type": str(Tipo.LIKE),
        "actor": actor,
        "object": uri_publicacion,
    }


def likes(uri_publicacion: str, cantidad: int, version: int) -> dict[str, Any]:
    """Conteo de "me gusta" de una publicación."""
    return {"id": uri_publicacion, "type": LIKES, "totalItems": cantidad, "version": version}


def crear_update_likes(autor: str, conteo: dict[str, Any]) -> Actividad:
    """Cambio en el conteo de "me gusta"."""
    return {
        "id": uri_actividad(dominio_de(autor)),
        "type": str(Tipo.UPDATE),
        "actor": autor,
        "object": conteo,
    }


def crear_delete(actor: str, uri_publicacion: str) -> Actividad:
    return {
        "id": uri_actividad(dominio_de(actor)),
        "type": str(Tipo.DELETE),
        "actor": actor,
        "object": uri_publicacion,
    }


def crear_announce(republicacion: Republicacion) -> Actividad:
    """Republicación de una publicación."""
    return {
        "id": republicacion.uri,
        "type": str(Tipo.ANNOUNCE),
        "actor": republicacion.actor,
        "published": fecha_a_texto(republicacion.publicada),
        "object": republicacion.publicacion,
    }


def crear_follow(seguidor: str, seguido: str) -> Actividad:
    """Solicitud de seguimiento."""
    return {
        "id": uri_actividad(dominio_de(seguidor)),
        "type": str(Tipo.FOLLOW),
        "actor": seguidor,
        "object": seguido,
    }


def crear_accept(follow: Actividad) -> Actividad:
    """Acepta una solicitud de seguimiento."""
    return _respuesta_a_follow(Tipo.ACCEPT, follow)


def crear_reject(follow: Actividad) -> Actividad:
    """Rechaza una solicitud de seguimiento."""
    return _respuesta_a_follow(Tipo.REJECT, follow)


def _respuesta_a_follow(tipo: Tipo, follow: Actividad) -> Actividad:
    seguido = follow["object"]
    return {
        "id": uri_actividad(dominio_de(seguido)),
        "type": str(tipo),
        "actor": seguido,
        "object": _resumen(follow),
    }


def crear_undo(actividad: Actividad) -> Actividad:
    """Deshace un seguimiento, una republicación, un bloqueo o un "me gusta"."""
    if actividad["type"] not in TIPOS_DESHACIBLES:
        raise ValueError(f"No se puede deshacer una actividad {actividad['type']!r}")
    actor = actividad["actor"]
    return {
        "id": uri_actividad(dominio_de(actor)),
        "type": str(Tipo.UNDO),
        "actor": actor,
        "object": _resumen(actividad),
    }


# --- Validación de lo recibido ----------------------------------------------------


def _texto(contenedor: dict[str, Any], campo: str) -> str:
    valor = contenedor.get(campo)
    if not isinstance(valor, str) or not valor:
        raise ActividadInvalida(f"Falta el campo {campo!r} o no es texto")
    return valor


def _uri(contenedor: dict[str, Any], campo: str) -> str:
    valor = _texto(contenedor, campo)
    try:
        dominio_de(valor)
    except ValueError as error:
        raise ActividadInvalida(f"{campo!r} no es una URI: {valor!r}") from error
    return valor


def _uri_actor(contenedor: dict[str, Any], campo: str) -> str:
    valor = _texto(contenedor, campo)
    try:
        handle_desde_uri(valor)
    except ValueError as error:
        raise ActividadInvalida(f"{campo!r} no es la URI de un actor: {valor!r}") from error
    return valor


def _fecha(contenedor: dict[str, Any], campo: str) -> str:
    """Valida la fecha y la normaliza a UTC."""
    return fecha_a_texto(texto_a_fecha(_texto(contenedor, campo)))


def _objeto_dict(actividad: Actividad) -> dict[str, Any]:
    objeto = actividad.get("object")
    if not isinstance(objeto, dict):
        raise ActividadInvalida("El campo 'object' debe ser un objeto")
    return objeto


def _exigir_mismo_dominio(uri: str, dominio: str, que: str) -> None:
    if dominio_de(uri) != dominio:
        raise ActividadInvalida(f"{que} {uri!r} no pertenece a {dominio!r}")


def _entero(contenedor: dict[str, Any], campo: str, minimo: int) -> int:
    valor = contenedor.get(campo)
    if isinstance(valor, bool) or not isinstance(valor, int) or valor < minimo:
        raise ActividadInvalida(f"El campo {campo!r} no es válido: {valor!r}")
    return valor


def validar_likes(objeto: Any, dominio_origen: str) -> dict[str, Any]:
    """Valida un conteo de "me gusta" recibido del servidor de origen."""
    if not isinstance(objeto, dict) or objeto.get("type") != LIKES:
        raise ActividadInvalida("Se esperaba un objeto de tipo 'Likes'")
    uri = _uri(objeto, "id")
    _exigir_mismo_dominio(uri, dominio_origen, "La publicación")
    return likes(uri, _entero(objeto, "totalItems", 0), _entero(objeto, "version", 0))


def validar_note(objeto: Any, dominio_origen: str) -> dict[str, Any]:
    """Valida una publicación recibida de otro servidor."""
    if not isinstance(objeto, dict) or objeto.get("type") != NOTE:
        raise ActividadInvalida("Se esperaba un objeto de tipo 'Note'")
    uri = _uri(objeto, "id")
    autor = _uri_actor(objeto, "attributedTo")
    _exigir_mismo_dominio(uri, dominio_origen, "La publicación")
    _exigir_mismo_dominio(autor, dominio_origen, "El autor")
    contenido = objeto.get("content")
    if not isinstance(contenido, str):
        raise ActividadInvalida("El campo 'content' debe ser texto")
    try:
        visibilidad = Visibilidad(objeto.get("visibility"))
    except ValueError as error:
        raise ActividadInvalida(f"Visibilidad desconocida: {objeto.get('visibility')!r}") from error
    menciones = objeto.get("mentions", [])
    if not isinstance(menciones, list):
        raise ActividadInvalida("El campo 'mentions' debe ser una lista")
    menciones = [_uri_actor({"mention": m}, "mention") for m in menciones]
    version = objeto.get("version", 1)
    if isinstance(version, bool) or not isinstance(version, int) or version < 1:
        raise ActividadInvalida(f"Versión inválida: {version!r}")
    normalizado: dict[str, Any] = {
        "id": uri,
        "type": NOTE,
        "attributedTo": autor,
        "content": contenido,
        "visibility": str(visibilidad),
        "published": _fecha(objeto, "published"),
        "mentions": menciones,
        "version": version,
    }
    if objeto.get("updated") is not None:
        normalizado["updated"] = _fecha(objeto, "updated")
    if objeto.get("likes") is not None:
        conteo = validar_likes(objeto["likes"], dominio_origen)
        if conteo["id"] != uri:
            raise ActividadInvalida("El conteo es de otra publicación")
        normalizado["likes"] = conteo
    return normalizado


def validar_objeto(objeto: Any, dominio_origen: str) -> dict[str, Any]:
    """Valida una publicación o la marca de su eliminación."""
    if isinstance(objeto, dict) and objeto.get("type") == TOMBSTONE:
        uri = _uri(objeto, "id")
        _exigir_mismo_dominio(uri, dominio_origen, "La publicación")
        return tombstone(uri)
    return validar_note(objeto, dominio_origen)


def validar_persona(objeto: Any, dominio_origen: str) -> dict[str, Any]:
    """Valida los datos de un actor remoto."""
    if not isinstance(objeto, dict) or objeto.get("type") != PERSON:
        raise ActividadInvalida("Se esperaba un objeto de tipo 'Person'")
    uri = _uri_actor(objeto, "id")
    _exigir_mismo_dominio(uri, dominio_origen, "El actor")
    nombre = objeto.get("name")
    if not isinstance(nombre, str):
        raise ActividadInvalida("El campo 'name' debe ser texto")
    return {
        "id": uri,
        "type": PERSON,
        "preferredUsername": handle_desde_uri(uri).split("@")[1],
        "name": nombre,
        "manuallyApprovesFollowers": bool(objeto.get("manuallyApprovesFollowers", False)),
    }


def _validar_create(actividad: Actividad, base: Actividad) -> Actividad:
    objeto = validar_note(_objeto_dict(actividad), dominio_de(base["actor"]))
    if objeto["attributedTo"] != base["actor"]:
        raise ActividadInvalida("El autor de la publicación no es quien envía el Create")
    return {**base, "published": objeto["published"], "object": objeto}


def _validar_update(actividad: Actividad, base: Actividad) -> Actividad:
    """Valida la edición de una publicación, un perfil o un conteo."""
    objeto = _objeto_dict(actividad)
    origen = dominio_de(base["actor"])
    if objeto.get("type") == PERSON:
        persona_valida = validar_persona(objeto, origen)
        if persona_valida["id"] != base["actor"]:
            raise ActividadInvalida("Solo el propio actor puede cambiar su perfil")
        return {**base, "object": persona_valida}
    if objeto.get("type") == LIKES:
        return {**base, "object": validar_likes(objeto, origen)}
    nota = validar_note(objeto, origen)
    if nota["attributedTo"] != base["actor"]:
        raise ActividadInvalida("Solo el autor puede editar la publicación")
    return {**base, "object": nota}


def _validar_block(actividad: Actividad, base: Actividad) -> Actividad:
    bloqueado = _uri_actor(actividad, "object")
    if bloqueado == base["actor"]:
        raise ActividadInvalida("Un usuario no puede bloquearse a sí mismo")
    return {**base, "object": bloqueado}


def _validar_delete(actividad: Actividad, base: Actividad) -> Actividad:
    objeto = actividad.get("object")
    if isinstance(objeto, dict):
        objeto = objeto.get("id")
    uri = _uri({"object": objeto}, "object")
    _exigir_mismo_dominio(
        uri, dominio_de(base["actor"]), "Solo se pueden eliminar objetos propios:"
    )
    return {**base, "object": uri}


def _validar_announce(actividad: Actividad, base: Actividad) -> Actividad:
    return {
        **base,
        "published": _fecha(actividad, "published"),
        "object": _uri(actividad, "object"),
    }


def _validar_like(actividad: Actividad, base: Actividad) -> Actividad:
    return {**base, "object": _uri(actividad, "object")}


def _validar_follow(actividad: Actividad, base: Actividad) -> Actividad:
    seguido = _uri_actor(actividad, "object")
    if seguido == base["actor"]:
        raise ActividadInvalida("Un usuario no puede seguirse a sí mismo")
    return {**base, "object": seguido}


def _validar_follow_incrustado(objeto: dict[str, Any]) -> Actividad:
    if objeto.get("type") != Tipo.FOLLOW:
        raise ActividadInvalida("Se esperaba un 'Follow' incrustado")
    return {
        "id": _uri(objeto, "id"),
        "type": str(Tipo.FOLLOW),
        "actor": _uri_actor(objeto, "actor"),
        "object": _uri_actor(objeto, "object"),
    }


def _validar_respuesta(actividad: Actividad, base: Actividad) -> Actividad:
    follow = _validar_follow_incrustado(_objeto_dict(actividad))
    if follow["object"] != base["actor"]:
        raise ActividadInvalida("Solo el usuario seguido puede aceptar o rechazar el Follow")
    return {**base, "object": follow}


def _validar_undo(actividad: Actividad, base: Actividad) -> Actividad:
    objeto = _objeto_dict(actividad)
    tipo = objeto.get("type")
    if tipo == Tipo.FOLLOW:
        deshecha = _validar_follow_incrustado(objeto)
    elif tipo == Tipo.BLOCK:
        deshecha = {
            "id": _uri(objeto, "id"),
            "type": str(Tipo.BLOCK),
            "actor": _uri_actor(objeto, "actor"),
            "object": _uri_actor(objeto, "object"),
        }
    elif tipo in (Tipo.ANNOUNCE, Tipo.LIKE):
        deshecha = {
            "id": _uri(objeto, "id"),
            "type": str(tipo),
            "actor": _uri_actor(objeto, "actor"),
            "object": _uri(objeto, "object"),
        }
    else:
        raise ActividadInvalida(f"No se puede deshacer una actividad {tipo!r}")
    if deshecha["actor"] != base["actor"]:
        raise ActividadInvalida("Solo quien hizo la actividad puede deshacerla")
    return {**base, "object": deshecha}


_VALIDADORES = {
    Tipo.CREATE: _validar_create,
    Tipo.UPDATE: _validar_update,
    Tipo.BLOCK: _validar_block,
    Tipo.DELETE: _validar_delete,
    Tipo.ANNOUNCE: _validar_announce,
    Tipo.FOLLOW: _validar_follow,
    Tipo.ACCEPT: _validar_respuesta,
    Tipo.REJECT: _validar_respuesta,
    Tipo.UNDO: _validar_undo,
    Tipo.LIKE: _validar_like,
}


def validar(actividad: Any, dominio_remitente: str) -> Actividad:
    """Valida una actividad recibida y devuelve una copia normalizada."""
    if not isinstance(actividad, dict):
        raise ActividadInvalida("La actividad debe ser un objeto")
    try:
        tipo = Tipo(actividad.get("type"))
    except ValueError as error:
        raise ActividadInvalida(
            f"Tipo de actividad desconocido: {actividad.get('type')!r}"
        ) from error

    base = {
        "id": _uri(actividad, "id"),
        "type": str(tipo),
        "actor": _uri_actor(actividad, "actor"),
    }
    _exigir_mismo_dominio(base["actor"], dominio_remitente, "El actor")
    _exigir_mismo_dominio(base["id"], dominio_remitente, "La actividad")
    return _VALIDADORES[tipo](actividad, base)


# --- Conversión a modelos ---------------------------------------------------------


def publicacion_desde_note(objeto: dict[str, Any]) -> Publicacion:
    """Convierte un `Note` en `Publicacion`."""
    actualizada = objeto.get("updated")
    return Publicacion(
        uri=objeto["id"],
        autor=objeto["attributedTo"],
        contenido=objeto["content"],
        visibilidad=Visibilidad(objeto["visibility"]),
        publicada=texto_a_fecha(objeto["published"]),
        menciones=tuple(objeto.get("mentions", ())),
        version=objeto.get("version", 1),
        editada=None if actualizada is None else texto_a_fecha(actualizada),
    )


def republicacion_desde_announce(actividad: Actividad) -> Republicacion:
    """Convierte un `Announce` en `Republicacion`."""
    return Republicacion(
        uri=actividad["id"],
        actor=actividad["actor"],
        publicacion=actividad["object"],
        publicada=texto_a_fecha(actividad["published"]),
    )


def actor_remoto_desde_persona(objeto: dict[str, Any]) -> ActorRemoto:
    """Convierte un `Person` en `ActorRemoto`."""
    return ActorRemoto(
        uri=objeto["id"],
        nombre=objeto["name"],
        protegida=objeto["manuallyApprovesFollowers"],
    )
