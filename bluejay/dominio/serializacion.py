"""Convierte el estado de un servidor a JSON y viceversa."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import fields
from datetime import datetime
from typing import Any

from bluejay.dominio.lineas import LineaInicio
from bluejay.dominio.modelos import (
    ActorRemoto,
    Publicacion,
    Republicacion,
    Seguimiento,
    Tombstone,
    Usuario,
    uri_actividad,
)
from bluejay.dominio.servidor import LIMITE_CARACTERES, ServidorBlueJay

VERSION = 3

_CAMPOS_FECHA = frozenset({"creado", "obtenido", "publicada", "recibida", "eliminada", "editada"})


class EstadoIncompatible(ValueError):
    """El estado guardado es de otra versión o de otro dominio."""


def _a_dict(modelo: Any) -> dict[str, Any]:
    datos = {}
    for campo in fields(modelo):
        valor = getattr(modelo, campo.name)
        datos[campo.name] = valor.isoformat() if isinstance(valor, datetime) else valor
    return datos


def _desde_dict[T](clase: type[T], datos: dict[str, Any]) -> T:
    return clase(
        **{
            campo: datetime.fromisoformat(valor)
            if campo in _CAMPOS_FECHA and valor is not None
            else valor
            for campo, valor in datos.items()
        }
    )


def volcar(servidor: ServidorBlueJay) -> dict[str, Any]:
    """Convierte todo el estado a tipos de JSON."""
    return {
        "version": VERSION,
        "dominio": servidor.dominio,
        "usuarios": [_a_dict(u) for u in servidor._usuarios.values()],
        "actores_remotos": [_a_dict(a) for a in servidor._actores_remotos.values()],
        "publicaciones": [_a_dict(p) for p in servidor._publicaciones.values()],
        "republicaciones": [_a_dict(r) for r in servidor._republicaciones.values()],
        "tombstones": [_a_dict(t) for t in servidor._tombstones.values()],
        "seguimientos": [_a_dict(s) for s in servidor._seguimientos.values()],
        "inicio": {
            username: [
                {
                    "publicacion": uri,
                    "motivos": [
                        {
                            "actor": actor,
                            "republicacion": None if rep is None else _a_dict(rep),
                        }
                        for actor, rep in motivos
                    ],
                }
                for uri, motivos in linea.volcar()
            ]
            for username, linea in servidor._inicio.items()
        },
        "bloqueos": sorted([a, b] for a, b in servidor._bloqueos),
        "procesadas": {i: cuando.isoformat() for i, cuando in sorted(servidor._procesadas.items())},
        "pendientes": {
            uri: [_a_dict(r) for r in esperando] for uri, esperando in servidor._pendientes.items()
        },
        "enviada_a": {uri: sorted(d) for uri, d in servidor._enviada_a.items()},
        "likes": {uri: dict(quienes) for uri, quienes in servidor._likes.items()},
        "likes_version": dict(servidor._likes_version),
        "likes_ajenos": {uri: list(c) for uri, c in servidor._likes_ajenos.items()},
    }


def _migrar_1_a_2(datos: dict[str, Any]) -> dict[str, Any]:
    """Actualiza un estado guardado con el formato anterior."""
    cuando = datetime.now().astimezone().isoformat()
    return {
        **datos,
        "version": 2,
        "bloqueos": [],
        "procesadas": {i: cuando for i in datos["procesadas"]},
    }


def _migrar_2_a_3(datos: dict[str, Any]) -> dict[str, Any]:
    """Los "me gusta" pasan a guardar la actividad de cada uno."""
    return {
        **datos,
        "version": 3,
        "likes": {
            uri: {actor: uri_actividad(datos["dominio"]) for actor in quienes}
            for uri, quienes in datos["likes"].items()
        },
        "likes_version": {},
        "likes_ajenos": {},
    }


_MIGRACIONES: dict[int, Callable[[dict[str, Any]], dict[str, Any]]] = {
    1: _migrar_1_a_2,
    2: _migrar_2_a_3,
}


def cargar(
    datos: dict[str, Any], dominio: str, limite_caracteres: int = LIMITE_CARACTERES
) -> ServidorBlueJay:
    """Reconstruye un servidor a partir de su estado guardado."""
    while datos.get("version") in _MIGRACIONES:
        datos = _MIGRACIONES[datos["version"]](datos)
    if datos.get("version") != VERSION:
        raise EstadoIncompatible(
            f"El estado guardado es de la versión {datos.get('version')!r}; se esperaba {VERSION}"
        )
    if datos["dominio"] != dominio:
        raise EstadoIncompatible(
            f"El estado guardado es de {datos['dominio']!r}, no de {dominio!r}"
        )

    servidor = ServidorBlueJay(dominio, limite_caracteres)

    def por_uri[T](clase: type[T], clave: str) -> dict[str, T]:
        modelos = (_desde_dict(clase, d) for d in datos[clave])
        return {m.uri: m for m in modelos}  # type: ignore[attr-defined]

    servidor._usuarios = {d["username"]: _desde_dict(Usuario, d) for d in datos["usuarios"]}
    servidor._actores_remotos = por_uri(ActorRemoto, "actores_remotos")
    servidor._publicaciones = por_uri(Publicacion, "publicaciones")
    servidor._republicaciones = por_uri(Republicacion, "republicaciones")
    servidor._tombstones = por_uri(Tombstone, "tombstones")
    servidor._seguimientos = {
        (d["seguidor"], d["seguido"]): _desde_dict(Seguimiento, d) for d in datos["seguimientos"]
    }
    servidor._inicio = {
        username: LineaInicio.cargar(
            (
                entrada["publicacion"],
                [
                    (
                        m["actor"],
                        None
                        if m["republicacion"] is None
                        else _desde_dict(Republicacion, m["republicacion"]),
                    )
                    for m in entrada["motivos"]
                ],
            )
            for entrada in entradas
        )
        for username, entradas in datos["inicio"].items()
    }
    servidor._bloqueos = {(a, b) for a, b in datos["bloqueos"]}
    servidor._procesadas = {
        i: datetime.fromisoformat(cuando) for i, cuando in datos["procesadas"].items()
    }
    servidor._pendientes = {
        uri: [_desde_dict(Republicacion, d) for d in esperando]
        for uri, esperando in datos["pendientes"].items()
    }
    servidor._enviada_a = {uri: set(d) for uri, d in datos["enviada_a"].items()}
    servidor._likes = {uri: dict(quienes) for uri, quienes in datos["likes"].items()}
    servidor._likes_version = dict(datos["likes_version"])
    servidor._likes_ajenos = {uri: (n, v) for uri, (n, v) in datos["likes_ajenos"].items()}
    return servidor
