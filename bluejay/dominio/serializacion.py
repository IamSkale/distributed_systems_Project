"""Estado de un `ServidorBlueJay` <-> tipos de JSON (Etapa H, D20).

Python puro, como el resto del núcleo (D2): no sabe si el resultado va a SQLite o a otro
lado. `volcar` y `cargar` son inversas: `cargar(volcar(s))` se comporta igual que `s`,
incluidos los *tombstones* (D13), el registro de deduplicación (D7) y el orden de los
motivos de cada línea de inicio (D10).

Si cambia la forma del estado hay que subir `VERSION`: cargar un volcado de otra versión
falla de forma explícita en vez de perder datos en silencio.
"""

from __future__ import annotations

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
)
from bluejay.dominio.servidor import LIMITE_CARACTERES, ServidorBlueJay

VERSION = 1

_CAMPOS_FECHA = frozenset({"creado", "obtenido", "publicada", "recibida", "eliminada"})


class EstadoIncompatible(ValueError):
    """El volcado es de otra versión del formato o de otro dominio."""


def _a_dict(modelo: Any) -> dict[str, Any]:
    datos = {}
    for campo in fields(modelo):
        valor = getattr(modelo, campo.name)
        datos[campo.name] = valor.isoformat() if isinstance(valor, datetime) else valor
    return datos


def _desde_dict[T](clase: type[T], datos: dict[str, Any]) -> T:
    return clase(
        **{
            campo: datetime.fromisoformat(valor) if campo in _CAMPOS_FECHA else valor
            for campo, valor in datos.items()
        }
    )


def volcar(servidor: ServidorBlueJay) -> dict[str, Any]:
    """Todo el estado, solo con tipos de JSON. Los conjuntos se ordenan para que el mismo
    estado produzca siempre el mismo volcado."""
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
        "procesadas": sorted(servidor._procesadas),
        "pendientes": {
            uri: [_a_dict(r) for r in esperando] for uri, esperando in servidor._pendientes.items()
        },
        "enviada_a": {uri: sorted(d) for uri, d in servidor._enviada_a.items()},
        "likes": {uri: sorted(quienes) for uri, quienes in servidor._likes.items()},
    }


def cargar(
    datos: dict[str, Any], dominio: str, limite_caracteres: int = LIMITE_CARACTERES
) -> ServidorBlueJay:
    """Reconstruye el servidor. El límite de caracteres es configuración, no estado."""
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
    servidor._procesadas = set(datos["procesadas"])
    servidor._pendientes = {
        uri: [_desde_dict(Republicacion, d) for d in esperando]
        for uri, esperando in datos["pendientes"].items()
    }
    servidor._enviada_a = {uri: set(d) for uri, d in datos["enviada_a"].items()}
    servidor._likes = {uri: set(quienes) for uri, quienes in datos["likes"].items()}
    return servidor
