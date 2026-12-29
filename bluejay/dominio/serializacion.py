"""Estado de un `ServidorBlueJay` <-> tipos de JSON (Etapa H, D20).

Python puro, como el resto del núcleo (D2): no sabe si el resultado va a SQLite o a otro
lado. `volcar` y `cargar` son inversas: `cargar(volcar(s))` se comporta igual que `s`,
incluidos los *tombstones* (D13), el registro de deduplicación (D7) y el orden de los
motivos de cada línea de inicio (D10).

Si cambia la forma del estado hay que subir `VERSION` y agregar el paso a `_MIGRACIONES`:
un volcado de una versión vieja se migra al cargarlo, y uno de una versión desconocida falla
de forma explícita en vez de perder datos en silencio.

- Versión 1: Etapa H.
- Versión 2: bloqueos (D26), fecha de cada ID procesado (D30); las publicaciones suman
  menciones, versión y fecha de edición (D25, D27) y los usuarios, el hash de su clave (D29).
"""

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
)
from bluejay.dominio.servidor import LIMITE_CARACTERES, ServidorBlueJay

VERSION = 2

_CAMPOS_FECHA = frozenset({"creado", "obtenido", "publicada", "recibida", "eliminada", "editada"})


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
            campo: datetime.fromisoformat(valor)
            if campo in _CAMPOS_FECHA and valor is not None
            else valor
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
        "bloqueos": sorted([a, b] for a, b in servidor._bloqueos),
        "procesadas": {i: cuando.isoformat() for i, cuando in sorted(servidor._procesadas.items())},
        "pendientes": {
            uri: [_a_dict(r) for r in esperando] for uri, esperando in servidor._pendientes.items()
        },
        "enviada_a": {uri: sorted(d) for uri, d in servidor._enviada_a.items()},
        "likes": {uri: sorted(quienes) for uri, quienes in servidor._likes.items()},
    }


def _migrar_1_a_2(datos: dict[str, Any]) -> dict[str, Any]:
    """Sin bloqueos; los IDs procesados no tenían fecha: se toma la del volcado (se podan
    una ventana después de migrar, nunca antes). Los campos nuevos de los modelos tienen
    valor por defecto."""
    cuando = datetime.now().astimezone().isoformat()
    return {
        **datos,
        "version": 2,
        "bloqueos": [],
        "procesadas": {i: cuando for i in datos["procesadas"]},
    }


_MIGRACIONES: dict[int, Callable[[dict[str, Any]], dict[str, Any]]] = {1: _migrar_1_a_2}


def cargar(
    datos: dict[str, Any], dominio: str, limite_caracteres: int = LIMITE_CARACTERES
) -> ServidorBlueJay:
    """Reconstruye el servidor. El límite de caracteres es configuración, no estado."""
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
    servidor._likes = {uri: set(quienes) for uri, quienes in datos["likes"].items()}
    return servidor
