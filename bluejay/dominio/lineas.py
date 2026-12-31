"""Líneas de tiempo: contenido, orden y paginación."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime

from bluejay.dominio.modelos import Publicacion, Republicacion


@dataclass(frozen=True, slots=True)
class ElementoLinea:
    """Publicación visible en una línea, quizá traída por una republicación."""

    publicacion: Publicacion
    republicacion: Republicacion | None = None

    @property
    def clave_orden(self) -> tuple[datetime, str]:
        """Clave para ordenar el elemento en la línea."""
        if self.republicacion is not None:
            return self.republicacion.clave_orden
        return self.publicacion.clave_orden

    @property
    def mostrada_por(self) -> str:
        """Actor por el que aparece: el autor o quien republicó."""
        if self.republicacion is not None:
            return self.republicacion.actor
        return self.publicacion.autor


Cursor = tuple[datetime, str]


def cursor_de(elemento: ElementoLinea) -> str:
    """Cursor de paginación de un elemento."""
    fecha, uri = elemento.clave_orden
    return f"{fecha.astimezone(UTC).isoformat()}|{uri}"


def parsear_cursor(cursor: str) -> Cursor:
    """Convierte el texto de un cursor en su clave de orden."""
    fecha, separador, uri = cursor.partition("|")
    if not separador or not uri:
        raise ValueError(f"Cursor inválido: {cursor!r}")
    try:
        momento = datetime.fromisoformat(fecha)
    except ValueError:
        raise ValueError(f"Cursor inválido: {cursor!r}") from None
    if momento.tzinfo is None:
        raise ValueError(f"Cursor inválido: {cursor!r}")
    return (momento, uri)


def ordenar(
    elementos: Iterable[ElementoLinea],
    limite: int | None = None,
    antes: str | Cursor | None = None,
) -> list[ElementoLinea]:
    """Ordena de más reciente a más antigua y aplica la paginación."""
    if isinstance(antes, str):
        antes = parsear_cursor(antes)
    if antes is not None:
        elementos = (e for e in elementos if e.clave_orden < antes)
    ordenados = sorted(elementos, key=lambda e: e.clave_orden, reverse=True)
    return ordenados if limite is None else ordenados[: max(limite, 0)]


@dataclass(frozen=True, slots=True)
class _Motivo:
    """Razón por la que una publicación está en un inicio."""

    actor: str
    republicacion: Republicacion | None = None


class LineaInicio:
    """Línea de inicio de un usuario local."""

    def __init__(self) -> None:
        self._entradas: dict[str, list[_Motivo]] = {}

    def __len__(self) -> int:
        return len(self._entradas)

    def __contains__(self, uri_publicacion: object) -> bool:
        return uri_publicacion in self._entradas

    def volcar(self) -> list[tuple[str, list[tuple[str, Republicacion | None]]]]:
        """Contenido de la línea, para guardarlo."""
        return [
            (uri, [(m.actor, m.republicacion) for m in motivos])
            for uri, motivos in self._entradas.items()
        ]

    @classmethod
    def cargar(
        cls, entradas: Iterable[tuple[str, list[tuple[str, Republicacion | None]]]]
    ) -> LineaInicio:
        """Reconstruye una línea guardada."""
        linea = cls()
        for uri, motivos in entradas:
            linea._entradas[uri] = [_Motivo(actor, rep) for actor, rep in motivos]
        return linea

    def agregar_publicacion(self, publicacion: Publicacion) -> None:
        """Agrega una publicación."""
        self._agregar(publicacion.uri, _Motivo(actor=publicacion.autor))

    def agregar_republicacion(self, republicacion: Republicacion) -> None:
        """Agrega una republicación."""
        self._agregar(
            republicacion.publicacion,
            _Motivo(actor=republicacion.actor, republicacion=republicacion),
        )

    def _agregar(self, uri_publicacion: str, motivo: _Motivo) -> None:
        motivos = self._entradas.setdefault(uri_publicacion, [])
        if motivo not in motivos:
            motivos.append(motivo)

    def quitar_publicacion(self, uri_publicacion: str) -> None:
        """Quita una publicación eliminada."""
        self._entradas.pop(uri_publicacion, None)

    def quitar_republicacion(self, uri_publicacion: str, uri_republicacion: str) -> None:
        """Quita una republicación deshecha."""
        self._filtrar(
            uri_publicacion,
            lambda m: m.republicacion is None or m.republicacion.uri != uri_republicacion,
        )

    def quitar_actor(self, actor: str) -> None:
        """Quita lo que llegó por un actor."""
        for uri in list(self._entradas):
            self._filtrar(uri, lambda m: m.actor != actor)

    def _filtrar(self, uri_publicacion: str, conservar) -> None:
        motivos = self._entradas.get(uri_publicacion)
        if motivos is None:
            return
        restantes = [m for m in motivos if conservar(m)]
        if restantes:
            self._entradas[uri_publicacion] = restantes
        else:
            del self._entradas[uri_publicacion]

    def elementos(
        self,
        publicaciones: Mapping[str, Publicacion],
        limite: int | None = None,
        antes: str | Cursor | None = None,
        mostrar: Callable[[ElementoLinea], bool] | None = None,
    ) -> list[ElementoLinea]:
        """Elementos visibles: cada publicación y, aparte, cada una de sus republicaciones."""
        visibles = []
        for uri, motivos in self._entradas.items():
            publicacion = publicaciones.get(uri)
            if publicacion is None:
                continue
            elementos = (ElementoLinea(publicacion, m.republicacion) for m in motivos)
            visibles += [e for e in elementos if mostrar is None or mostrar(e)]
        return ordenar(visibles, limite, antes)
