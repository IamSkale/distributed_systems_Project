"""`Almacen`: la base SQLite de un servidor, en el disco de su nodo (Etapa H, D20).

Un archivo por dominio y un solo escritor, el `ServidorActor` de ese dominio
(*shared-nothing*, Conf. 3). Tres tablas:

- `estado`: el núcleo serializado (`bluejay.dominio.serializacion`), una sola fila.
- `outbox`: entregas no confirmadas. El `id` crece siempre y **nunca se reutiliza**
  (`AUTOINCREMENT`): es el orden FIFO y la marca con la que el entregador descarta repetidos.
- `metadatos`: encarnación (y las secuencias de D23, cuando exista la Etapa I).

`guardar` escribe el estado y las entregas que generó en **la misma transacción**: tras un
*crash* están las dos cosas o ninguna. Con `synchronous=FULL`, cuando `guardar` vuelve, la
transacción sobrevive también a un corte de energía (en modo WAL, `NORMAL` no lo garantiza).
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from bluejay.dominio.modelos import Entrega, validar_dominio

_ESQUEMA = """
CREATE TABLE IF NOT EXISTS estado (
    unica INTEGER PRIMARY KEY CHECK (unica = 1),
    datos TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    destino TEXT NOT NULL,
    actividad TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS metadatos (
    clave TEXT PRIMARY KEY,
    valor TEXT NOT NULL
);
"""


@dataclass(frozen=True, slots=True)
class FilaOutbox:
    id: int
    destino: str
    actividad: dict[str, Any]


class Almacen:
    def __init__(self, directorio: str | Path, dominio: str) -> None:
        directorio = Path(directorio)
        if not directorio.is_absolute():
            # Con `uv run`, Ray ejecuta los actores desde una copia temporal del proyecto:
            # una ruta relativa dejaría la base en /tmp sin avisar.
            raise ValueError(f"El directorio de datos debe ser absoluto: {str(directorio)!r}")
        directorio.mkdir(parents=True, exist_ok=True)
        self.ruta = directorio / f"{validar_dominio(dominio)}.db"
        # Sin concurrencia real: todo pasa por el bucle de eventos del actor. El control de
        # hilo se desactiva porque Ray no promete construir el actor en ese mismo hilo.
        self._db = sqlite3.connect(self.ruta, check_same_thread=False)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")
        self._db.executescript(_ESQUEMA)

    def cerrar(self) -> None:
        self._db.close()

    # --- Estado y outbox ---------------------------------------------------------------

    def leer_estado(self) -> str | None:
        fila = self._db.execute("SELECT datos FROM estado").fetchone()
        return None if fila is None else fila[0]

    def guardar(self, estado: str, entregas: list[Entrega]) -> None:
        with self._db:  # una transacción: se confirma entera o se deshace entera
            self._db.execute(
                "INSERT OR REPLACE INTO estado (unica, datos) VALUES (1, ?)", (estado,)
            )
            self._db.executemany(
                "INSERT INTO outbox (destino, actividad) VALUES (?, ?)",
                [(e.destino, json.dumps(e.actividad, ensure_ascii=False)) for e in entregas],
            )

    def outbox(self, desde: int = 0, limite: int = -1) -> list[FilaOutbox]:
        """Entregas no confirmadas con `id > desde`, en orden (`limite=-1`: todas)."""
        filas = self._db.execute(
            "SELECT id, destino, actividad FROM outbox WHERE id > ? ORDER BY id LIMIT ?",
            (desde, limite),
        )
        return [FilaOutbox(i, destino, json.loads(texto)) for i, destino, texto in filas]

    def confirmar(self, ids: list[int]) -> None:
        """Borra entregas terminadas. Confirmar dos veces no tiene efecto."""
        with self._db:
            self._db.executemany("DELETE FROM outbox WHERE id = ?", [(i,) for i in ids])

    # --- Metadatos ---------------------------------------------------------------------

    def nueva_encarnacion(self) -> int:
        """Suma uno a la encarnación y la devuelve: 1 en el primer arranque (D21, D22)."""
        with self._db:
            fila = self._db.execute(
                "INSERT INTO metadatos (clave, valor) VALUES ('encarnacion', '1') "
                "ON CONFLICT (clave) DO UPDATE SET valor = CAST(valor AS INTEGER) + 1 "
                "RETURNING valor"
            ).fetchone()
        return int(fila[0])
