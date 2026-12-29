"""`Almacen`: la base SQLite de un servidor, en el disco de su nodo (Etapa H, D20).

Un archivo por dominio y un solo escritor, el `ServidorActor` de ese dominio
(*shared-nothing*, Conf. 3). Tablas:

- `estado`: el núcleo serializado (`bluejay.dominio.serializacion`), una sola fila.
- `outbox`: entregas no confirmadas. El `id` crece siempre y **nunca se reutiliza**
  (`AUTOINCREMENT`): es el orden FIFO y la marca con la que el entregador descarta repetidos.
  Cada fila lleva su número de secuencia hacia ese destino (D23) y su firma (D24).
- `enviadas`: lo que se envió a cada destino, con su número, aunque ya esté confirmado. Es
  lo que se le vuelve a enviar a un destino que pide reconciliar (D23). Se poda por
  cantidad y por antigüedad (D30).
- `secuencias`: el último número usado hacia cada destino. Aparte de `enviadas` para que
  podarla no haga volver a empezar la numeración.
- `metadatos`: encarnación (D21, D22), clave privada (D24) y registro de entrada (D23).

`guardar` escribe el estado, las entregas que generó y los metadatos que cambiaron en **la
misma transacción**: tras un *crash* están todas las cosas o ninguna. Con
`synchronous=FULL`, cuando `guardar` vuelve, la transacción sobrevive también a un corte de
energía (en modo WAL, `NORMAL` no lo garantiza).

`Almacen.en_memoria` usa una base SQLite en memoria: el mismo código, sin persistencia (modo
de un solo nodo de la Entrega 1, mediciones y pruebas rápidas).
"""

from __future__ import annotations

import json
import sqlite3
import time
from collections.abc import Callable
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
CREATE TABLE IF NOT EXISTS enviadas (
    destino TEXT NOT NULL,
    seq INTEGER NOT NULL,
    actividad TEXT NOT NULL,
    firma TEXT,
    creada REAL NOT NULL,
    PRIMARY KEY (destino, seq)
);
CREATE TABLE IF NOT EXISTS secuencias (
    destino TEXT PRIMARY KEY,
    ultimo INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS metadatos (
    clave TEXT PRIMARY KEY,
    valor TEXT NOT NULL
);
"""

# Columnas que se agregaron después de la Etapa H: una base vieja se actualiza al abrirla.
_COLUMNAS_NUEVAS = {"outbox": {"seq": "INTEGER", "firma": "TEXT"}}


@dataclass(frozen=True, slots=True)
class Saliente:
    """Una entrega lista para guardar: numerada y firmada (D23, D24)."""

    destino: str
    actividad: dict[str, Any]
    seq: int | None = None
    firma: str | None = None


@dataclass(frozen=True, slots=True)
class FilaOutbox:
    id: int
    destino: str
    actividad: dict[str, Any]
    seq: int | None = None
    firma: str | None = None


class Almacen:
    def __init__(self, directorio: str | Path, dominio: str) -> None:
        # `~` se expande en el nodo donde corre el actor, no en el que lo creó: sirve para
        # dispositivos donde el proyecto está en rutas distintas (`bluejay.medir --cluster`).
        directorio = Path(directorio).expanduser()
        if not directorio.is_absolute():
            # Con `uv run`, Ray ejecuta los actores desde una copia temporal del proyecto:
            # una ruta relativa dejaría la base en /tmp sin avisar.
            raise ValueError(f"El directorio de datos debe ser absoluto: {str(directorio)!r}")
        directorio.mkdir(parents=True, exist_ok=True)
        self.ruta: Path | None = directorio / f"{validar_dominio(dominio)}.db"
        self._abrir(str(self.ruta))

    @classmethod
    def en_memoria(cls, dominio: str) -> Almacen:
        almacen = cls.__new__(cls)
        validar_dominio(dominio)
        almacen.ruta = None
        almacen._abrir(":memory:")
        return almacen

    @property
    def persistente(self) -> bool:
        return self.ruta is not None

    def _abrir(self, ruta: str) -> None:
        # Sin concurrencia real: todo pasa por el bucle de eventos del actor. El control de
        # hilo se desactiva porque Ray no promete construir el actor en ese mismo hilo.
        self._db = sqlite3.connect(ruta, check_same_thread=False)
        if ruta != ":memory:":
            self._db.execute("PRAGMA journal_mode=WAL")
            self._db.execute("PRAGMA synchronous=FULL")
        self._db.executescript(_ESQUEMA)
        for tabla, columnas in _COLUMNAS_NUEVAS.items():
            existentes = {fila[1] for fila in self._db.execute(f"PRAGMA table_info({tabla})")}
            for columna, tipo in columnas.items():
                if columna not in existentes:
                    self._db.execute(f"ALTER TABLE {tabla} ADD COLUMN {columna} {tipo}")
        self._db.commit()

    def cerrar(self) -> None:
        self._db.close()

    # --- Estado y outbox ---------------------------------------------------------------

    def leer_estado(self) -> str | None:
        fila = self._db.execute("SELECT datos FROM estado").fetchone()
        return None if fila is None else fila[0]

    def guardar(
        self,
        estado: str | None,
        salientes: list[Saliente] | list[Entrega],
        metadatos: dict[str, str] | None = None,
    ) -> None:
        """Una transacción: se confirma entera o se deshace entera. `estado=None` no toca
        el estado guardado (modo en memoria: no hace falta serializarlo). Acepta también
        `Entrega` del núcleo, sin firma."""
        ahora = time.time()
        salientes = [
            s if isinstance(s, Saliente) else Saliente(s.destino, s.actividad, s.seq)
            for s in salientes
        ]
        with self._db:
            if estado is not None:
                self._db.execute(
                    "INSERT OR REPLACE INTO estado (unica, datos) VALUES (1, ?)", (estado,)
                )
            for s in salientes:
                texto = json.dumps(s.actividad, ensure_ascii=False)
                self._db.execute(
                    "INSERT INTO outbox (destino, actividad, seq, firma) VALUES (?, ?, ?, ?)",
                    (s.destino, texto, s.seq, s.firma),
                )
                if s.seq is not None:
                    self._db.execute(
                        "INSERT OR REPLACE INTO enviadas (destino, seq, actividad, firma, creada)"
                        " VALUES (?, ?, ?, ?, ?)",
                        (s.destino, s.seq, texto, s.firma, ahora),
                    )
                    self._db.execute(
                        "INSERT INTO secuencias (destino, ultimo) VALUES (?, ?) "
                        "ON CONFLICT (destino) DO UPDATE SET ultimo = MAX(ultimo, excluded.ultimo)",
                        (s.destino, s.seq),
                    )
            for clave, valor in (metadatos or {}).items():
                self._db.execute(
                    "INSERT OR REPLACE INTO metadatos (clave, valor) VALUES (?, ?)", (clave, valor)
                )

    def outbox(self, desde: int = 0, limite: int = -1) -> list[FilaOutbox]:
        """Entregas no confirmadas con `id > desde`, en orden (`limite=-1`: todas)."""
        filas = self._db.execute(
            "SELECT id, destino, actividad, seq, firma FROM outbox"
            " WHERE id > ? ORDER BY id LIMIT ?",
            (desde, limite),
        )
        return [
            FilaOutbox(i, destino, json.loads(texto), seq, firma)
            for i, destino, texto, seq, firma in filas
        ]

    def confirmar(self, ids: list[int]) -> None:
        """Borra entregas terminadas. Confirmar dos veces no tiene efecto."""
        with self._db:
            self._db.executemany("DELETE FROM outbox WHERE id = ?", [(i,) for i in ids])

    # --- Reconciliación (D23) y retención (D30) -----------------------------------------

    def secuencias(self) -> dict[str, int]:
        """Último número usado hacia cada destino."""
        return dict(self._db.execute("SELECT destino, ultimo FROM secuencias"))

    def enviadas_desde(self, destino: str, desde: int) -> tuple[list[Saliente], int | None]:
        """Lo retenido para `destino` con número mayor que `desde`, en orden, y el número
        más viejo que todavía se retiene (`None` si no queda nada)."""
        filas = self._db.execute(
            "SELECT seq, actividad, firma FROM enviadas WHERE destino = ? AND seq > ? ORDER BY seq",
            (destino, desde),
        ).fetchall()
        primero = self._db.execute(
            "SELECT MIN(seq) FROM enviadas WHERE destino = ?", (destino,)
        ).fetchone()[0]
        return [Saliente(destino, json.loads(t), seq, firma) for seq, t, firma in filas], primero

    def reencolar(self, salientes: list[Saliente]) -> None:
        """Vuelve a poner en el *outbox* entregas ya numeradas y firmadas (reconciliación):
        conservan su número y su firma, así que `enviadas` y `secuencias` no cambian."""
        with self._db:
            self._db.executemany(
                "INSERT INTO outbox (destino, actividad, seq, firma) VALUES (?, ?, ?, ?)",
                [
                    (s.destino, json.dumps(s.actividad, ensure_ascii=False), s.seq, s.firma)
                    for s in salientes
                ],
            )

    def refirmar(
        self,
        firmar: Callable[[str, dict[str, Any], int], str],
        metadatos: dict[str, str],
    ) -> None:
        """Vuelve a firmar todo lo numerado del *outbox* y de `enviadas`, y guarda los
        metadatos (la clave nueva), en una transacción (rotación de claves, D24)."""
        with self._db:
            for tabla, clave in (("outbox", "id"), ("enviadas", "rowid")):
                filas = self._db.execute(
                    f"SELECT {clave}, destino, actividad, seq FROM {tabla} WHERE seq IS NOT NULL"
                ).fetchall()
                self._db.executemany(
                    f"UPDATE {tabla} SET firma = ? WHERE {clave} = ?",
                    [(firmar(d, json.loads(t), seq), i) for i, d, t, seq in filas],
                )
            for clave_meta, valor in metadatos.items():
                self._db.execute(
                    "INSERT OR REPLACE INTO metadatos (clave, valor) VALUES (?, ?)",
                    (clave_meta, valor),
                )

    def podar_enviadas(self, antes_de: float, maximo_por_destino: int) -> int:
        """Borra de `enviadas` lo creado antes de `antes_de` y lo que exceda el máximo por
        destino (se quedan los más nuevos). Devuelve cuántas filas borró."""
        with self._db:
            viejas = self._db.execute("DELETE FROM enviadas WHERE creada < ?", (antes_de,))
            sobrantes = self._db.execute(
                "DELETE FROM enviadas WHERE (destino, seq) IN ("
                "  SELECT destino, seq FROM ("
                "    SELECT destino, seq, ROW_NUMBER() OVER ("
                "      PARTITION BY destino ORDER BY seq DESC) AS n FROM enviadas"
                "  ) WHERE n > ?)",
                (maximo_por_destino,),
            )
        return viejas.rowcount + sobrantes.rowcount

    # --- Metadatos ---------------------------------------------------------------------

    def metadato(self, clave: str) -> str | None:
        fila = self._db.execute("SELECT valor FROM metadatos WHERE clave = ?", (clave,)).fetchone()
        return None if fila is None else fila[0]

    def nueva_encarnacion(self) -> int:
        """Suma uno a la encarnación y la devuelve: 1 en el primer arranque (D21, D22)."""
        with self._db:
            fila = self._db.execute(
                "INSERT INTO metadatos (clave, valor) VALUES ('encarnacion', '1') "
                "ON CONFLICT (clave) DO UPDATE SET valor = CAST(valor AS INTEGER) + 1 "
                "RETURNING valor"
            ).fetchone()
        return int(fila[0])
