"""Registro de actividades recibidas para detectar las que faltan."""

from __future__ import annotations

from typing import Any


class RegistroEntrada:
    """Números de secuencia recibidos de cada servidor."""

    def __init__(self) -> None:
        self._consecutivo: dict[str, int] = {}
        self._adelantadas: dict[str, set[int]] = {}

    def consecutivo(self, origen: str) -> int:
        """Último número recibido sin huecos."""
        return self._consecutivo.get(origen, 0)

    def hay_hueco(self, origen: str) -> bool:
        return bool(self._adelantadas.get(origen))

    def origenes(self) -> list[str]:
        return sorted(self._consecutivo.keys() | self._adelantadas.keys())

    def recibir(self, origen: str, seq: int) -> bool:
        """Anota un número recibido e indica si falta alguno anterior."""
        consecutivo = self.consecutivo(origen)
        if seq > consecutivo:
            self._adelantadas.setdefault(origen, set()).add(seq)
            self._avanzar(origen, consecutivo)
        return self.hay_hueco(origen)

    def saltar(self, origen: str, hasta: int) -> int:
        """Da por perdido lo que falta hasta un número y devuelve cuántas eran."""
        consecutivo = self.consecutivo(origen)
        if hasta <= consecutivo:
            return 0
        adelantadas = self._adelantadas.get(origen, set())
        perdidas = (hasta - consecutivo) - sum(1 for s in adelantadas if s <= hasta)
        adelantadas -= {s for s in adelantadas if s <= hasta}
        self._avanzar(origen, hasta)
        return perdidas

    def _avanzar(self, origen: str, desde: int) -> None:
        adelantadas = self._adelantadas.get(origen, set())
        consecutivo = desde
        while consecutivo + 1 in adelantadas:
            consecutivo += 1
            adelantadas.discard(consecutivo)
        self._consecutivo[origen] = consecutivo
        if not adelantadas:
            self._adelantadas.pop(origen, None)

    # --- Persistencia ----------------------------------------

    def volcar(self) -> dict[str, Any]:
        return {
            "consecutivo": dict(sorted(self._consecutivo.items())),
            "adelantadas": {o: sorted(s) for o, s in sorted(self._adelantadas.items())},
        }

    @classmethod
    def cargar(cls, datos: dict[str, Any] | None) -> RegistroEntrada:
        registro = cls()
        if datos:
            registro._consecutivo = {o: int(n) for o, n in datos["consecutivo"].items()}
            registro._adelantadas = {o: set(s) for o, s in datos["adelantadas"].items() if s}
        return registro
