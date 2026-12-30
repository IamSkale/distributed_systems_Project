"""Detector de fallos: estima si los demás servidores están vivos, sospechosos o caídos."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from enum import StrEnum
from typing import Any


class EstadoPar(StrEnum):
    VIVO = "vivo"
    SOSPECHOSO = "sospechoso"
    CAIDO = "caido"


class Evento(StrEnum):
    CAYO = "cayo"
    REVIVIO = "revivio"
    REINICIO = "reinicio"


@dataclass(slots=True)
class Par:
    estado: EstadoPar = EstadoPar.VIVO
    encarnacion: int | None = None
    fallos: int = 0
    ultimo_contacto: float | None = None


class DetectorFallos:
    def __init__(self, fallos_sospecha: int = 1, fallos_caida: int = 3) -> None:
        if not 1 <= fallos_sospecha <= fallos_caida:
            raise ValueError("Se necesita 1 <= fallos_sospecha <= fallos_caida")
        self._fallos_sospecha = fallos_sospecha
        self._fallos_caida = fallos_caida
        self._pares: dict[str, Par] = {}

    def conocer(self, dominio: str) -> None:
        """Empieza a vigilar un servidor."""
        self._pares.setdefault(dominio, Par())

    def estado(self, dominio: str) -> EstadoPar:
        par = self._pares.get(dominio)
        return EstadoPar.VIVO if par is None else par.estado

    def caidos(self) -> set[str]:
        return {d for d, p in self._pares.items() if p.estado is EstadoPar.CAIDO}

    def exito(self, dominio: str, encarnacion: int, ahora: float) -> Evento | None:
        par = self._pares.setdefault(dominio, Par())
        evento = None
        if par.encarnacion is not None and encarnacion > par.encarnacion:
            evento = Evento.REINICIO
        elif par.estado is EstadoPar.CAIDO:
            evento = Evento.REVIVIO
        par.estado = EstadoPar.VIVO
        par.fallos = 0
        par.ultimo_contacto = ahora
        par.encarnacion = max(encarnacion, par.encarnacion or 0)
        return evento

    def fallo(self, dominio: str) -> Evento | None:
        par = self._pares.setdefault(dominio, Par())
        anterior = par.estado
        par.fallos += 1
        if par.fallos >= self._fallos_caida:
            par.estado = EstadoPar.CAIDO
        elif par.fallos >= self._fallos_sospecha:
            par.estado = EstadoPar.SOSPECHOSO
        if par.estado is EstadoPar.CAIDO and anterior is not EstadoPar.CAIDO:
            return Evento.CAYO
        return None

    def volcar(self) -> list[dict[str, Any]]:
        """Estado de todos los servidores vigilados."""
        return [
            {"dominio": d, **asdict(p), "estado": str(p.estado)}
            for d, p in sorted(self._pares.items())
        ]
