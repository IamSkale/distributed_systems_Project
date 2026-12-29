"""Detector de fallos de los pares (Etapa I, D22).

Cada servidor hace *ping* periódico, con *timeout*, a los servidores que conoce. No hay
forma de distinguir un servidor caído de uno lento o de una red cortada (falacias 1 y 2,
Conf. 1): el detector solo **sospecha**. Por eso tiene tres estados, como SWIM (Conf. 5):

- **vivo**: respondió el último *ping*;
- **sospechoso**: falló `fallos_sospecha` veces seguidas; se le sigue intentando entregar;
- **caído**: falló `fallos_caida` veces seguidas; el entregador deja de gastar intentos.

Cada respuesta trae la **encarnación** del par: cuántas veces arrancó (se persiste y sube en
cada reinicio, D21). Una encarnación mayor es noticia más nueva que cualquier sospecha y
significa que el par se reinició: conviene reconciliar con él (D23).

Python puro (D2): el transporte hace los *pings* y le pasa los resultados.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from enum import StrEnum
from typing import Any


class EstadoPar(StrEnum):
    VIVO = "vivo"
    SOSPECHOSO = "sospechoso"
    CAIDO = "caido"


class Evento(StrEnum):
    CAYO = "cayo"  # pasó a caído
    REVIVIO = "revivio"  # estaba caído y volvió a responder
    REINICIO = "reinicio"  # respondió con una encarnación mayor


@dataclass(slots=True)
class Par:
    estado: EstadoPar = EstadoPar.VIVO
    encarnacion: int | None = None
    fallos: int = 0  # fallos seguidos
    ultimo_contacto: float | None = None  # hora de pared de la última respuesta


class DetectorFallos:
    def __init__(self, fallos_sospecha: int = 1, fallos_caida: int = 3) -> None:
        if not 1 <= fallos_sospecha <= fallos_caida:
            raise ValueError("Se necesita 1 <= fallos_sospecha <= fallos_caida")
        self._fallos_sospecha = fallos_sospecha
        self._fallos_caida = fallos_caida
        self._pares: dict[str, Par] = {}

    def conocer(self, dominio: str) -> None:
        """Empieza a vigilar a `dominio`. Hasta el primer *ping* se lo supone vivo."""
        self._pares.setdefault(dominio, Par())

    def pares(self) -> list[str]:
        return sorted(self._pares)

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
        # Una respuesta con una encarnación vieja (atrasada) no hace retroceder la nueva.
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

    def olvidar(self, dominio: str) -> None:
        self._pares.pop(dominio, None)

    def volcar(self) -> list[dict[str, Any]]:
        """Para la pantalla Configuración y las pruebas."""
        return [
            {"dominio": d, **asdict(p), "estado": str(p.estado)}
            for d, p in sorted(self._pares.items())
        ]
