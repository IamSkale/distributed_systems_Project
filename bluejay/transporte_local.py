"""Conecta varios servidores dentro del mismo proceso, sin Ray."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass

from bluejay.dominio.actividades import ActividadInvalida
from bluejay.dominio.modelos import Entrega, dominio_de
from bluejay.dominio.servidor import Resultado, ServidorBlueJay


@dataclass(frozen=True, slots=True)
class DeadLetter:
    remitente: str
    entrega: Entrega
    motivo: str


class RedLocal:
    def __init__(self, *dominios: str) -> None:
        self.servidores = {d: ServidorBlueJay(d) for d in dominios}
        self.cola: deque[tuple[str, Entrega]] = deque()
        self.desconectados: set[str] = set()
        self.entregadas: list[tuple[str, Entrega]] = []
        self.dead_letters: list[DeadLetter] = []

    def __getitem__(self, dominio: str) -> ServidorBlueJay:
        return self.servidores[dominio]

    def hacer[T](self, dominio: str, resultado: Resultado[T]) -> T:
        """Propaga las entregas de una operación y devuelve su valor."""
        self.encolar(dominio, resultado.entregas)
        self.propagar()
        return resultado.valor

    def encolar(self, remitente: str, entregas: list[Entrega]) -> None:
        self.cola.extend((remitente, e) for e in entregas)

    def desconectar(self, dominio: str) -> None:
        self.desconectados.add(dominio)

    def reconectar(self, dominio: str) -> None:
        self.desconectados.discard(dominio)
        self.propagar()

    def pendientes(self, dominio: str | None = None) -> list[tuple[str, Entrega]]:
        """Entregas retenidas, opcionalmente de un solo servidor."""
        return [(r, e) for r, e in self.cola if dominio is None or r == dominio]

    def propagar(self) -> None:
        """Entrega todo lo posible."""
        avanzo = True
        while avanzo:
            avanzo = False
            retenidas: deque[tuple[str, Entrega]] = deque()
            while self.cola:
                remitente, entrega = self.cola.popleft()
                if entrega.destino in self.desconectados or remitente in self.desconectados:
                    retenidas.append((remitente, entrega))
                    continue
                avanzo = True
                if entrega.destino not in self.servidores:
                    self.dead_letters.append(DeadLetter(remitente, entrega, "servidor desconocido"))
                    continue
                try:
                    respuesta = self[entrega.destino].procesar(entrega.actividad, remitente)
                except ActividadInvalida as error:
                    self.dead_letters.append(DeadLetter(remitente, entrega, str(error)))
                    continue
                self.entregadas.append((remitente, entrega))
                self.encolar(entrega.destino, respuesta)
            self.cola = retenidas
            avanzo |= self._resolver_dependencias()

    def _resolver_dependencias(self) -> bool:
        avanzo = False
        for dominio, servidor in self.servidores.items():
            if dominio in self.desconectados:
                continue
            for uri in servidor.dependencias_pendientes():
                origen = dominio_de(uri)
                if origen in self.desconectados:
                    continue
                objeto = self[origen].servir_objeto(uri, dominio) if origen in self else None
                if objeto is None:
                    servidor.descartar_dependencia(uri)
                else:
                    servidor.recibir_objeto(objeto, origen)
                avanzo = True
        return avanzo

    def __contains__(self, dominio: object) -> bool:
        return dominio in self.servidores

    def tipos_entregados(self, destino: str) -> list[str]:
        return [e.actividad["type"] for _, e in self.entregadas if e.destino == destino]
