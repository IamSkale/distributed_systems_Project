"""Reconciliación: números de secuencia por par de servidores (Etapa I, D23).

Cada origen numera las actividades que envía **a cada destino**: 1, 2, 3... (lo hace el
transporte al guardar la entrega en el *outbox*). El receptor recuerda, por origen, el
último número **consecutivo** que recibió. Si llega un número más adelante, hay un hueco:
algo se perdió por el camino (una entrega que agotó sus reintentos y quedó en *dead
letter*, D6). El receptor se lo pide al origen, que se la vuelve a enviar desde su registro
de lo enviado (anti-entropía *push-pull*, Conf. 5).

Es el orden FIFO con números de secuencia por emisor de Conf. 6, usado para **detectar**
pérdidas, no para retener lo que llega: el núcleo ya tolera el desorden (D7, D12, D13,
D25), así que lo que llega fuera de orden se aplica en el momento.

Python puro (D2): no sabe de Ray. El transporte guarda el volcado junto con el estado.
"""

from __future__ import annotations

from typing import Any


class RegistroEntrada:
    """Del lado del receptor: hasta qué número llegó todo seguido, por origen."""

    def __init__(self) -> None:
        self._consecutivo: dict[str, int] = {}
        self._adelantadas: dict[str, set[int]] = {}  # recibidas después de un hueco

    def consecutivo(self, origen: str) -> int:
        """El último número tal que llegaron todos los anteriores (0: ninguno)."""
        return self._consecutivo.get(origen, 0)

    def hay_hueco(self, origen: str) -> bool:
        return bool(self._adelantadas.get(origen))

    def origenes(self) -> list[str]:
        return sorted(self._consecutivo.keys() | self._adelantadas.keys())

    def recibir(self, origen: str, seq: int) -> bool:
        """Anota la llegada de `seq` y responde si queda un hueco por detrás.

        Un número repetido (reintento, reconciliación) no cambia nada.
        """
        consecutivo = self.consecutivo(origen)
        if seq > consecutivo:
            self._adelantadas.setdefault(origen, set()).add(seq)
            self._avanzar(origen, consecutivo)
        return self.hay_hueco(origen)

    def saltar(self, origen: str, hasta: int) -> int:
        """El origen ya no tiene lo anterior a `hasta + 1` (salió de su ventana de
        retención, D30): se da por perdido. Devuelve cuántas actividades se perdieron."""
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

    # --- Persistencia (junto con el estado, D20) ----------------------------------------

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
