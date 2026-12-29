"""Parámetros de la capa de Ray: lo que no está en el núcleo porque es del transporte.

Se inyecta explícitamente en cada actor (sin estado global) para que las pruebas puedan
usar una configuración con tiempos cortos sin afectar al resto del proceso.
"""

from __future__ import annotations

from dataclasses import dataclass

from bluejay.dominio.servidor import LIMITE_CARACTERES


@dataclass(frozen=True, slots=True)
class ConfigRay:
    """Límites y tiempos del `EntregadorActor` y del `ServidorActor` (D6, D12, D20)."""

    limite_caracteres: int = LIMITE_CARACTERES
    intervalo_base: float = 1.0  # segundos antes del primer reintento
    factor_backoff: float = 2.0
    maximo_intentos: int = 6  # D6: 6 intentos, con esperas de 1, 2, 4, 8 y 16 s entre ellos
    tamano_cola: int = 1000
    timeout: float = 2.0  # toda espera remota usa este timeout (asyncio.wait_for, D17)
    # Ruta absoluta donde cada servidor guarda `<dominio>.db` (D20). `None`: solo memoria,
    # como en la Entrega 1 (demo y mediciones de un solo nodo, pruebas rápidas).
    directorio_datos: str | None = None
    periodo_outbox: float = 1.0  # cada cuánto comprueba el servidor que su entregador está al día

    # Detector de fallos (D22). `None` lo apaga.
    periodo_detector: float | None = 1.0  # segundos entre rondas de *ping*
    fallos_sospecha: int = 1  # fallos seguidos para pasar a "sospechoso"
    fallos_caida: int = 3  # ... y a "caído": el entregador deja de gastar intentos

    # Reconciliación (D23). `reconciliar=False` la apaga del todo (para medir la Entrega 1
    # tal cual). `periodo_reconciliacion=None` apaga solo la ronda periódica: los huecos,
    # las reconexiones y los reinicios de un par la disparan igual.
    reconciliar: bool = True
    periodo_reconciliacion: float | None = 10.0
    retencion_salida: int = 1000  # actividades enviadas que se guardan por destino

    # Límites de crecimiento (D30). La ventana tiene que ser mayor que la de los reintentos
    # (~31 s, D6) y que lo que se retiene para reconciliar: se usa la misma para las dos.
    ventana_retencion: float = 7 * 24 * 3600.0  # segundos
    periodo_poda: float = 300.0
    maximo_dead_letters: int = 1000

    # Firmas entre servidores (D24). Solo las pruebas que inyectan actividades a mano en
    # un `inbox` la apagan.
    exigir_firmas: bool = True

    def backoff(self, intentos: int) -> float:
        """Segundos de espera antes del intento número `intentos` (1-based)."""
        return self.intervalo_base * (self.factor_backoff ** (intentos - 1))


def config_pruebas() -> ConfigRay:
    """Configuración para pruebas: reintentos y timeouts cortos para no esperar de verdad.

    Sin detector de fallos ni reconciliación periódica: las pruebas de la Entrega 1 miden
    los reintentos y las *dead letters* tal cual (D6). Las de la Etapa I los activan."""
    return ConfigRay(
        intervalo_base=0.02,
        factor_backoff=2.0,
        maximo_intentos=3,
        tamano_cola=5,
        timeout=0.5,
        periodo_detector=None,
        periodo_reconciliacion=None,
    )
