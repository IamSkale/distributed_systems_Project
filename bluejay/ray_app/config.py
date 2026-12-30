"""Configuración de la capa de Ray."""

from __future__ import annotations

from dataclasses import dataclass

from bluejay.dominio.servidor import LIMITE_CARACTERES


@dataclass(frozen=True, slots=True)
class ConfigRay:
    """Límites y tiempos de los actores."""

    limite_caracteres: int = LIMITE_CARACTERES
    intervalo_base: float = 1.0
    factor_backoff: float = 2.0
    maximo_intentos: int = 6
    tamano_cola: int = 1000
    timeout: float = 2.0
    # Directorio de la base de datos; `None` para trabajar solo en memoria.
    directorio_datos: str | None = None
    periodo_outbox: float = 1.0

    # Detector de fallos
    periodo_detector: float | None = 1.0
    fallos_sospecha: int = 1
    fallos_caida: int = 3

    # Reconciliación
    reconciliar: bool = True
    periodo_reconciliacion: float | None = 10.0
    retencion_salida: int = 1000

    # Límites de crecimiento
    ventana_retencion: float = 7 * 24 * 3600.0
    periodo_poda: float = 300.0
    maximo_dead_letters: int = 1000

    # Firmas entre servidores
    exigir_firmas: bool = True

    def backoff(self, intentos: int) -> float:
        """Segundos de espera antes de reintentar."""
        return self.intervalo_base * (self.factor_backoff ** (intentos - 1))


def config_pruebas() -> ConfigRay:
    """Configuración con tiempos cortos para las pruebas."""
    return ConfigRay(
        intervalo_base=0.02,
        factor_backoff=2.0,
        maximo_intentos=3,
        tamano_cola=5,
        timeout=0.5,
        periodo_detector=None,
        periodo_reconciliacion=None,
    )
