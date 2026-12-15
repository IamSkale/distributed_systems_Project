"""G.7: los siete flujos de la Entrega 1 (docs/arquitectura.md §4, docs/fallos.md) con cada
servidor en su propio nodo de Ray.

Las pruebas son las mismas funciones de `tests/federacion/`: al importarlas aquí, pytest
las vuelve a recolectar en este módulo y les da los *fixtures* de `tests/multinodo/
conftest.py` (`crear_servidores` con `multinodo=True`). Si un flujo cambia, cambia en un
solo lugar.
"""

from tests.federacion.test_cola_llena import test_cola_llena_va_a_dead_letter  # noqa: F401
from tests.federacion.test_dejar_de_seguir import test_dejar_de_seguir_remoto  # noqa: F401
from tests.federacion.test_deshacer_republicacion import (  # noqa: F401
    test_deshacer_republicacion_remota,
)
from tests.federacion.test_eliminar import (  # noqa: F401
    test_eliminar_desaparece_en_alpha_y_en_gamma,
)
from tests.federacion.test_publicar_remoto import (  # noqa: F401
    test_publicar_llega_a_seguidor_remoto,
)
from tests.federacion.test_republicar_dependencia import (  # noqa: F401
    test_republicar_resuelve_dependencia,
)
from tests.federacion.test_seguir_protegida import (  # noqa: F401
    test_rechazar_protegida_remota,
    test_seguir_protegida_remota,
)
from tests.federacion.test_servidor_offline_local import (  # noqa: F401
    test_offline_bloquea_federacion_pero_no_lo_local,
)
