"""Blue Jay: red federada de micropublicaciones."""

import os

# Evita que cada worker de Ray cree su propio entorno. Debe fijarse antes de importar Ray.
os.environ.setdefault("RAY_ENABLE_UV_RUN_RUNTIME_ENV", "0")
