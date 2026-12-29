"""Identidad local: contraseñas y sesiones de la web de un servidor (Etapa J, D29).

- **Contraseñas:** solo se guarda su *hash* argon2 (`Usuario.clave_hash`), que calcula y
  verifica la web. El núcleo lo guarda sin saber qué es (D2) y no lo envía a otros
  servidores (`servir_actor` no lo incluye).
- **Sesiones:** un *token* aleatorio en una *cookie* `HttpOnly` (el JavaScript de la página
  no la puede leer) y `SameSite=Lax` (otro sitio no puede hacer que el navegador la mande en
  un `POST`). Viven en la memoria de la web: si se reinicia, hay que volver a entrar. Cada
  servidor tiene la suya: entrar en alpha no da acceso a beta, que es otra organización.

Sin `Secure`: la demo corre sobre HTTP en una red local. Con HTTPS habría que activarlo.
"""

from __future__ import annotations

import secrets
import time
from dataclasses import dataclass

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError

COOKIE = "bluejay_sesion"
DURACION = 7 * 24 * 3600.0  # segundos
CLAVE_MINIMA = 6

_hasher = PasswordHasher()


def hashear_clave(clave: str) -> str:
    if len(clave) < CLAVE_MINIMA:
        raise ValueError(f"La contraseña tiene que tener al menos {CLAVE_MINIMA} caracteres")
    return _hasher.hash(clave)


def clave_correcta(clave_hash: str | None, clave: str) -> bool:
    if clave_hash is None:
        return False
    try:
        return _hasher.verify(clave_hash, clave)
    except (VerificationError, InvalidHashError):
        return False


@dataclass(frozen=True, slots=True)
class Sesion:
    dominio: str
    username: str
    expira: float


class Sesiones:
    """Sesiones abiertas en esta web, por *token*."""

    def __init__(self, duracion: float = DURACION) -> None:
        self._duracion = duracion
        self._abiertas: dict[str, Sesion] = {}

    def abrir(self, dominio: str, username: str) -> str:
        token = secrets.token_urlsafe(32)
        self._abiertas[token] = Sesion(dominio, username, time.time() + self._duracion)
        return token

    def buscar(self, token: str | None) -> Sesion | None:
        if not token:
            return None
        sesion = self._abiertas.get(token)
        if sesion is None:
            return None
        if sesion.expira < time.time():
            del self._abiertas[token]
            return None
        return sesion

    def cerrar(self, token: str | None) -> None:
        if token:
            self._abiertas.pop(token, None)
