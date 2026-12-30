"""Contraseñas y sesiones de los usuarios."""

from __future__ import annotations

import secrets
import time
from dataclasses import dataclass

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError

COOKIE = "bluejay_sesion"
DURACION = 7 * 24 * 3600.0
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
    """Sesiones abiertas, identificadas por token."""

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
