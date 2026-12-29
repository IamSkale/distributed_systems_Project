"""Firmas Ed25519 entre servidores (Etapa J, D24).

Cada servidor tiene un par de claves. Cada actividad que entrega va firmada sobre su
**forma canónica**, que incluye también quién la manda, a quién y con qué número de
secuencia (D23). Así una firma válida no se puede reutilizar para otro destino ni con otro
número: no alcanza con copiar una actividad ajena para inyectarla.

¿Por qué hace falta, si Ray ya resuelve los actores por nombre? Porque en un `inbox` el
remitente es un **parámetro que declara quien llama**: cualquier proceso del clúster
podría llamar a `inbox(actividad, "beta.local")` haciéndose pasar por beta. La red no es
segura (falacia 4, Conf. 1). En cambio, una respuesta a `obtener_objeto` viene del actor
que el propio receptor eligió por nombre, así que esas no se firman.

Python puro: no sabe de Ray ni de dónde se guardan las claves (D2). Las claves viajan como
texto hexadecimal (32 bytes cada una), para que entren en JSON y en SQLite.
"""

from __future__ import annotations

import json
from typing import Any

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    PublicFormat,
)


def generar_clave() -> str:
    """Clave privada nueva, en hexadecimal."""
    privada = Ed25519PrivateKey.generate()
    return privada.private_bytes(Encoding.Raw, PrivateFormat.Raw, NoEncryption()).hex()


def canonico(actividad: dict[str, Any], remitente: str, destino: str, seq: int | None) -> bytes:
    """Lo que se firma: la actividad y su sobre (remitente, destino, número de secuencia).

    JSON con claves ordenadas y sin espacios: las dos puntas obtienen los mismos bytes.
    """
    sobre = {"actividad": actividad, "remitente": remitente, "destino": destino, "seq": seq}
    return json.dumps(sobre, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


class Firmante:
    """La clave privada de un servidor, ya cargada."""

    def __init__(self, privada_hex: str) -> None:
        self._privada = Ed25519PrivateKey.from_private_bytes(bytes.fromhex(privada_hex))
        self.privada_hex = privada_hex
        self.publica_hex = (
            self._privada.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw).hex()
        )

    def firmar(self, mensaje: bytes) -> str:
        return self._privada.sign(mensaje).hex()


def verificar(publica_hex: str, mensaje: bytes, firma_hex: str | None) -> bool:
    """¿`firma_hex` es una firma válida de `mensaje` con esa clave pública?"""
    if not firma_hex:
        return False
    try:
        publica = Ed25519PublicKey.from_public_bytes(bytes.fromhex(publica_hex))
        publica.verify(bytes.fromhex(firma_hex), mensaje)
    except (InvalidSignature, ValueError):
        return False
    return True
