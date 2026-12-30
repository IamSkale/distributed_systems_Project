"""Firmas digitales de las actividades entre servidores."""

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
    """Genera una clave privada en hexadecimal."""
    privada = Ed25519PrivateKey.generate()
    return privada.private_bytes(Encoding.Raw, PrivateFormat.Raw, NoEncryption()).hex()


def canonico(actividad: dict[str, Any], remitente: str, destino: str, seq: int | None) -> bytes:
    """Bytes que se firman: la actividad con su remitente, destino y número."""
    sobre = {"actividad": actividad, "remitente": remitente, "destino": destino, "seq": seq}
    return json.dumps(sobre, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


class Firmante:
    """Firma mensajes con la clave privada de un servidor."""

    def __init__(self, privada_hex: str) -> None:
        self._privada = Ed25519PrivateKey.from_private_bytes(bytes.fromhex(privada_hex))
        self.privada_hex = privada_hex
        self.publica_hex = (
            self._privada.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw).hex()
        )

    def firmar(self, mensaje: bytes) -> str:
        return self._privada.sign(mensaje).hex()


def verificar(publica_hex: str, mensaje: bytes, firma_hex: str | None) -> bool:
    """Comprueba si la firma es válida."""
    if not firma_hex:
        return False
    try:
        publica = Ed25519PublicKey.from_public_bytes(bytes.fromhex(publica_hex))
        publica.verify(bytes.fromhex(firma_hex), mensaje)
    except (InvalidSignature, ValueError):
        return False
    return True
