import base64
from functools import lru_cache

from cryptography.fernet import Fernet, InvalidToken
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from box_elephant.settings import get_settings

_PREFIX = "v1:"


class SecretDecryptError(Exception):
    def __init__(self) -> None:
        super().__init__("secret cannot be decrypted")


@lru_cache
def _fernet(secret_key: str) -> Fernet:
    key = HKDF(
        algorithm=hashes.SHA256(), length=32, salt=None, info=b"box-elephant/secrets/v1"
    ).derive(secret_key.encode())
    return Fernet(base64.urlsafe_b64encode(key))


def encrypt_secret(plaintext: str) -> str:
    return _PREFIX + _fernet(get_settings().secret_key).encrypt(plaintext.encode()).decode()


def decrypt_secret(token: str) -> str:
    fernet = _fernet(get_settings().secret_key)  # settings errors must surface as themselves
    if not token.startswith(_PREFIX):
        raise SecretDecryptError
    try:
        return fernet.decrypt(token[len(_PREFIX) :].encode("ascii")).decode()
    except (InvalidToken, UnicodeError):
        raise SecretDecryptError from None


def redact(text: str, *secrets: str) -> str:
    # Longest first: a secret that contains a shorter one must not leak its remainder.
    for secret in sorted(secrets, key=len, reverse=True):
        if secret:
            text = text.replace(secret, "***")
    return text
