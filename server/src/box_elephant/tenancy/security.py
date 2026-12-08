import hashlib
import secrets

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError

SESSION_PREFIX = "bes_"
API_KEY_PREFIX = "be_"
INVITE_PREFIX = "bei_"
PASSWORD_MIN = 8
PASSWORD_MAX = 256

_hasher = PasswordHasher()  # argon2id by default


def normalize_email(email: str) -> str:
    return email.strip().lower()


def hash_password(password: str) -> str:
    return _hasher.hash(password)


def verify_password(password: str, password_hash: str) -> bool:
    try:
        return _hasher.verify(password_hash, password)
    except (VerificationError, InvalidHashError):
        return False


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def new_token(prefix: str) -> tuple[str, str]:
    plain = prefix + secrets.token_urlsafe(32)
    return plain, hash_token(plain)
