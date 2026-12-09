import pytest
from pydantic import ValidationError

from box_elephant.crypto import SecretDecryptError, decrypt_secret, encrypt_secret, redact
from box_elephant.settings import get_settings


@pytest.fixture(autouse=True)
def _settings(unit_env: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    return unit_env


def test_roundtrip() -> None:
    token = encrypt_secret("sk-abc")
    assert token.startswith("v1:")
    assert "sk-abc" not in token
    assert decrypt_secret(token) == "sk-abc"


def test_same_plaintext_encrypts_differently() -> None:
    assert encrypt_secret("sk-abc") != encrypt_secret("sk-abc")


def test_wrong_key_raises(_settings: pytest.MonkeyPatch) -> None:
    token = encrypt_secret("sk-abc")
    _settings.setenv("BE_SECRET_KEY", "another-secret-key-0123456789abcdef")
    get_settings.cache_clear()
    with pytest.raises(SecretDecryptError) as exc:
        decrypt_secret(token)
    assert str(exc.value) == "secret cannot be decrypted"


@pytest.mark.parametrize("token", ["v1:garbage", "v1:é", "abc", ""])
def test_garbage_and_missing_prefix_raise(token: str) -> None:
    with pytest.raises(SecretDecryptError) as exc:
        decrypt_secret(token)
    assert str(exc.value) == "secret cannot be decrypted"


def test_redact() -> None:
    assert redact("key sk-abc failed", "sk-abc", "") == "key *** failed"


def test_settings_errors_are_not_reported_as_decrypt_errors(
    _settings: pytest.MonkeyPatch,
) -> None:
    _settings.setenv("BE_SECRET_KEY", "too-short")
    get_settings.cache_clear()
    with pytest.raises(ValidationError):
        decrypt_secret("v1:garbage")


def test_redact_replaces_longer_secret_first() -> None:
    assert redact("xabcdefx", "abc", "abcdef") == "x***x"
