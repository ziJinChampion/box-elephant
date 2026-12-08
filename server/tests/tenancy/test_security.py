from box_elephant.tenancy import security as s


def test_normalize_email_strips_and_lowercases() -> None:
    assert s.normalize_email("  Ada@Example.COM ") == "ada@example.com"


def test_password_roundtrip() -> None:
    h = s.hash_password("correct horse")
    assert h.startswith("$argon2id$")
    assert s.verify_password("correct horse", h) is True
    assert s.verify_password("wrong", h) is False


def test_verify_password_with_garbage_hash_is_false() -> None:
    assert s.verify_password("x", "not-a-hash") is False


def test_new_token_returns_plaintext_and_matching_hash() -> None:
    plain, hashed = s.new_token(s.API_KEY_PREFIX)
    assert plain.startswith("be_")
    assert len(plain) >= 40
    assert hashed == s.hash_token(plain)
    assert len(hashed) == 64


def test_tokens_are_unique() -> None:
    assert s.new_token("be_")[0] != s.new_token("be_")[0]


async def test_async_password_roundtrip() -> None:
    h = await s.hash_password_async("correct horse")
    assert await s.verify_password_async("correct horse", h) is True
    assert await s.verify_password_async("wrong", h) is False
