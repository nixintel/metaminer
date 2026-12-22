"""Passwords and session tokens."""
import pytest

from app.services import auth_service as auth

pytestmark = pytest.mark.unit


def test_passwords_are_hashed_with_argon2id():
    h = auth.hash_password("correct horse battery")
    assert h.startswith("$argon2id$")
    assert auth.verify_password(h, "correct horse battery")
    assert not auth.verify_password(h, "wrong password!!")


def test_missing_hash_never_verifies():
    assert not auth.verify_password(None, "anything at all")


@pytest.mark.parametrize("pw", ["", "short", "x" * 11])
def test_short_passwords_are_rejected(pw):
    with pytest.raises(auth.PasswordPolicyError):
        auth.hash_password(pw)


def test_emails_are_normalised():
    assert auth.normalise_email("  Alice@Example.COM ") == "alice@example.com"


def test_token_hash_is_stable_and_not_the_token():
    token = "abc"
    assert auth.hash_token(token) == auth.hash_token(token)
    assert auth.hash_token(token) != token
    assert len(auth.hash_token(token)) == 64
