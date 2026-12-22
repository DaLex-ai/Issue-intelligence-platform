"""Verify OAuth 2 access tokens issued by a configured external OIDC provider."""

import hashlib
import json
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

import jwt
from jwt.exceptions import PyJWTError


class AuthenticationError(ValueError):
    pass


@dataclass(frozen=True)
class Identity:
    owner: str
    roles: frozenset[str]


@lru_cache(maxsize=8)
def _load_keys(path: str, mtime_ns: int):
    del mtime_ns
    with Path(path).open("rb") as source:
        payload = source.read(1_000_001)
    if len(payload) > 1_000_000:
        raise ValueError("JWKS exceeds size limit")
    data = json.loads(payload)
    keys = {}
    for value in data["keys"]:
        kid = value.get("kid")
        if (
            value.get("kty") != "RSA"
            or value.get("alg", "RS256") != "RS256"
            or value.get("use", "sig") != "sig"
            or not isinstance(kid, str)
            or not kid
            or "d" in value
            or kid in keys
        ):
            raise ValueError("JWKS must contain unique public RS256 signing keys")
        key = jwt.PyJWK.from_dict(value, algorithm="RS256").key
        if key.key_size < 2048:
            raise ValueError("RSA keys must be at least 2048 bits")
        keys[kid] = key
    if not keys:
        raise ValueError("JWKS contains no signing keys")
    return keys


def load_keys(path: str):
    return _load_keys(path, Path(path).stat().st_mtime_ns)


def authenticate(
    header: bytes, *, issuer: str, audience: str, jwks_file: str
) -> Identity:
    try:
        if len(header) > 8192 or not header.startswith(b"Bearer "):
            raise AuthenticationError("Invalid bearer token")
        token = header[7:].decode("ascii")
        untrusted = jwt.get_unverified_header(token)
        if untrusted.get("alg") != "RS256" or untrusted.get("typ") not in {
            "at+jwt",
            "application/at+jwt",
        }:
            raise AuthenticationError("Expected RS256 OAuth access token")
        key = load_keys(jwks_file).get(untrusted.get("kid"))
        if key is None:
            raise AuthenticationError("Unknown signing key")
        claims = jwt.decode(
            token,
            key=key,
            algorithms=["RS256"],
            issuer=issuer,
            audience=audience,
            options={"require": ["iss", "aud", "exp", "iat", "sub"]},
        )
        subject = claims["sub"]
        if not isinstance(subject, str) or not subject or len(subject) > 512:
            raise AuthenticationError("Invalid subject")
        if claims["exp"] - claims["iat"] > 3600:
            raise AuthenticationError("Access token lifetime exceeds one hour")
        roles = claims.get("roles", [])
        if not isinstance(roles, list) or not all(
            isinstance(role, str) for role in roles
        ):
            raise AuthenticationError("Invalid roles")
        owner = hashlib.sha256(
            json.dumps([issuer, subject], separators=(",", ":")).encode()
        ).hexdigest()
        return Identity(
            owner=owner, roles=frozenset(roles) & {"viewer", "operator", "admin"}
        )
    except (PyJWTError, OSError, UnicodeError, KeyError, TypeError, ValueError) as exc:
        raise AuthenticationError("Invalid bearer token") from exc


def permitted(identity: Identity, path: str, method: str) -> bool:
    if path in {"/docs", "/redoc", "/openapi.json"}:
        return "admin" in identity.roles
    if method == "POST":
        return bool(identity.roles & {"operator", "admin"})
    if method == "GET":
        return bool(identity.roles & {"viewer", "operator", "admin"})
    return False
