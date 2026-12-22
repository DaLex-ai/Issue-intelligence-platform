"""End-to-end HTTPS/RBAC/classifier smoke check against disposable QA stack."""

import json
import ssl
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import jwt
from cryptography.hazmat.primitives import serialization

ROOT = Path(__file__).with_name("local")


def main():
    key = serialization.load_pem_private_key(
        (ROOT / "test-signing.key").read_bytes(), password=None
    )
    context = ssl.create_default_context(cafile=str(ROOT / "ca.pem"))

    def token(subject, roles):
        now = datetime.now(UTC)
        return jwt.encode(
            {
                "iss": "https://iip-demo.invalid",
                "aud": "iip-api",
                "sub": subject,
                "roles": roles,
                "iat": now,
                "exp": now + timedelta(minutes=5),
            },
            key,
            algorithm="RS256",
            headers={"kid": "local-test", "typ": "at+jwt"},
        )

    alice, bob = token("alice", ["operator"]), token("bob", ["operator"])

    def request(path, auth=None, payload=None):
        headers = {"Content-Type": "application/json"}
        if auth:
            headers["Authorization"] = f"Bearer {auth}"
        try:
            with urlopen(
                Request(
                    f"https://localhost:18443{path}",
                    data=json.dumps(payload).encode() if payload is not None else None,
                    headers=headers,
                ),
                timeout=10,
                context=context,
            ) as response:
                return response.status, json.load(response)
        except HTTPError as exc:
            return exc.code, {}

    assert request("/healthz")[0] == 200
    assert request("/api/v1/version")[0] == 401
    code, response = request(
        "/api/v1/tasks",
        alice,
        {"summary": "server crash timeout", "description": "isolated synthetic QA"},
    )
    assert code == 202, code
    path = response["status_url"]
    assert request(path, bob)[0] == 404
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        code, result = request(path, alice)
        assert code == 200
        if result.get("status") == "SUCCEEDED":
            assert result.get("prediction")
            print(
                json.dumps(
                    {
                        "https": True,
                        "unauthenticated_denied": True,
                        "cross_owner_denied": True,
                        "task_status": result["status"],
                        "prediction": result["prediction"],
                        "model_version": result["model_version"],
                    },
                    indent=2,
                )
            )
            return
        if result.get("status") in {"FAILED", "REJECTED"}:
            raise RuntimeError("QA inference failed")
        time.sleep(1)
    raise TimeoutError("QA worker did not finish")


if __name__ == "__main__":
    main()
