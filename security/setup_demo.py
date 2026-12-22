"""Generate disposable local test credentials, certificates and broker definitions.

Never run against a production IdP or reuse this directory in production.
"""

import base64
import hashlib
import json
import secrets
from datetime import UTC, datetime, timedelta
from pathlib import Path

import jwt
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

ROOT = Path(__file__).with_name("local")


def name(value):
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, value)])


def key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


def private(path, value):
    path.write_bytes(
        value.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    path.chmod(0o600)


def cert_builder(subject, issuer, public):
    now = datetime.now(UTC)
    return (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(public)
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=7))
    )


def rabbit_hash(password):
    salt = secrets.token_bytes(4)
    return base64.b64encode(
        salt + hashlib.sha256(salt + password.encode()).digest()
    ).decode()


def main():
    ROOT.mkdir(mode=0o700, exist_ok=False)
    ca_key = key()
    ca_name = name("IIP disposable development CA")
    ca = (
        cert_builder(ca_name, ca_name, ca_key.public_key())
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .sign(ca_key, hashes.SHA256())
    )
    (ROOT / "ca.pem").write_bytes(ca.public_bytes(serialization.Encoding.PEM))
    for service in ("db", "rabbitmq", "app"):
        folder = ROOT / service
        folder.mkdir(mode=0o700)
        service_key = key()
        leaf = (
            cert_builder(name(service), ca_name, service_key.public_key())
            .add_extension(
                x509.BasicConstraints(ca=False, path_length=None), critical=True
            )
            .add_extension(
                x509.SubjectAlternativeName(
                    [x509.DNSName(service), x509.DNSName("localhost")]
                ),
                critical=False,
            )
            .add_extension(
                x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False
            )
            .sign(ca_key, hashes.SHA256())
        )
        private(folder / "server.key", service_key)
        (folder / "server.pem").write_bytes(
            leaf.public_bytes(serialization.Encoding.PEM)
        )
    # Local-only fake issuer signing material for integration checks.
    sign = key()
    private(ROOT / "test-signing.key", sign)
    public = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(sign.public_key()))
    public.update(kid="local-test", alg="RS256", use="sig")
    (ROOT / "jwks.json").write_text(json.dumps({"keys": [public]}))
    password_keys = [
        "POSTGRES_PASSWORD",
        "DB_API_PASSWORD",
        "DB_WORKER_PASSWORD",
        "RABBIT_PUBLISHER_PASSWORD",
        "RABBIT_WORKER_PASSWORD",
        "RABBITMQ_PASSWORD",
        "MLFLOW_DB_PASSWORD",
        "MINIO_ROOT_PASSWORD",
        "GRAFANA_ADMIN_PASSWORD",
    ]
    env = {name: secrets.token_hex(24) for name in password_keys}
    env.update(
        POSTGRES_DB="iip_secure",
        POSTGRES_USER="iip_owner",
        MLFLOW_DB="mlflow",
        MLFLOW_DB_USER="mlflow",
        MINIO_ROOT_USER="iipstorage",
        MLFLOW_ARTIFACT_BUCKET="mlflow",
        RABBITMQ_USER="unused_default",
        API_AUTH_MODE="oidc",
        JWT_ISSUER="https://iip-demo.invalid",
        JWT_AUDIENCE="iip-api",
        JWT_JWKS_FILE="/trust/jwks.json",
        API_REQUESTS_PER_MINUTE="60",
        IIP_ENV="production",
        COMPOSE_PROJECT_NAME="iip-secure-qa",
        RABBIT_MAX_LENGTH="20",
        ENABLE_BACKPRESSURE="true",
    )
    env_path = ROOT / "secure.env"
    env_path.write_text("".join(f"{n}={v}\n" for n, v in env.items()))
    env_path.chmod(0o600)
    config = r"^issue\.inference\.tasks$"
    definitions = {
        "users": [
            {
                "name": user,
                "password_hash": rabbit_hash(env[var]),
                "hashing_algorithm": "rabbit_password_hashing_sha256",
                "tags": [],
            }
            for user, var in [
                ("iip_publisher", "RABBIT_PUBLISHER_PASSWORD"),
                ("iip_worker", "RABBIT_WORKER_PASSWORD"),
            ]
        ],
        "vhosts": [{"name": "iip"}],
        "permissions": [
            {
                "user": "iip_publisher",
                "vhost": "iip",
                "configure": "^$",
                "write": r"^amq\.default$",
                "read": "^$",
            },
            {
                "user": "iip_worker",
                "vhost": "iip",
                "configure": config,
                "write": r"^issue\.inference\.dead$",
                "read": config,
            },
        ],
        "exchanges": [
            {
                "name": "issue.inference.dead",
                "vhost": "iip",
                "type": "direct",
                "durable": True,
                "auto_delete": False,
                "internal": False,
                "arguments": {},
            }
        ],
        "queues": [
            {
                "name": "issue.inference.tasks",
                "vhost": "iip",
                "durable": True,
                "auto_delete": False,
                "arguments": {
                    "x-dead-letter-exchange": "issue.inference.dead",
                    "x-dead-letter-routing-key": "failed",
                    "x-max-length": 20,
                    "x-overflow": "reject-publish",
                },
            },
            {
                "name": "issue.inference.dlq",
                "vhost": "iip",
                "durable": True,
                "auto_delete": False,
                "arguments": {},
            },
        ],
        "bindings": [
            {
                "source": "issue.inference.dead",
                "vhost": "iip",
                "destination": "issue.inference.dlq",
                "destination_type": "queue",
                "routing_key": "failed",
                "arguments": {},
            }
        ],
    }
    (ROOT / "rabbitmq-definitions.json").write_text(json.dumps(definitions, indent=2))
    print("Disposable TLS certificates and credentials generated; no secrets printed.")


if __name__ == "__main__":
    main()
