# Security and AI engineering — stage 2

Branch: `feature/new-features`. This is a hardened local QA deployment, not a production security certification.

## Identity and authorization

Set `API_AUTH_MODE=oidc`, `JWT_ISSUER`, `JWT_AUDIENCE`, and `JWT_JWKS_FILE` (trusted public JWKS file, mounted read-only) to integrate an external OIDC provider issuing RFC 9068 access tokens. The API accepts signed RS256 access tokens with a recognized key, correct issuer/audience, expiry/issued-at/subject and roles; tokens are limited to one hour. Unknown keys fail closed. Refresh the JWKS file atomically when the provider rotates keys. Never place signing private keys in the API container.

Roles: viewer (read own data), operator (submit tasks and read own data), admin (cross-owner access). Task ownership and idempotency are scoped to issuer+subject. Legacy rows without an owner are only visible to admins in OIDC mode. Legacy mode remains available for local compatibility; it is not the recommended public configuration. No live identity provider is provisioned.

## Disposable TLS QA stack

PowerShell, from the project directory. Generate demo credentials once. These are local-only, ignored by Git and Docker build context.

```powershell
uv run --locked python security/setup_demo.py
$compose = @("--env-file", "security/local/secure.env", "-p", "iip-secure-qa", "-f", "docker-compose.yml", "-f", "docker-compose.secure.yml")
docker compose @compose build app mlflow
docker compose @compose up -d app
docker compose @compose run --rm --no-deps -e IIP_QA_SEED=true -v "${PWD}/observability/demo:/demo:ro" app python /demo/seed_model.py
docker compose @compose up -d worker
uv run --locked python security/check_services.py
uv run --locked python security/check_api.py
docker compose @compose stop
```

The stack uses separate volumes and credentials, HTTPS (localhost:18443), CA-verified TLS to PostgreSQL and RabbitMQ, separate database/AMQP principals, an isolated schema migrator, restricted AMQP permissions and no plaintext client listener. The smoke checks attempt both allowed and denied operations and verify a synthetic classifier task reaches SUCCEEDED. Demo certificates are short-lived. Do not reuse the demo CA or test signing key in production.

Remaining production gaps: live IdP, automated key/certificate rotation, secrets manager, TLS and authentication on MLflow/artifact storage/observability boundaries, trusted model artifact provenance, deployment network policies, independent penetration testing.

## Hybrid RAG

Follow the index setup in [NEW_FEATURES.md](NEW_FEATURES.md) and use the same local pgvector configuration and separate `.venv-rag`. Add `--rag-backend hybrid` to the screenshot agent CLI. Retrieval uses BM25, multilingual dense embeddings, metadata filtering, reciprocal rank fusion and a pinned multilingual cross-encoder reranker. The agent rejects citations outside the retrieved result set. Both models run locally on CPU; initial model downloads are required.

```powershell
uv run --locked --no-dev --extra semantic-rag --extra screenshot-agent python scripts/evaluate_rag.py
```

Results in `results/next_features/rag_eval.json` compare five strategies on 16 labeled cases (12 positive, 4 negative). Recall@3 and MRR are retrieval metrics, not production quality guarantees. Exact source-quotation checking is a grounding proxy, not semantic answer evaluation. Real LLM outputs were not evaluated without provider credentials.

## Client-side LLM gateway

Defaults: 20 requests/minute, 100000 tokens/minute, 200000 tokens/session, 2 concurrent calls, 2000 max completion tokens, 8192 estimated image tokens. Override with `IIP_LLM_REQUESTS_PER_MINUTE`, `IIP_LLM_TOKENS_PER_MINUTE`, `IIP_LLM_SESSION_TOKENS`, `IIP_LLM_CONCURRENCY`, `IIP_LLM_MAX_COMPLETION_TOKENS`, `IIP_LLM_IMAGE_TOKENS`. Requests reserve an estimated budget before sending; reported provider usage reconciles the reservation, unknown usage retains it. No automatic retries. Limits are per gateway instance/process, not a distributed or exact provider quota. Image estimation is configurable rather than model-specific.

## Supply chain

```powershell
uv export --locked --no-dev --extra screenshot-agent --extra semantic-rag --no-hashes --no-emit-project -o requirements-audit.txt
uvx pip-audit --disable-pip --no-deps -r requirements-audit.txt
uv export --locked --no-dev --extra screenshot-agent --extra semantic-rag --format cyclonedx1.5 -o runtime-sbom.json
python security/scan_image.py iip-secure-app:local results/next_features/app-cves.json.gz --fail-on-fixable
```

Trivy uses a pinned scanner image and a public ECR vulnerability database, not the Docker socket. Findings need review; known-vulnerability scans do not establish absence of vulnerabilities. Evidence files under `results/next_features/` are point-in-time QA artifacts. Do not commit generated credentials or temporary scanner archives.

The initial app image scan downloaded its vulnerability database but timed out during layer analysis; no vulnerability count is available. The reusable scanner allows 20 minutes and disables version checks. Other service images still need scanning.
