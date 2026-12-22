# Security assessment and threat model

> Stage 2 update: see [NEXT_FEATURES.md](NEXT_FEATURES.md) for implemented identity, service TLS, authorization and current limitations.

This is a defense-in-depth review of the local IIP repository, not a penetration-test certificate. The threat model covers untrusted API/AMQP messages, screenshot or catalog prompt injection, access to internal service ports, Docker log collection, credentials, and compromised dependencies. A malicious administrator or compromised host remains out of scope.

| Finding / risk before | Implemented control | Remaining limitation |
|---|---|---|
| Unauthenticated task API and API metadata | Configurable X-API-Key with timing-safe comparison, production startup refuses missing/short key and disabled rate limit | Local demo permits no key, single shared identity does not provide tenant RBAC |
| Unbounded HTTP request allocation and abuse | Byte cap including chunked input, body read timeout, optional per-process rate limit, strict request fields, safe validation response | Distributed per-client limits, circuit breaker and ingress maximums needed at scale |
| Same logical request might produce duplicate task | Stable client idempotency key and conflict check, existing DB claims and attempt fencing | Shared key namespace; no exactly-once computation; retention policy needed |
| Internal services bound to every host interface | Bind published DB, AMQP, object store, MLflow and API ports to loopback; separate RAG network | Local users still have access; TLS, service ACLs and isolated production network required |
| RabbitMQ defaults | Configurable user and password; existing volumes unchanged | Strong credential rotation, separate scoped users, TLS and non-default vhost remain deployment steps |
| Docker socket directly in Alloy | Dedicated socket proxy, isolated internal network, POST disabled | Proxy still holds socket; read APIs can expose metadata, logs and environment. Use a host-side log shipper in production |
| Model may follow instructions embedded in image or RAG data | Untrusted-content instructions, fixed tool allowlist and validated arguments, no tool calls in similarity generation, bounded input, credential-pattern filtering, escaped generated reports | Prompt injection cannot be eliminated by instructions or regex; screenshot pixels may contain secrets |
| RAG poisoning / stale vectors | Validated catalog, duplicate-ID rejection, hashed corpus, fixed model revision, parameterized filter, stale index detection, no remote embedding call | Curated corpus only. No tenant isolation, ingestion approval workflow or document-level ACL |
| Leaking errors, secrets and observability content | Error types instead of raw worker exception text, safe API response, existing structured logging, best-effort redaction, hashed prompts / versions | Rotate existing secrets; review external gateway data-retention policy; patterns do not detect all PII |
| Dependency advisories | Re-lock to patched versions, runtime audit CI, separate filelock 4.x environment | Dev-only virtualenv still requires filelock <4; audit OS/container images and CI supply chain separately |
| Untrusted model artifacts | Registry version recorded; loopback MLflow endpoint | Use authenticated MLflow, write-once artifact store, signed/verified artifact manifests; sklearn pickle artifacts require trusted provenance |

## Hardened local and shared mode

Use a private .env file. Set API_KEY to a generated high-entropy secret (minimum 32 characters) and API_REQUESTS_PER_MINUTE to a positive budget. Set IIP_ENV=production for startup validation on the API. Client requests must include X-API-Key (keep `/healthz` and `/readyz` for probes). Production mode is a guardrail, not a complete production setup. Health and metrics endpoints should be accessible only to designated operators or the internal network. Never publish internal ports directly to the Internet. Terminate TLS at a controlled ingress; use identity-based authorization.

Configure strong DB, RabbitMQ, Grafana and object-store credentials. Existing persistent DB/broker accounts require deliberate password rotation; no data or credentials were overwritten during this change. Avoid hardcoding credentials in commands, repository, prompts and screenshot inputs. Before sending a screenshot to the external LLM, visually redact all names, email addresses, keys and tokens. Removing EXIF is not redacting pixels.

Dependency scanning uses a date-dependent advisory database and does not establish absence of vulnerabilities. CI audits the locked runtime dependencies (core + screenshot + semantic RAG) and fails on reported vulnerabilities. Separately track dev-tool vulnerability and image digest/CVE remediation. The secret-pattern scan of tracked files checks only common formats, not all secrets or history.

Security references: OWASP LLM Prompt Injection Prevention Cheat Sheet, OWASP API Security Top 10, pgvector documentation, TOON specification, uv conflicting dependencies documentation. Use least privilege, parameter validation and output filtering instead of relying solely on model instructions.

## Proposed next updates

| Priority | Feature | Acceptance check |
|---|---|---|
| P0 before external deployment | OIDC/JWT, tenant authorization / Postgres row-level access, per-tenant idempotency | Cross-tenant reads/writes rejected; expired and wrong-audience tokens rejected |
| P0 before external deployment | TLS ingress, per-service credentials and scoped broker roles; authenticated MLflow and signed model artifacts | Internal targets inaccessible externally; unauthorized model registration denied |
| P1 | Dedicated gateway quotas, per-tenant rate limiting and token/cost budgets | Concurrent overload test showing bounded work and predictable 429/503 |
| P1 | Hybrid dense + BM25 and reranking | Compare independent Recall@K, MRR, latency, no-match precision against lexical baseline |
| P1 | RAG ingestion approval and adversarial evaluation | Poisoned documents and prompt injection cannot trigger tools or disclose synthetic secrets |
| P1 | Image/OS scanning, secret scanning across history, SBOM, signed and pinned release artifacts | CI verification and traceable exception policy |
| P2 | Automated RAG answer quality eval (faithfulness, relevance, source verification), drift dashboards and regression gate | Versioned evaluation set, reproducible report, threshold-based CI |
| P2 | Transactional outbox and reconciliation strategy for uncertain publishes | Fault injection confirms recovery without duplicate durable outcomes |
| P2 | Durable prompt registry with evaluation history and version rollback | Prompts, model/catalog versions and metrics traceable per run |

Sources:
- https://cheatsheetseries.owasp.org/cheatsheets/LLM_Prompt_Injection_Prevention_Cheat_Sheet.html
- https://owasp.org/API-Security/
- https://github.com/pgvector/pgvector
- https://github.com/toon-format/spec
- https://docs.astral.sh/uv/concepts/projects/config/
- https://github.com/Tecnativa/docker-socket-proxy
