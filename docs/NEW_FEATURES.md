# New features / hardening

Branch: `feature/new-features`. Scope: IIP local development and single-tenant demo, not a certified production deployment.

## Semantic RAG

The original classifier pipeline is unchanged. The screenshot agent now supports an explicit vector backend using a separate PostgreSQL 17 + pgvector database. Documents are embedded locally on CPU by a pinned multilingual MiniLM model; no incident corpus is uploaded to an embedding service. The index stores version, model revision, incident ID, HTTP-status metadata and 384-dimensional embeddings. Querying uses parameterized cosine distance plus the HTTP-status filter. The trusted local catalog provides the returned incident text; an outdated index fails instead of silently returning stale results. Search is exact; HNSW is not justified for four incidents.

PowerShell, from the project directory:

```powershell
docker compose --profile rag up -d rag-db
$env:UV_PROJECT_ENVIRONMENT = ".venv-rag"
uv sync --locked --no-dev --extra semantic-rag --extra screenshot-agent
$env:IIP_RAG_DATABASE_URL = "postgresql://iip_rag:local-rag@127.0.0.1:5433/iip_rag"
uv run --locked --no-dev --extra semantic-rag --extra screenshot-agent python -m issue_intelligence_platform.vector_rag index
uv run --locked --no-dev --extra semantic-rag --extra screenshot-agent python -m issue_intelligence_platform.vector_rag evaluate
uv run --locked --no-dev --extra semantic-rag --extra screenshot-agent python -m issue_intelligence_platform.screenshot_agent docs/assets/bug-report-demo.png --rag-backend vector --context-format toon --similar "Was there a similar incident?"
```

Local password is a development example. For a fresh shared deployment choose a strong secret through RAG_DB_PASSWORD before provisioning; changing the environment does not rotate existing PostgreSQL credentials. The screenshot model requires the existing gateway key; interactively enter it or supply IIP_LLM_API_KEY without committing it. The CLI defaults to lexical search for compatibility and TOON for context. Explicit --rag-backend vector selects semantic search, --context-format json selects the compact JSON baseline. To return to the original development environment, use `Remove-Item Env:UV_PROJECT_ENVIRONMENT`. The two environments deliberately separate patched filelock 4.x from pre-commit/virtualenv's existing filelock <4 constraint.

## Format evaluation

```powershell
.venv-rag\Scripts\python.exe scripts/benchmark_context.py
.venv-rag\Scripts\python.exe scripts/benchmark_context.py --live
```

The first command measures the same four synthetic inputs with compact JSON and TOON, using cl100k_base only as a proxy tokenizer (not bonsai2). The second requires an authorized live gateway key; it sends only the bundled synthetic examples and measures provider token usage, answer exact-match and request latency. The encoder implements only the fixed incident-context shape, not a general TOON parser. JSON stays in REST, AMQP payloads, and LLM structured responses.

The results in results/new_features are local measurements, not generalization guarantees. Six manually written queries against four incidents are a smoke evaluation; expand to independent queries, no-match cases, Russian/English paraphrases, and multiple tenants before claiming production quality.

## Idempotency and tracing

Send an Idempotency-Key header with a random client-generated value (up to 128 ASCII characters). Retrying the same payload with that key preserves the task ID and does not republish a previously accepted task. Reusing the key with a different payload yields HTTP 409. This is single-tenant; per-user key scope is required before multitenant deployment. Existing worker claims, attempt fencing, commit-before-ack, DLQ and redelivery safeguards remain in place. AMQP may deliver more than once; exactly-once computation is not guaranteed.

Existing API → RabbitMQ → worker → inference traces continue to work. The separate CLI screenshot agent now traces extraction → RAG (embedding and pgvector query or lexical search) → LLM generation, with prompt hashes and provider token counters when available. They are two real workflows, not a fabricated joined trace. Enable telemetry locally:

```powershell
docker compose --profile traces up -d otel-collector tempo
$env:OTEL_SDK_DISABLED = "false"
$env:OTEL_EXPORTER_OTLP_ENDPOINT = "http://127.0.0.1:4318"
```

The CLI shuts down the providers on exit. Dataset prepared/raw parsed-row and split hashes, train/test index manifest, model version, prompt hashes and report provenance help reproduce results. Raw hashes are of parsed, ordered dataframe JSON, not original file bytes.

## Verification

```powershell
Remove-Item Env:UV_PROJECT_ENVIRONMENT -ErrorAction SilentlyContinue
uv sync --locked --extra screenshot-agent
uv run --locked --extra screenshot-agent ruff check .
uv run --locked --extra screenshot-agent ruff format --check .
uv run --locked --extra screenshot-agent pytest -W error
docker compose config --quiet
docker compose -f docker-compose.yml -f observability/qa.compose.yaml config --quiet
git diff --check
```

See SECURITY.md for controls and residual risks.
