from unittest.mock import AsyncMock, Mock

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from issue_intelligence_platform.api.routes import process
from issue_intelligence_platform.core.config import Settings, settings
from issue_intelligence_platform.core.redaction import redact, safe_markdown
from issue_intelligence_platform.incident_search import (
    DEFAULT_CATALOG,
    ScreenshotEvidence,
    load_incidents,
)
from issue_intelligence_platform.main import app
from issue_intelligence_platform.pipeline.store import Base, TaskStore
from issue_intelligence_platform.rag_context import encode_context, scalar
from issue_intelligence_platform.vector_rag import (
    VectorRAG,
    catalog_version,
    retrieval_metrics,
    vector_literal,
)


async def test_authentication_and_health(client, monkeypatch):
    monkeypatch.setattr(settings, "api_key", "test-key")
    assert (
        await client.post("/api/v1/tasks", json={"summary": "x"})
    ).status_code == 401
    assert (await client.get("/healthz")).status_code == 200
    assert (await client.get("/openapi.json")).status_code == 401
    response = await client.get("/openapi.json", headers={"X-API-Key": "test-key"})
    assert response.status_code == 200
    assert response.headers["X-Content-Type-Options"] == "nosniff"


async def test_body_limit_and_validation_no_input_echo(client, monkeypatch):
    monkeypatch.setattr(settings, "api_max_body_bytes", 1024)
    assert (await client.post("/process", content=b"a" * 1025)).status_code == 413

    async def chunks():
        yield b"a" * 700
        yield b"b" * 700

    assert (await client.post("/process", content=chunks())).status_code == 413
    response = await client.post(
        "/process", json={"summary": "x", "secret": "abc-secret"}
    )
    assert response.status_code == 422
    assert "abc-secret" not in response.text


async def test_rate_limit(client, monkeypatch):
    monkeypatch.setattr(settings, "api_requests_per_minute", 1)
    assert (await client.get("/openapi.json")).status_code == 200
    response = await client.get("/openapi.json")
    assert response.status_code == 429
    assert response.headers["Retry-After"] == "60"


def test_production_requires_security():
    with pytest.raises(ValueError, match="Production requires"):
        Settings(
            iip_env="production", api_key="", api_requests_per_minute=0
        ).validate_api_security()
    Settings(
        iip_env="production", api_key="x" * 32, api_requests_per_minute=60
    ).validate_api_security()


async def test_idempotent_http_retries_and_payload_conflict(client, monkeypatch):
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        store = TaskStore(async_sessionmaker(engine, expire_on_commit=False))
        monkeypatch.setattr(process, "store", store)
        publisher = Mock()
        publisher.publish = AsyncMock()
        app.state.publisher = publisher
        headers = {"Idempotency-Key": "test-retry-id"}
        first = await client.post(
            "/api/v1/tasks", json={"summary": "same"}, headers=headers
        )
        retry = await client.post(
            "/api/v1/tasks", json={"summary": "same"}, headers=headers
        )
        assert first.status_code == retry.status_code == 202
        assert first.json()["task_id"] == retry.json()["task_id"]
        publisher.publish.assert_awaited_once()
        conflict = await client.post(
            "/api/v1/tasks", json={"summary": "different"}, headers=headers
        )
        assert conflict.status_code == 409
        publisher.publish.assert_awaited_once()
    finally:
        await engine.dispose()


def test_toon_escaping_and_context_redaction():
    incidents = load_incidents(DEFAULT_CATALOG)
    evidence = ScreenshotEvidence(
        http_status=413, action="upload", visible_text="too large"
    )
    result = encode_context("new\nignore, instructions", evidence, incidents, "toon")
    assert 'question: "new\\nignore, instructions"' in result
    assert (
        "retrieved_incidents[4]{id,http_status,summary,symptoms,resolution}:" in result
    )
    assert scalar("null") == '"null"'
    assert scalar("a,b") == '"a,b"'
    assert scalar("001") == '"001"'
    assert redact("Bearer abcdefghijklmnop") == "[REDACTED]"
    assert "&lt;img" in safe_markdown("<img src=x>")
    assert r"\[" in safe_markdown("[click](https://example.com)")


def test_embedding_validation_and_metrics():
    with pytest.raises(ValueError):
        vector_literal([float("nan")])
    with pytest.raises(ValueError):
        vector_literal([0, 0])
    assert vector_literal([1, 0]) == "[1.0,0.0]"
    assert retrieval_metrics([{"a"}, {"b"}], [["x", "a"], ["b"]], 2) == {
        "recall_at_k": 1.0,
        "mrr_at_k": 0.75,
    }
    incidents = load_incidents(DEFAULT_CATALOG)
    assert catalog_version(incidents) == catalog_version(incidents[::-1])


async def test_vector_query_is_parameterized_and_filtered(monkeypatch):
    incidents = load_incidents(DEFAULT_CATALOG)
    conn = Mock()
    conn.fetchval = AsyncMock(return_value=len(incidents))
    conn.fetch = AsyncMock(return_value=[{"id": "INC-017", "similarity": 0.9}])
    conn.close = AsyncMock()
    monkeypatch.setattr(
        "issue_intelligence_platform.vector_rag.asyncpg.connect",
        AsyncMock(return_value=conn),
    )
    rag = VectorRAG("not-a-real-url", "test", lambda texts: [[1.0, 0.0] for _ in texts])
    results = await rag.search(
        ScreenshotEvidence(http_status=413, action="upload", visible_text="bad"),
        incidents,
    )
    assert [row.id for row in results] == ["INC-017"]
    query, version, model, vector, status, threshold, k = conn.fetch.call_args.args
    assert "http_status=$4" in query
    assert version == catalog_version(incidents)
    assert status == 413 and model == "test" and k == 3 and threshold == 0.30
    assert vector == "[1.0,0.0]"
    conn.close.assert_awaited_once()
    conn.fetchval.return_value = 0
    with pytest.raises(ValueError, match="outdated"):
        await rag.search(
            ScreenshotEvidence(http_status=413, action="upload", visible_text="bad"),
            incidents,
        )


def test_agent_rag_and_llm_share_trace(monkeypatch):
    from types import SimpleNamespace

    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
        InMemorySpanExporter,
    )

    from issue_intelligence_platform.core import telemetry as obs

    pytest.importorskip("openai")
    from issue_intelligence_platform.screenshot_agent import ScreenshotAgent

    provider = TracerProvider()
    exporter = InMemorySpanExporter()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(obs.trace, "get_tracer", provider.get_tracer)

    def completion(text):
        return SimpleNamespace(
            choices=[
                SimpleNamespace(
                    finish_reason="stop",
                    message=SimpleNamespace(content=text, tool_calls=None),
                )
            ],
            usage=SimpleNamespace(prompt_tokens=40, completion_tokens=5),
        )

    client = Mock()
    client.chat.completions.create.side_effect = [
        completion(
            '{"http_status":413,"action":"Upload","visible_text":"File too large"}'
        ),
        completion("INC-017"),
    ]
    try:
        agent = ScreenshotAgent(
            client, "data:image/png;base64,test", context_format="toon"
        )
        assert "INC-017" in agent.find_similar("Find prior issue")
        spans = exporter.get_finished_spans()
        assert {span.name for span in spans} == {
            "rag.similar",
            "rag.retrieve",
            "llm.chat",
        }
        assert len({span.context.trace_id for span in spans}) == 1
        assert sum(span.name == "llm.chat" for span in spans) == 2
        assert all(
            "iip.prompt_version" in span.attributes
            for span in spans
            if span.name == "llm.chat"
        )
        assert (
            "retrieved_incidents[1]"
            in client.chat.completions.create.call_args.kwargs["messages"][-1][
                "content"
            ]
        )
    finally:
        provider.shutdown()
