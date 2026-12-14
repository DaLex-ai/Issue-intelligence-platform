"""Versioned pgvector retrieval for the incident collection (local embeddings)."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import math
import os
import re
from collections.abc import Callable, Sequence
from pathlib import Path
from time import perf_counter

import asyncpg

from issue_intelligence_platform.core import telemetry as obs
from issue_intelligence_platform.incident_search import (
    DEFAULT_CATALOG,
    Incident,
    ScreenshotEvidence,
    load_incidents,
    search_incidents,
)

DEFAULT_MODEL = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"
Embedding = Callable[[list[str]], Sequence[Sequence[float]]]


def catalog_version(incidents: list[Incident]) -> str:
    payload = json.dumps(
        [row.model_dump() for row in sorted(incidents, key=lambda x: x.id)],
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode()).hexdigest()


def vector_literal(values: Sequence[float]) -> str:
    vector = [float(value) for value in values]
    if not vector or len(vector) > 16000 or not all(map(math.isfinite, vector)):
        raise ValueError("Invalid embedding")
    if not any(vector):
        raise ValueError("Zero embedding")
    return json.dumps(vector, separators=(",", ":"))


class VectorRAG:
    def __init__(
        self, dsn: str, model_id: str, embed: Embedding, *, min_similarity: float = 0.30
    ):
        if not 0 <= min_similarity <= 1:
            raise ValueError("Similarity threshold must be in [0, 1]")
        self.dsn, self.model_id, self.embed = dsn, model_id, embed
        self.min_similarity = min_similarity

    @classmethod
    def from_env(cls):
        dsn = os.environ.get("IIP_RAG_DATABASE_URL")
        if not dsn:
            raise ValueError("Set IIP_RAG_DATABASE_URL")
        from sentence_transformers import SentenceTransformer

        model_name = os.getenv("IIP_EMBEDDING_MODEL", DEFAULT_MODEL)
        revision = os.getenv(
            "IIP_EMBEDDING_REVISION",
            "e8f8c211226b894fcb81acc59f3b34ba3efd5f42"
            if model_name == DEFAULT_MODEL
            else "",
        )
        if not revision or not re.fullmatch(r"[0-9a-f]{40}", revision):
            raise ValueError(
                "Set IIP_EMBEDDING_REVISION to an immutable model commit SHA"
            )
        model = SentenceTransformer(
            model_name, revision=revision, device="cpu", trust_remote_code=False
        )
        return cls(
            dsn,
            f"{model_name}@{revision}",
            lambda texts: model.encode(texts, normalize_embeddings=True).tolist(),
            min_similarity=float(os.getenv("IIP_RAG_MIN_SIMILARITY", "0.30")),
        )

    async def index(self, incidents: list[Incident]) -> str:
        if not incidents:
            raise ValueError("Cannot index empty catalog")
        version = catalog_version(incidents)
        vectors = self.embed([f"{r.summary}\n{r.symptoms}" for r in incidents])
        if len(vectors) != len(incidents) or len({len(v) for v in vectors}) != 1:
            raise ValueError("Embedding batch shape mismatch")
        conn = await asyncpg.connect(self.dsn, timeout=5, command_timeout=30)
        try:
            async with conn.transaction():
                await conn.execute("SELECT pg_advisory_xact_lock(820005)")
                await conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
                await conn.execute("""
                    CREATE TABLE IF NOT EXISTS rag_incidents (
                        catalog_version text NOT NULL,
                        model_id text NOT NULL,
                        id text NOT NULL,
                        http_status integer,
                        embedding vector NOT NULL,
                        PRIMARY KEY (catalog_version, model_id, id)
                    )
                """)
                await conn.executemany(
                    """
                    INSERT INTO rag_incidents
                    (catalog_version, model_id, id, http_status, embedding)
                    VALUES ($1, $2, $3, $4, $5::text::vector)
                    ON CONFLICT (catalog_version, model_id, id) DO UPDATE
                    SET embedding=EXCLUDED.embedding, http_status=EXCLUDED.http_status
                """,
                    [
                        (
                            version,
                            self.model_id,
                            row.id,
                            row.http_status,
                            vector_literal(v),
                        )
                        for row, v in zip(incidents, vectors, strict=True)
                    ],
                )
        finally:
            await conn.close()
        return version

    async def search(
        self, evidence: ScreenshotEvidence, incidents: list[Incident], *, k: int = 3
    ) -> list[Incident]:
        if not 1 <= k <= 20:
            raise ValueError("k must be in [1, 20]")
        if not incidents or not (evidence.action or evidence.visible_text):
            return []
        with obs.span("rag.embedding"):
            raw = self.embed([f"{evidence.action}\n{evidence.visible_text}"])
            if len(raw) != 1:
                raise ValueError("Embedding query shape mismatch")
            query = vector_literal(raw[0])
        with obs.span("rag.pgvector.search") as span:
            version = catalog_version(incidents)
            span.set_attribute("rag.catalog_version", version)
            span.set_attribute("rag.embedding_model", self.model_id)
            conn = await asyncpg.connect(self.dsn, timeout=5, command_timeout=15)
            try:
                indexed = await conn.fetchval(
                    "SELECT count(*) FROM rag_incidents WHERE catalog_version=$1 AND model_id=$2",
                    version,
                    self.model_id,
                )
                if indexed != len(incidents):
                    raise ValueError("RAG index missing or outdated; run index first")
                rows = await conn.fetch(
                    """
                    SELECT id, 1 - (embedding <=> $3::text::vector) AS similarity
                    FROM rag_incidents
                    WHERE catalog_version=$1 AND model_id=$2
                      AND ($4::integer IS NULL OR http_status IS NULL OR http_status=$4)
                      AND 1 - (embedding <=> $3::text::vector) >= $5
                    ORDER BY embedding <=> $3::text::vector, id
                    LIMIT $6
                """,
                    version,
                    self.model_id,
                    query,
                    evidence.http_status,
                    self.min_similarity,
                    k,
                )
            finally:
                await conn.close()
            lookup = {row.id: row for row in incidents}
            result = [lookup[row["id"]] for row in rows]
            span.set_attribute("rag.retrieved_count", len(result))
            return result


def retrieval_metrics(expected: list[set[str]], ranked: list[list[str]], k: int):
    if not expected or len(expected) != len(ranked) or k < 1:
        raise ValueError("Invalid evaluation cases")
    recalls, reciprocal = [], []
    for relevant, results in zip(expected, ranked, strict=True):
        if not relevant:
            raise ValueError("Recall requires at least one relevant incident")
        hits = results[:k]
        recalls.append(len(relevant.intersection(hits)) / len(relevant))
        reciprocal.append(
            next((1 / i for i, v in enumerate(hits, 1) if v in relevant), 0)
        )
    return {
        "recall_at_k": sum(recalls) / len(recalls),
        "mrr_at_k": sum(reciprocal) / len(reciprocal),
    }


async def main_async(args):
    rag = VectorRAG.from_env()
    incidents = load_incidents(args.catalog)
    if args.command == "index":
        print(
            json.dumps(
                {"catalog_version": await rag.index(incidents), "model": rag.model_id}
            )
        )
        return
    cases = [
        ("My attachment exceeds the permitted size", None, "INC-017"),
        ("I cannot attach files because my role lacks privileges", None, "INC-022"),
        ("Generating a downloadable report takes too long", None, "INC-031"),
        ("The upload rejects the extension of my document", None, "INC-046"),
        ("Server says request entity too large", 413, "INC-017"),
        ("Export never completes and gateway times out", 504, "INC-031"),
    ]
    expected, ranked, lexical_ranked, latency = [], [], [], []
    for question, status, target in cases:
        started = perf_counter()
        results = await rag.search(
            ScreenshotEvidence(action=question, visible_text="", http_status=status),
            incidents,
            k=args.k,
        )
        latency.append((perf_counter() - started) * 1000)
        lexical_ranked.append(
            [
                row.id
                for row in search_incidents(
                    ScreenshotEvidence(
                        action=question, visible_text="", http_status=status
                    ),
                    incidents,
                )[: args.k]
            ]
        )
        expected.append({target})
        ranked.append([row.id for row in results])
    print(
        json.dumps(
            {
                **retrieval_metrics(expected, ranked, args.k),
                "k": args.k,
                "cases": len(cases),
                "rankings": ranked,
                "lexical_baseline": {
                    **retrieval_metrics(expected, lexical_ranked, args.k),
                    "rankings": lexical_ranked,
                },
                "expected": [sorted(x) for x in expected],
                "mean_latency_ms": sum(latency) / len(latency),
                "model": rag.model_id,
                "catalog_version": catalog_version(incidents),
            },
            indent=2,
        )
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["index", "evaluate"])
    parser.add_argument("--catalog", type=Path, default=DEFAULT_CATALOG)
    parser.add_argument("--k", type=int, default=3)
    asyncio.run(main_async(parser.parse_args()))


if __name__ == "__main__":
    main()
