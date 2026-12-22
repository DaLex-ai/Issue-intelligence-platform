"""BM25 + dense pgvector retrieval, reciprocal-rank fusion, cross-encoder reranking."""

from __future__ import annotations

import math
import re
from collections import Counter
from collections.abc import Callable, Sequence

from issue_intelligence_platform.core import telemetry as obs
from issue_intelligence_platform.incident_search import Incident, ScreenshotEvidence
from issue_intelligence_platform.vector_rag import VectorRAG

RERANKER = "cross-encoder/mmarco-mMiniLMv2-L12-H384-v1"
RERANKER_REVISION = "1427fd652930e4ba29e8149678df786c240d8825"
_WORD = re.compile(r"[^\W_]+", re.UNICODE)


def tokens(text: str) -> list[str]:
    return _WORD.findall(text.casefold())


def incident_text(incident: Incident) -> str:
    return f"{incident.summary}\n{incident.symptoms}"


def compatible(evidence: ScreenshotEvidence, incident: Incident) -> bool:
    return (
        evidence.http_status is None
        or incident.http_status is None
        or evidence.http_status == incident.http_status
    )


def bm25(
    evidence: ScreenshotEvidence, incidents: list[Incident], *, k: int = 20
) -> list[Incident]:
    eligible = [row for row in incidents if compatible(evidence, row)]
    if not eligible or not (evidence.action or evidence.visible_text):
        return []
    query = set(tokens(f"{evidence.action} {evidence.visible_text}"))
    docs = [tokens(incident_text(row)) for row in eligible]
    avg_length = sum(map(len, docs)) / len(docs) or 1
    counts = [Counter(doc) for doc in docs]
    scores = []
    for row, doc in zip(eligible, counts, strict=True):
        matched = query & doc.keys()
        exact_status = (
            evidence.http_status is not None and row.http_status == evidence.http_status
        )
        if not exact_status and len(matched) < 2:
            continue
        score = 0.0
        norm = 1.2 * (0.25 + 0.75 * sum(doc.values()) / avg_length)
        for word in matched:
            df = sum(word in other for other in counts)
            idf = math.log1p((len(counts) - df + 0.5) / (df + 0.5))
            score += idf * doc[word] * 2.2 / (doc[word] + norm)
        scores.append((int(exact_status), score, row))
    return [
        row for _, _, row in sorted(scores, key=lambda x: (-x[0], -x[1], x[2].id))[:k]
    ]


def reciprocal_rank_fusion(
    rankings: Sequence[Sequence[Incident]], *, k: int = 60
) -> list[Incident]:
    if k < 1:
        raise ValueError("Invalid RRF constant")
    scores: dict[str, float] = {}
    records = {}
    for ranking in rankings:
        seen = set()
        for position, row in enumerate(ranking, 1):
            if row.id in seen:
                continue
            seen.add(row.id)
            scores[row.id] = scores.get(row.id, 0) + 1 / (k + position)
            records[row.id] = row
    return [records[key] for key in sorted(scores, key=lambda key: (-scores[key], key))]


class HybridRAG:
    def __init__(
        self,
        vector: VectorRAG,
        rerank: Callable[[list[tuple[str, str]]], Sequence[float]],
        *,
        reranker_id: str = "custom",
    ):
        self.vector = vector
        self.rerank = rerank
        self.reranker_id = reranker_id

    @classmethod
    def from_env(cls):
        from sentence_transformers import CrossEncoder

        model = CrossEncoder(
            RERANKER, revision=RERANKER_REVISION, device="cpu", trust_remote_code=False
        )
        return cls(
            VectorRAG.from_env(),
            lambda pairs: model.predict(pairs).tolist(),
            reranker_id=f"{RERANKER}@{RERANKER_REVISION}",
        )

    async def search(
        self, evidence: ScreenshotEvidence, incidents: list[Incident], *, k: int = 3
    ) -> list[Incident]:
        if not 1 <= k <= 20:
            raise ValueError("k must be in [1, 20]")
        with obs.span("rag.hybrid"):
            candidates = await self.candidates(evidence, incidents)
            if not candidates:
                return []
            query = f"{evidence.action}\n{evidence.visible_text}"
            with obs.span("rag.rerank") as span:
                span.set_attribute("rag.reranker", self.reranker_id)
                scores = [
                    float(score)
                    for score in self.rerank(
                        [(query, incident_text(row)) for row in candidates]
                    )
                ]
                if len(scores) != len(candidates) or not all(
                    map(math.isfinite, scores)
                ):
                    raise ValueError("Invalid reranker scores")
                ranking = sorted(
                    zip(scores, candidates, strict=True), key=lambda x: (-x[0], x[1].id)
                )
                # HTTP status metadata is a stronger signal than semantic similarity.
                ranking.sort(
                    key=lambda x: (
                        not (
                            evidence.http_status is not None
                            and x[1].http_status == evidence.http_status
                        )
                    )
                )
                return [row for _, row in ranking[:k]]

    async def candidates(
        self, evidence: ScreenshotEvidence, incidents: list[Incident]
    ) -> list[Incident]:
        dense = await self.vector.search(evidence, incidents, k=20)
        sparse = bm25(evidence, incidents)
        return reciprocal_rank_fusion([dense, sparse])[:20]
