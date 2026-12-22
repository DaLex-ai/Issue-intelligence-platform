"""Versioned retrieval evaluation; no LLM credentials needed."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
from pathlib import Path
from statistics import mean
from time import perf_counter

from issue_intelligence_platform.hybrid_rag import HybridRAG, bm25
from issue_intelligence_platform.incident_search import (
    DEFAULT_CATALOG,
    ScreenshotEvidence,
    load_incidents,
    search_incidents,
)
from issue_intelligence_platform.vector_rag import catalog_version


def metrics(rows, k: int):
    positives = [row for row in rows if row["expected"]]
    negatives = [row for row in rows if not row["expected"]]
    if not positives or not negatives:
        raise ValueError("Both relevant and no-match cases are required")

    def hits(row):
        return set(row["expected"]) & set(row["ranking"][:k])

    return {
        "recall_at_k": mean(len(hits(row)) / len(row["expected"]) for row in positives),
        "precision_at_k": mean(len(hits(row)) / k for row in positives),
        "mrr_at_k": mean(
            next(
                (
                    1 / i
                    for i, v in enumerate(row["ranking"][:k], 1)
                    if v in row["expected"]
                ),
                0,
            )
            for row in positives
        ),
        "top1_accuracy": mean(
            bool(row["ranking"] and row["ranking"][0] in row["expected"])
            for row in positives
        ),
        "no_match_accuracy": mean(not row["ranking"] for row in negatives),
        "mean_ms": mean(row["latency_ms"] for row in rows),
    }


def evidence_grounding(claims, incidents):
    """Check exact evidence quotations and source IDs, not semantic faithfulness."""
    sources = {i.id: f"{i.summary}\n{i.symptoms}\n{i.resolution}" for i in incidents}
    if not claims:
        return {"source_quote_pass_rate": 0.0, "claim_count": 0}
    passed = 0
    for claim in claims:
        quote = claim.get("quote", "")
        source = sources.get(claim.get("incident_id"), "")
        passed += isinstance(quote, str) and len(quote.strip()) >= 8 and quote in source
    return {"source_quote_pass_rate": passed / len(claims), "claim_count": len(claims)}


async def run(args):
    payload = args.dataset.read_bytes()
    cases = json.loads(payload)
    incidents = load_incidents(args.catalog)
    hybrid = HybridRAG.from_env()
    # warmup: separate cold model loading from request latency
    await hybrid.search(
        ScreenshotEvidence(action="upload failed", visible_text="", http_status=413),
        incidents,
    )
    outcomes = {
        key: [] for key in ("lexical", "bm25", "dense", "hybrid", "hybrid_rerank")
    }
    for case in cases:
        evidence = ScreenshotEvidence(
            action=case["question"], visible_text="", http_status=case["http_status"]
        )
        for mode in outcomes:
            start = perf_counter()
            if mode == "lexical":
                result = search_incidents(evidence, incidents)[: args.k]
            elif mode == "bm25":
                result = bm25(evidence, incidents, k=args.k)
            elif mode == "dense":
                result = await hybrid.vector.search(evidence, incidents, k=args.k)
            elif mode == "hybrid":
                result = (await hybrid.candidates(evidence, incidents))[: args.k]
            else:
                result = await hybrid.search(evidence, incidents, k=args.k)
            outcomes[mode].append(
                {
                    "id": case["id"],
                    "expected": case["expected"],
                    "ranking": [row.id for row in result],
                    "latency_ms": (perf_counter() - start) * 1000,
                }
            )
    report = {
        "dataset_sha256": hashlib.sha256(payload).hexdigest(),
        "catalog_version": catalog_version(incidents),
        "embedding_model": hybrid.vector.model_id,
        "reranker": hybrid.reranker_id,
        "k": args.k,
        "cases": len(cases),
        "summary": {mode: metrics(rows, args.k) for mode, rows in outcomes.items()},
        "details": outcomes,
        "limitations": "Small manually labeled corpus; retrieval metrics only, not LLM answer faithfulness.",
    }
    print(json.dumps(report, indent=2, ensure_ascii=False))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", type=Path, default=Path("data/rag_eval_v2.json"))
    parser.add_argument("--catalog", type=Path, default=DEFAULT_CATALOG)
    parser.add_argument("--k", type=int, default=3, choices=range(1, 21))
    asyncio.run(run(parser.parse_args()))


if __name__ == "__main__":
    main()
