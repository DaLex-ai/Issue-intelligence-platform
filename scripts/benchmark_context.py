"""Compare JSON and TOON on identical synthetic contexts; optional live LLM test."""

import argparse
import json
import os
from statistics import mean
from time import perf_counter

from issue_intelligence_platform.incident_search import (
    DEFAULT_CATALOG,
    ScreenshotEvidence,
    load_incidents,
)
from issue_intelligence_platform.rag_context import encode_context


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--live",
        action="store_true",
        help="Send synthetic catalog to configured gateway",
    )
    args = parser.parse_args()
    import tiktoken

    tokenizer = tiktoken.get_encoding("cl100k_base")
    incidents = load_incidents(DEFAULT_CATALOG)
    question = "Return the single incident ID matching the evidence."
    records = []
    client = None
    if args.live:
        from openai import OpenAI

        from issue_intelligence_platform.screenshot_agent import GATEWAY, KEY_NAME

        if not os.getenv(KEY_NAME):
            raise SystemExit("Set IIP_LLM_API_KEY for live comparison")
        client = OpenAI(
            base_url=GATEWAY, api_key=os.environ[KEY_NAME], timeout=45, max_retries=0
        )
    try:
        for incident in incidents:
            evidence = ScreenshotEvidence(
                http_status=incident.http_status,
                action=incident.summary,
                visible_text=incident.symptoms,
            )
            for format in ("json", "toon"):
                start = perf_counter()
                for _ in range(100):
                    context = encode_context(question, evidence, incidents, format)
                elapsed = (perf_counter() - start) * 10
                row = {
                    "case": incident.id,
                    "format": format,
                    "proxy_tokens": len(tokenizer.encode(context)),
                    "utf8_bytes": len(context.encode()),
                    "encode_ms": elapsed,
                }
                if client:
                    start = perf_counter()
                    response = client.chat.completions.create(
                        model="bonsai2-27b",
                        messages=[
                            {
                                "role": "system",
                                "content": f"Read {format.upper()} data. Reply with only the exact matching incident ID.",
                            },
                            {"role": "user", "content": context},
                        ],
                        max_completion_tokens=250,
                    )
                    row["llm_latency_ms"] = (perf_counter() - start) * 1000
                    row["exact_match"] = (
                        response.choices[0].message.content or ""
                    ).strip() == incident.id
                    row["provider_prompt_tokens"] = (
                        response.usage.prompt_tokens if response.usage else None
                    )
                records.append(row)
    finally:
        if client:
            client.close()
    print(
        json.dumps(
            {
                "tokenizer": "cl100k_base (proxy, not bonsai2 tokenizer)",
                "live": args.live,
                "cases": records,
                "summary": {
                    format: {
                        key: mean(r[key] for r in records if r["format"] == format)
                        for key in ("proxy_tokens", "utf8_bytes", "encode_ms")
                    }
                    for format in ("json", "toon")
                },
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
