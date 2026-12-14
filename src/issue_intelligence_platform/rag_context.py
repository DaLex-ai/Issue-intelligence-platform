"""Encode the fixed, flat incident context in TOON's tabular array form."""

import hashlib
import json
import re

from issue_intelligence_platform.core.redaction import redact
from issue_intelligence_platform.incident_search import Incident, ScreenshotEvidence

FIELDS = ("id", "http_status", "summary", "symptoms", "resolution")
_NUMBER = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$")


def scalar(value):
    if not isinstance(value, str):
        return json.dumps(value, ensure_ascii=False, allow_nan=False)
    if (
        not value
        or value.strip() != value
        or value in {"true", "false", "null"}
        or _NUMBER.fullmatch(value)
        or value.startswith(("-", "#"))
        or any(c in value for c in ':,"\\[]{}')
        or any(ord(c) < 32 for c in value)
    ):
        return json.dumps(value, ensure_ascii=False)
    return value


def context_payload(
    question: str, evidence: ScreenshotEvidence, incidents: list[Incident]
):
    return {
        "question": question,
        "screenshot_evidence": evidence.model_dump(),
        "retrieved_incidents": [
            {
                k: redact(v) if isinstance(v, str) else v
                for k, v in incident.model_dump().items()
            }
            for incident in incidents
        ],
    }


def encode_context(question, evidence, incidents, format="json"):
    payload = context_payload(question, evidence, incidents)
    if format == "json":
        return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    if format != "toon":
        raise ValueError("Unsupported context format")
    lines = [f"question: {scalar(question)}", "screenshot_evidence:"]
    lines.extend(
        f"  {k}: {scalar(v)}" for k, v in payload["screenshot_evidence"].items()
    )
    if not incidents:
        lines.append("retrieved_incidents: []")
    else:
        lines.append(f"retrieved_incidents[{len(incidents)}]{{{','.join(FIELDS)}}}:")
        lines.extend(
            "  " + ",".join(scalar(row[k]) for k in FIELDS)
            for row in payload["retrieved_incidents"]
        )
    return "\n".join(lines)


def prompt_version(prompt: str) -> str:
    return hashlib.sha256(prompt.encode()).hexdigest()
