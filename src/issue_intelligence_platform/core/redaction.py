"""Best-effort redaction of common credential patterns in text."""

import re

_PATTERNS = [
    re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]{8,}"),
    re.compile(
        r"(?i)\b(?:api[_ -]?key|password|passwd|secret|token|authorization)\s*[:=]\s*[^\s,;]+"
    ),
    re.compile(r"\b(?:sk-[A-Za-z0-9_-]{16,}|ghp_[A-Za-z0-9]{20,}|AKIA[A-Z0-9]{16})\b"),
    re.compile(r"(?i)\b[a-z][a-z0-9+.-]*://[^/\s@]+@"),
]


def redact(text: str) -> str:
    for pattern in _PATTERNS:
        text = pattern.sub("[REDACTED]", text)
    return text


def safe_markdown(text: str) -> str:
    # Block active Markdown links/images and raw HTML in generated reports.
    text = redact(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    return text.replace("[", r"\[").replace("]", r"\]").replace("!", r"\!")
