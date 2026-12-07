"""Search a local catalog of historical incidents for the screenshot agent."""

from __future__ import annotations

import re
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError

DEFAULT_CATALOG = Path(__file__).with_name("screenshot_incidents.json")
MAX_CATALOG_BYTES = 1_000_000
_TOKEN = re.compile(r"[^\W\d_]{3,}")
_STOP_WORDS = {
    "and",
    "error",
    "for",
    "from",
    "http",
    "shows",
    "the",
    "with",
    "видно",
    "для",
    "или",
    "код",
    "ошибка",
    "ошибки",
    "показано",
    "при",
    "что",
    "это",
}


class ScreenshotEvidence(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    http_status: int | None = Field(ge=100, le=599)
    action: str = Field(max_length=400)
    visible_text: str = Field(max_length=1_000)


class Incident(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    id: str = Field(pattern=r"^INC-[0-9]+$", max_length=24)
    http_status: int | None = Field(ge=100, le=599)
    summary: str = Field(min_length=1, max_length=400)
    symptoms: str = Field(min_length=1, max_length=1_000)
    resolution: str = Field(min_length=1, max_length=1_000)


_CATALOG = TypeAdapter(list[Incident])


def load_incidents(path: Path) -> list[Incident]:
    with path.open("rb") as source:
        payload = source.read(MAX_CATALOG_BYTES + 1)
    if len(payload) > MAX_CATALOG_BYTES:
        raise ValueError("Каталог инцидентов превышает 1 МБ.")
    try:
        incidents = _CATALOG.validate_json(payload)
    except ValidationError as exc:
        raise ValueError("Каталог инцидентов имеет неверный формат JSON.") from exc
    if len({incident.id for incident in incidents}) != len(incidents):
        raise ValueError("В каталоге инцидентов повторяются ID.")
    return incidents


def _terms(text: str) -> set[str]:
    return set(_TOKEN.findall(text.casefold())) - _STOP_WORDS


def search_incidents(
    evidence: ScreenshotEvidence, incidents: list[Incident]
) -> list[Incident]:
    terms = _terms(f"{evidence.action} {evidence.visible_text}")
    matches: list[tuple[int, int, Incident]] = []
    for incident in incidents:
        if (
            evidence.http_status is not None
            and incident.http_status is not None
            and evidence.http_status != incident.http_status
        ):
            continue
        same_status = (
            evidence.http_status is not None
            and evidence.http_status == incident.http_status
        )
        overlap = len(terms & _terms(f"{incident.summary} {incident.symptoms}"))
        if same_status or overlap >= 2:
            matches.append((int(same_status), overlap, incident))

    matches.sort(key=lambda hit: (-hit[0], -hit[1], hit[2].id))
    return [incident for _, _, incident in matches[:3]]
