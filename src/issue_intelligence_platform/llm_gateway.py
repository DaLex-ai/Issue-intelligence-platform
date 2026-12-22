"""Client-side LLM gateway: bounded requests, concurrent calls, and token reservations."""

from __future__ import annotations

import json
import os
from collections import deque
from dataclasses import dataclass
from threading import Lock
from time import monotonic

from issue_intelligence_platform.core import telemetry as obs


class BudgetExceeded(ValueError):
    """No provider call was made because a local limit was reached."""


@dataclass(frozen=True)
class Budget:
    requests_per_minute: int = 20
    tokens_per_minute: int = 100_000
    session_tokens: int = 200_000
    concurrency: int = 2
    image_tokens: int = 8192
    max_completion_tokens: int = 2000

    def __post_init__(self):
        if min(vars(self).values()) <= 0:
            raise ValueError("LLM budget limits must be positive")

    @classmethod
    def from_env(cls):
        return cls(
            **{
                name: int(os.getenv(f"IIP_LLM_{name.upper()}", str(value)))
                for name, value in vars(cls()).items()
            }
        )


@dataclass
class Reservation:
    timestamp: float
    tokens: int


def estimate_request(kwargs: dict, image_tokens: int) -> int:
    def estimate(value):
        if isinstance(value, dict):
            if value.get("type") == "image_url":
                return image_tokens
            return sum(
                len(str(key).encode()) + estimate(item) + 4
                for key, item in value.items()
            )
        if isinstance(value, list):
            return sum(estimate(item) + 2 for item in value)
        return len(json.dumps(value, ensure_ascii=False).encode())

    return estimate(kwargs) + kwargs["max_completion_tokens"] + 64


class LLMGateway:
    def __init__(self, client, budget: Budget | None = None, *, clock=monotonic):
        self.client, self.budget = client, budget or Budget.from_env()
        self.clock = clock
        self.lock = Lock()
        self.window: deque[Reservation] = deque()
        self.session_used = 0
        self.inflight = 0

    def complete(self, **kwargs):
        output = kwargs.get("max_completion_tokens")
        if (
            type(output) is not int
            or not 1 <= output <= self.budget.max_completion_tokens
        ):
            raise BudgetExceeded("Invalid completion budget")
        tokens = estimate_request(kwargs, self.budget.image_tokens)
        now = self.clock()
        with self.lock:
            while self.window and now - self.window[0].timestamp >= 60:
                self.window.popleft()
            if (
                len(self.window) >= self.budget.requests_per_minute
                or self.inflight >= self.budget.concurrency
                or sum(item.tokens for item in self.window) + tokens
                > self.budget.tokens_per_minute
                or self.session_used + tokens > self.budget.session_tokens
            ):
                obs.count("iip_llm_budget_rejections", reason="limit")
                raise BudgetExceeded(
                    "Local LLM request/token/concurrency budget exceeded"
                )
            reservation = Reservation(now, tokens)
            self.window.append(reservation)
            self.session_used += tokens
            self.inflight += 1
        try:
            response = self.client.chat.completions.create(**kwargs)
            usage = getattr(response, "usage", None)
            billed = getattr(usage, "total_tokens", None)
            if type(billed) is not int:
                prompt, completion = (
                    getattr(usage, "prompt_tokens", None),
                    getattr(usage, "completion_tokens", None),
                )
                if type(prompt) is int and type(completion) is int:
                    billed = prompt + completion
            if type(billed) is int and billed >= 0:
                with self.lock:
                    self.session_used += billed - reservation.tokens
                    reservation.tokens = billed
                obs.observe("iip_llm_gateway_tokens", billed)
            return response
        finally:
            # Unknown usage (including network failure) retains reservation.
            with self.lock:
                self.inflight -= 1
