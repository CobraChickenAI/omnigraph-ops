"""Thread-safe shared rate-limit cooldown and dispatch pacing across worker threads."""

from __future__ import annotations

import random
import re
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass

RETRY_IN_RE = re.compile(r"retry in (\d+(?:\.\d+)?)s", re.IGNORECASE)


def parse_retry_hint_seconds(text: str, retry_after_header: str | None = None) -> float:
    """Extract the largest retry delay hint from HTTP headers or error text."""
    hints: list[float] = []
    if retry_after_header:
        try:
            hints.append(float(retry_after_header.strip()))
        except ValueError:
            pass
    for match in RETRY_IN_RE.finditer(text or ""):
        hints.append(float(match.group(1)))
    return max(hints) if hints else 0.0


@dataclass(frozen=True)
class RateLimitTelemetry:
    cooldown_events: int
    spend_429s: int
    quota_429s: int
    flex_503s: int
    total_sleep_s: float


class RateLimitGate:
    """Coordinated multi-worker cooldown gate for Tier 1 spend limits, quotas, and Flex 503s."""

    def __init__(
        self,
        *,
        min_interval_s: float = 0.0,
        spend_base_s: float = 25.0,
        quota_base_s: float = 6.0,
        flex_503_base_s: float = 5.0,
        max_pause_s: float = 75.0,
        clock: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
        jitter_fn: Callable[[float, float], float] = random.uniform,
    ) -> None:
        self._lock = threading.Lock()
        self._cooldown_until = 0.0
        self._next_dispatch = 0.0
        self._min_interval_s = max(0.0, float(min_interval_s))
        self._spend_base_s = spend_base_s
        self._quota_base_s = quota_base_s
        self._flex_503_base_s = flex_503_base_s
        self._max_pause_s = max_pause_s
        self._clock = clock
        self._sleep_fn = sleep_fn
        self._jitter_fn = jitter_fn
        self._streak = 0
        self._cooldown_events = 0
        self._spend_429s = 0
        self._quota_429s = 0
        self._flex_503s = 0
        self._total_sleep_s = 0.0

    def wait_turn(self) -> None:
        while True:
            with self._lock:
                now = self._clock()
                wait_for = max(self._cooldown_until - now, self._next_dispatch - now)
                if wait_for <= 0.0:
                    if self._min_interval_s > 0.0:
                        self._next_dispatch = now + self._min_interval_s
                    return
            step = min(wait_for, 5.0)
            self._sleep_fn(step)
            with self._lock:
                self._total_sleep_s += step

    def record_success(self) -> None:
        with self._lock:
            self._streak = 0

    def record_throttle(
        self,
        *,
        status_code: int,
        detail: str = "",
        retry_after_header: str | None = None,
    ) -> float:
        """Apply a single shared cooldown across threads and return pause duration."""
        is_spend = status_code == 429 and "spend" in detail.lower()
        is_flex_503 = status_code == 503
        hint = parse_retry_hint_seconds(detail, retry_after_header)

        with self._lock:
            now = self._clock()
            if now < self._cooldown_until - 0.5:
                return self._cooldown_until - now

            self._streak += 1
            self._cooldown_events += 1
            if is_spend:
                self._spend_429s += 1
                base = self._spend_base_s
            elif is_flex_503:
                self._flex_503s += 1
                base = self._flex_503_base_s
            else:
                self._quota_429s += 1
                base = self._quota_base_s

            exp_pause = base * (1.4 ** min(self._streak - 1, 4))
            jitter = self._jitter_fn(0.5, 2.5)
            pause = min(self._max_pause_s, max(exp_pause, hint) + jitter)
            self._cooldown_until = now + pause
            return pause

    def telemetry(self) -> RateLimitTelemetry:
        with self._lock:
            return RateLimitTelemetry(
                cooldown_events=self._cooldown_events,
                spend_429s=self._spend_429s,
                quota_429s=self._quota_429s,
                flex_503s=self._flex_503s,
                total_sleep_s=round(self._total_sleep_s, 3),
            )
