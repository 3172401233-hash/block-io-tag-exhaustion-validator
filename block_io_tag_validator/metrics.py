from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any, Sequence


def percentile(values: Sequence[float | int], probability: float) -> float | None:
    if not values:
        return None
    if not 0.0 <= probability <= 1.0:
        raise ValueError("probability must be in [0, 1]")
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    position = (len(ordered) - 1) * probability
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return float(ordered[lower])
    fraction = position - lower
    return float(ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction)


def latency_summary(values: Sequence[float | int]) -> dict[str, float | int | None]:
    if not values:
        return {
            "count": 0,
            "minMs": None,
            "p50Ms": None,
            "p95Ms": None,
            "p99Ms": None,
            "maxMs": None,
            "meanMs": None,
        }
    numbers = [float(value) for value in values]
    return {
        "count": len(numbers),
        "minMs": min(numbers),
        "p50Ms": round(percentile(numbers, 0.50) or 0.0, 3),
        "p95Ms": round(percentile(numbers, 0.95) or 0.0, 3),
        "p99Ms": round(percentile(numbers, 0.99) or 0.0, 3),
        "maxMs": max(numbers),
        "meanMs": round(sum(numbers) / len(numbers), 3),
    }


def throughput_iops(completions: int, elapsed_ms: float) -> float:
    if elapsed_ms <= 0:
        return 0.0
    return round(completions * 1000.0 / elapsed_ms, 3)


def ratio(actual: float | None, baseline: float | None) -> float | None:
    if actual is None or baseline is None or baseline == 0:
        return None
    return round(actual / baseline, 6)


@dataclass
class Statistics:
    submitted: int = 0
    arrivals_processed: int = 0
    admissions_rejected: int = 0
    dispatched_requests: int = 0
    dispatch_attempts: int = 0
    tag_allocations: int = 0
    tag_releases: int = 0
    tag_reuse: int = 0
    reserved_allocations: int = 0
    ordinary_allocations: int = 0
    normal_reserved_allocations: int = 0
    timeouts: int = 0
    timeout_requeues: int = 0
    timeout_terminal_failures: int = 0
    completion_events_received: int = 0
    completion_accepted: int = 0
    completion_duplicate: int = 0
    completion_stale: int = 0
    completion_unknown: int = 0
    completion_invalid: int = 0
    writeback_applications: int = 0
    requests_succeeded: int = 0
    requests_failed: int = 0
    requests_unfinished: int = 0
    deadline_misses: int = 0
    critical_deadline_misses: int = 0
    max_pending: int = 0
    max_active: int = 0
    max_tag_used: int = 0
    max_reserved_used: int = 0
    max_timeout_queue: int = 0
    event_loop_steps: int = 0

    def as_dict(self) -> dict[str, int]:
        return {key: int(value) for key, value in self.__dict__.items()}

    def reconciliation_errors(self, *, total_tags: int, current_tag_used: int) -> list[str]:
        errors: list[str] = []
        classified = (
            self.completion_accepted
            + self.completion_duplicate
            + self.completion_stale
            + self.completion_unknown
            + self.completion_invalid
        )
        if classified != self.completion_events_received:
            errors.append(
                f"completion classification mismatch: received={self.completion_events_received}, "
                f"classified={classified}"
            )
        completed = self.requests_succeeded + self.requests_failed
        if completed + self.requests_unfinished != self.submitted:
            errors.append(
                f"request outcome mismatch: submitted={self.submitted}, completed={completed}, "
                f"unfinished={self.requests_unfinished}"
            )
        if self.dispatch_attempts != self.dispatched_requests + self.timeout_requeues:
            errors.append(
                f"attempt mismatch: attempts={self.dispatch_attempts}, "
                f"dispatched={self.dispatched_requests}, requeues={self.timeout_requeues}"
            )
        if current_tag_used > total_tags:
            errors.append(f"tag usage exceeds pool: used={current_tag_used}, total={total_tags}")
        if self.normal_reserved_allocations:
            errors.append(
                f"normal traffic consumed reserved tags: count={self.normal_reserved_allocations}"
            )
        return errors


@dataclass
class DeviceStatistics:
    device_id: str
    stats: Statistics = field(default_factory=Statistics)

    def as_dict(self) -> dict[str, Any]:
        return {"deviceId": self.device_id, "counters": self.stats.as_dict()}
