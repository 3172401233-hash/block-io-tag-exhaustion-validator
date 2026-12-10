from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class RequestClass(str, Enum):
    NORMAL = "normal"
    HIGH = "high"
    METADATA = "metadata"
    FLUSH = "flush"


class RequestState(str, Enum):
    QUEUED = "queued"
    ACTIVE = "active"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class AttemptState(str, Enum):
    ACTIVE = "active"
    TIMED_OUT = "timed_out"
    COMPLETED = "completed"


class CompletionStatus(str, Enum):
    OK = "ok"
    ERROR = "error"
    TIMEOUT = "timeout"


CLASS_PRIORITY = {
    RequestClass.FLUSH: 0,
    RequestClass.METADATA: 1,
    RequestClass.HIGH: 2,
    RequestClass.NORMAL: 3,
}

CRITICAL_CLASSES = {RequestClass.FLUSH, RequestClass.METADATA}


@dataclass(frozen=True)
class MemoryLimits:
    max_tracked_requests: int = 12000
    max_completion_records: int = 12000
    max_timeout_records: int = 4096
    max_event_records: int = 12000
    max_tombstones: int = 12000
    max_attempts_per_request: int = 3


@dataclass(frozen=True)
class DeviceSpec:
    device_id: str
    queue_count: int = 4
    tags_per_queue: int = 8
    reserved_tags_per_queue: int = 2
    arrival_rate_per_second: float = 0.0
    fault_probability: float = 0.0

    def __post_init__(self) -> None:
        if self.queue_count <= 0:
            raise ValueError("queue_count must be positive")
        if self.tags_per_queue <= 0:
            raise ValueError("tags_per_queue must be positive")
        if not 0 <= self.reserved_tags_per_queue <= self.tags_per_queue:
            raise ValueError("reserved_tags_per_queue must be within tag count")
        if self.arrival_rate_per_second < 0:
            raise ValueError("arrival_rate_per_second must be nonnegative")
        if not 0.0 <= self.fault_probability <= 1.0:
            raise ValueError("fault_probability must be in [0, 1]")

    @property
    def ordinary_tags_per_queue(self) -> int:
        return self.tags_per_queue - self.reserved_tags_per_queue

    @property
    def total_tags(self) -> int:
        return self.queue_count * self.tags_per_queue

    @property
    def total_reserved_tags(self) -> int:
        return self.queue_count * self.reserved_tags_per_queue


@dataclass(frozen=True)
class Arrival:
    request_id: str
    at_ms: int
    device_id: str
    queue_id: int
    request_class: RequestClass
    sector: int
    bytes_count: int
    deadline_ms: int
    service_ms: int
    timeout_after_ms: int | None = None
    late_delay_ms: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "requestId": self.request_id,
            "atMs": self.at_ms,
            "deviceId": self.device_id,
            "queueId": self.queue_id,
            "requestClass": self.request_class.value,
            "sector": self.sector,
            "bytes": self.bytes_count,
            "deadlineMs": self.deadline_ms,
            "serviceMs": self.service_ms,
            "timeoutAfterMs": self.timeout_after_ms,
            "lateDelayMs": self.late_delay_ms,
        }


@dataclass
class Attempt:
    attempt_no: int
    generation: int
    queue_id: int
    tag: int
    dispatched_at_ms: int
    service_ms: int
    timeout_after_ms: int | None
    state: AttemptState = AttemptState.ACTIVE
    finished_at_ms: int | None = None
    completion_event_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "attemptNo": self.attempt_no,
            "generation": self.generation,
            "queueId": self.queue_id,
            "tag": self.tag,
            "dispatchedAtMs": self.dispatched_at_ms,
            "serviceMs": self.service_ms,
            "timeoutAfterMs": self.timeout_after_ms,
            "state": self.state.value,
            "finishedAtMs": self.finished_at_ms,
            "completionEventId": self.completion_event_id,
        }


@dataclass
class RequestRuntime:
    arrival: Arrival
    state: RequestState = RequestState.QUEUED
    attempts: list[Attempt] = field(default_factory=list)
    valid_completion_id: str | None = None
    writeback_count: int = 0
    completed_at_ms: int | None = None
    latency_ms: int | None = None
    final_status: CompletionStatus | None = None
    deadline_missed: bool = False

    @property
    def request_id(self) -> str:
        return self.arrival.request_id

    @property
    def request_class(self) -> RequestClass:
        return self.arrival.request_class

    @property
    def device_id(self) -> str:
        return self.arrival.device_id

    @property
    def queue_id(self) -> int:
        return self.arrival.queue_id

    @property
    def current_attempt(self) -> Attempt | None:
        return self.attempts[-1] if self.attempts else None

    def to_dict(self) -> dict[str, Any]:
        return {
            "requestId": self.request_id,
            "deviceId": self.device_id,
            "queueId": self.queue_id,
            "requestClass": self.request_class.value,
            "state": self.state.value,
            "enqueuedAtMs": self.arrival.at_ms,
            "deadlineMs": self.arrival.deadline_ms,
            "completedAtMs": self.completed_at_ms,
            "latencyMs": self.latency_ms,
            "finalStatus": self.final_status.value if self.final_status else None,
            "deadlineMissed": self.deadline_missed,
            "writebackCount": self.writeback_count,
            "attempts": [attempt.to_dict() for attempt in self.attempts],
        }


@dataclass(frozen=True)
class CompletionEvent:
    event_id: str
    at_ms: int
    device_id: str
    queue_id: int
    request_id: str
    tag: int
    attempt_no: int
    generation: int
    status: CompletionStatus = CompletionStatus.OK

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "CompletionEvent":
        return cls(
            event_id=str(raw["eventId"]),
            at_ms=int(raw["atMs"]),
            device_id=str(raw["deviceId"]),
            queue_id=int(raw["queueId"]),
            request_id=str(raw["requestId"]),
            tag=int(raw["tag"]),
            attempt_no=int(raw["attemptNo"]),
            generation=int(raw["generation"]),
            status=CompletionStatus(str(raw.get("status", CompletionStatus.OK.value))),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "eventId": self.event_id,
            "atMs": self.at_ms,
            "deviceId": self.device_id,
            "queueId": self.queue_id,
            "requestId": self.request_id,
            "tag": self.tag,
            "attemptNo": self.attempt_no,
            "generation": self.generation,
            "status": self.status.value,
        }


@dataclass(frozen=True)
class WritebackRecord:
    completion_id: str
    request_id: str
    device_id: str
    queue_id: int
    tag: int
    attempt_no: int
    generation: int
    at_ms: int
    latency_ms: int
    status: CompletionStatus

    def to_dict(self) -> dict[str, Any]:
        return {
            "completionId": self.completion_id,
            "requestId": self.request_id,
            "deviceId": self.device_id,
            "queueId": self.queue_id,
            "tag": self.tag,
            "attemptNo": self.attempt_no,
            "generation": self.generation,
            "atMs": self.at_ms,
            "latencyMs": self.latency_ms,
            "status": self.status.value,
        }


@dataclass(frozen=True)
class TimeoutRecord:
    timeout_id: str
    at_ms: int
    device_id: str
    queue_id: int
    request_id: str
    attempt_no: int
    generation: int
    tag: int
    requeued: bool
    terminal: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "timeoutId": self.timeout_id,
            "atMs": self.at_ms,
            "deviceId": self.device_id,
            "queueId": self.queue_id,
            "requestId": self.request_id,
            "attemptNo": self.attempt_no,
            "generation": self.generation,
            "tag": self.tag,
            "requeued": self.requeued,
            "terminal": self.terminal,
        }


@dataclass(frozen=True)
class CheckResult:
    check_id: str
    name: str
    passed: bool
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.check_id,
            "name": self.name,
            "passed": self.passed,
            "details": self.details,
        }


@dataclass(frozen=True)
class Violation:
    code: str
    message: str
    at_ms: int | None = None
    device_id: str | None = None
    queue_id: int | None = None
    request_id: str | None = None
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "atMs": self.at_ms,
            "deviceId": self.device_id,
            "queueId": self.queue_id,
            "requestId": self.request_id,
            "details": self.details,
        }
