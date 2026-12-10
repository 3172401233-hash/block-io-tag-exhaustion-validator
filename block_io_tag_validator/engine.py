from __future__ import annotations

import heapq
from dataclasses import dataclass, field
from typing import Any

from .budget import BoundedLruTable, BoundedRing
from .metrics import Statistics, latency_summary, throughput_iops
from .model import (
    CLASS_PRIORITY,
    CRITICAL_CLASSES,
    Attempt,
    AttemptState,
    CompletionEvent,
    CompletionStatus,
    MemoryLimits,
    RequestClass,
    RequestRuntime,
    RequestState,
    TimeoutRecord,
    Violation,
    WritebackRecord,
)
from .scenario import Scenario, scenario_device_map


class SimulationMode:
    BASELINE = "baseline"
    SAFE = "safe"
    LEGACY = "legacy"


@dataclass(frozen=True)
class PolicyConfig:
    fencing: bool = True
    reserved_isolation: bool = True
    reclaim_timed_out_tag: bool = True
    edf_scheduling: bool = True
    idempotent_completion: bool = True

    @classmethod
    def safe(cls) -> "PolicyConfig":
        return cls()

    @classmethod
    def legacy(cls) -> "PolicyConfig":
        return cls(
            fencing=False,
            reserved_isolation=False,
            reclaim_timed_out_tag=False,
            edf_scheduling=False,
            idempotent_completion=False,
        )


@dataclass
class TagBinding:
    request_id: str
    attempt_no: int
    generation: int


@dataclass
class TagSlot:
    tag_id: int
    pool: str
    binding: TagBinding | None = None
    allocations: int = 0


@dataclass
class QueueRuntime:
    device_id: str
    queue_id: int
    tags_per_queue: int
    reserved_tags_per_queue: int
    tags: list[TagSlot]
    pending: list[str] = field(default_factory=list)

    @property
    def ordinary_count(self) -> int:
        return self.tags_per_queue - self.reserved_tags_per_queue

    def tag_pool(self, tag_id: int) -> str:
        return "reserved" if tag_id >= self.ordinary_count else "ordinary"


@dataclass
class DeviceRuntime:
    device_id: str
    queue_count: int
    queues: list[QueueRuntime]


@dataclass
class SimulationReport:
    mode: str
    scenario_name: str
    seed: int
    policy: dict[str, bool]
    ok: bool
    elapsed_ms: int
    statistics: dict[str, int]
    latency: dict[str, Any]
    steady_latency: dict[str, Any]
    iops_total: float
    iops_steady: float
    steady_window_ms: int
    tag_summary: dict[str, Any]
    devices: list[dict[str, Any]]
    completion_records: list[dict[str, Any]]
    timeout_records: list[dict[str, Any]]
    writebacks: list[dict[str, Any]]
    violations: list[dict[str, Any]]
    violation_count: int
    reconciliation_errors: list[str]
    memory: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "scenarioName": self.scenario_name,
            "seed": self.seed,
            "policy": self.policy,
            "ok": self.ok,
            "elapsedMs": self.elapsed_ms,
            "statistics": self.statistics,
            "latency": self.latency,
            "steadyLatency": self.steady_latency,
            "iopsTotal": self.iops_total,
            "iopsSteady": self.iops_steady,
            "steadyWindowMs": self.steady_window_ms,
            "tagSummary": self.tag_summary,
            "devices": self.devices,
            "completionRecords": self.completion_records,
            "timeoutRecords": self.timeout_records,
            "writebacks": self.writebacks,
            "violations": self.violations,
            "violationCount": self.violation_count,
            "reconciliationErrors": self.reconciliation_errors,
            "memory": self.memory,
        }


class BlockTagSimulator:
    def __init__(
        self,
        scenario: Scenario,
        policy: PolicyConfig | None = None,
        limits: MemoryLimits | None = None,
        mode: str = SimulationMode.SAFE,
    ):
        self.scenario = scenario
        self.policy = policy or PolicyConfig.safe()
        self.limits = limits or MemoryLimits()
        self.mode = mode
        if len(scenario.arrivals) > self.limits.max_tracked_requests:
            raise ValueError(
                f"scenario has {len(scenario.arrivals)} requests; "
                f"limit is {self.limits.max_tracked_requests}"
            )
        self.device_specs = scenario_device_map(scenario)
        self.devices: dict[str, DeviceRuntime] = {}
        self.queues: dict[tuple[str, int], QueueRuntime] = {}
        self.requests: dict[str, RequestRuntime] = {
            arrival.request_id: RequestRuntime(arrival=arrival)
            for arrival in scenario.arrivals
        }
        self.statistics = Statistics()
        self.device_statistics: dict[str, Statistics] = {
            device_id: Statistics() for device_id in self.device_specs
        }
        self.completion_records = BoundedRing(self.limits.max_completion_records)
        self.timeout_records = BoundedRing(self.limits.max_timeout_records)
        self.event_records = BoundedRing(self.limits.max_event_records)
        self.writeback_records = BoundedRing(self.limits.max_completion_records)
        self.seen_event_ids = BoundedLruTable(self.limits.max_tombstones)
        self.violation_records = BoundedRing(self.limits.max_event_records)
        self.heap: list[tuple[int, int, str, dict[str, Any]]] = []
        self.heap_seq = 0
        self.generation_counter = 0
        self.timeout_counter = 0
        self.active_count = 0
        self.now_ms = 0
        self.last_completion_ms = 0
        self._build_topology()

    def _build_topology(self) -> None:
        for spec in self.scenario.devices:
            queues: list[QueueRuntime] = []
            for queue_id in range(spec.queue_count):
                tags = [
                    TagSlot(tag_id=tag_id, pool="ordinary" if tag_id < spec.ordinary_tags_per_queue else "reserved")
                    for tag_id in range(spec.tags_per_queue)
                ]
                queue = QueueRuntime(
                    device_id=spec.device_id,
                    queue_id=queue_id,
                    tags_per_queue=spec.tags_per_queue,
                    reserved_tags_per_queue=spec.reserved_tags_per_queue,
                    tags=tags,
                )
                queues.append(queue)
                self.queues[(spec.device_id, queue_id)] = queue
            self.devices[spec.device_id] = DeviceRuntime(
                device_id=spec.device_id,
                queue_count=spec.queue_count,
                queues=queues,
            )

    def _schedule(self, at_ms: int, kind: str, payload: dict[str, Any]) -> None:
        self.heap_seq += 1
        heapq.heappush(self.heap, (at_ms, self.heap_seq, kind, payload))

    def _bump(self, field_name: str, device_id: str | None = None, amount: int = 1) -> None:
        setattr(self.statistics, field_name, getattr(self.statistics, field_name) + amount)
        if device_id is not None:
            device_stats = self.device_statistics[device_id]
            setattr(device_stats, field_name, getattr(device_stats, field_name) + amount)

    def add_violation(
        self,
        code: str,
        message: str,
        *,
        at_ms: int | None = None,
        device_id: str | None = None,
        queue_id: int | None = None,
        request_id: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        violation = Violation(
            code=code,
            message=message,
            at_ms=self.now_ms if at_ms is None else at_ms,
            device_id=device_id,
            queue_id=queue_id,
            request_id=request_id,
            details=details or {},
        )
        self.violation_records.append(violation)

    def run(self) -> SimulationReport:
        for arrival in self.scenario.arrivals:
            self._schedule(arrival.at_ms, "arrival", {"requestId": arrival.request_id})
            self._schedule(
                arrival.deadline_ms + 1,
                "deadline",
                {"requestId": arrival.request_id},
            )
        max_arrival = max((item.at_ms for item in self.scenario.arrivals), default=0)
        max_sim_ms = max_arrival + 15000
        while self.heap:
            at_ms, _seq, kind, payload = heapq.heappop(self.heap)
            if at_ms > max_sim_ms:
                self.add_violation(
                    "simulation-horizon-exceeded",
                    f"simulation did not drain by {max_sim_ms}ms",
                )
                break
            self.now_ms = at_ms
            self._bump("event_loop_steps")
            self.event_records.append({"atMs": at_ms, "type": kind})
            if kind == "arrival":
                self._handle_arrival(payload["requestId"])
            elif kind == "deadline":
                self._handle_deadline(payload["requestId"])
            elif kind == "timeout":
                self._handle_timeout(payload)
            elif kind == "completion":
                self._handle_completion(CompletionEvent.from_dict(payload))
            self._pump()
        self._finish_unfinished()
        return self._build_report()

    def _handle_arrival(self, request_id: str) -> None:
        request = self.requests[request_id]
        arrival = request.arrival
        queue = self.queues[(arrival.device_id, arrival.queue_id)]
        queue.pending.append(request_id)
        self._bump("submitted", arrival.device_id)
        self._bump("arrivals_processed", arrival.device_id)
        self.statistics.max_pending = max(self.statistics.max_pending, len(queue.pending))

    def _handle_deadline(self, request_id: str) -> None:
        request = self.requests[request_id]
        if request.state in (RequestState.SUCCEEDED, RequestState.FAILED):
            return
        request.deadline_missed = True
        self._bump("deadline_misses", request.device_id)
        if request.request_class in CRITICAL_CLASSES:
            self._bump("critical_deadline_misses", request.device_id)
        queue = self.queues[(request.device_id, request.queue_id)]
        self.add_violation(
            "deadline-missed",
            f"{request.request_class.value} request missed deadline {request.arrival.deadline_ms}ms",
            device_id=request.device_id,
            queue_id=request.queue_id,
            request_id=request_id,
            details={
                "deadlineMs": request.arrival.deadline_ms,
                "nowMs": self.now_ms,
                "state": request.state.value,
                "pendingQueueLength": len(queue.pending),
                "activeAttempts": len(request.attempts),
            },
        )

    def _select_pending(self, queue: QueueRuntime) -> list[str]:
        if not self.policy.edf_scheduling:
            return list(queue.pending)
        return sorted(
            queue.pending,
            key=lambda request_id: (
                self.requests[request_id].arrival.deadline_ms,
                CLASS_PRIORITY[self.requests[request_id].request_class],
                self.requests[request_id].arrival.at_ms,
                request_id,
            ),
        )

    def _choose_tag(self, queue: QueueRuntime, request_class: RequestClass) -> TagSlot | None:
        if self.policy.reserved_isolation and request_class in CRITICAL_CLASSES:
            for tag in queue.tags:
                if tag.pool == "reserved" and tag.binding is None:
                    return tag
            return None
        if self.policy.reserved_isolation:
            for tag in queue.tags:
                if tag.pool == "ordinary" and tag.binding is None:
                    return tag
            return None
        for tag in queue.tags:
            if tag.binding is None:
                return tag
        return None

    def _pump(self) -> None:
        for queue in self.queues.values():
            ordered = self._select_pending(queue)
            for request_id in ordered:
                request = self.requests.get(request_id)
                if request is None or request.state != RequestState.QUEUED:
                    continue
                if request_id not in queue.pending:
                    continue
                tag = self._choose_tag(queue, request.request_class)
                if tag is None:
                    continue
                queue.pending.remove(request_id)
                self._dispatch(request, queue, tag)
            self.statistics.max_pending = max(self.statistics.max_pending, len(queue.pending))
            used = sum(tag.binding is not None for tag in queue.tags)
            reserved_used = sum(
                tag.binding is not None and tag.pool == "reserved" for tag in queue.tags
            )
            self.statistics.max_tag_used = max(self.statistics.max_tag_used, used)
            self.statistics.max_reserved_used = max(
                self.statistics.max_reserved_used, reserved_used
            )
        global_tag_used = sum(
            tag.binding is not None for queue in self.queues.values() for tag in queue.tags
        )
        global_reserved_used = sum(
            tag.binding is not None and tag.pool == "reserved"
            for queue in self.queues.values()
            for tag in queue.tags
        )
        global_pending = sum(len(queue.pending) for queue in self.queues.values())
        self.statistics.max_tag_used = max(self.statistics.max_tag_used, global_tag_used)
        self.statistics.max_reserved_used = max(
            self.statistics.max_reserved_used, global_reserved_used
        )
        self.statistics.max_pending = max(self.statistics.max_pending, global_pending)

    def _dispatch(self, request: RequestRuntime, queue: QueueRuntime, tag: TagSlot) -> None:
        arrival = request.arrival
        attempt_no = len(request.attempts) + 1
        self.generation_counter += 1
        generation = self.generation_counter
        timeout_after = arrival.timeout_after_ms if attempt_no == 1 else None
        attempt = Attempt(
            attempt_no=attempt_no,
            generation=generation,
            queue_id=queue.queue_id,
            tag=tag.tag_id,
            dispatched_at_ms=self.now_ms,
            service_ms=arrival.service_ms,
            timeout_after_ms=timeout_after,
        )
        request.attempts.append(attempt)
        request.state = RequestState.ACTIVE
        tag.binding = TagBinding(request.request_id, attempt_no, generation)
        tag.allocations += 1
        self._bump("tag_allocations", request.device_id)
        if tag.pool == "reserved":
            self._bump("reserved_allocations", request.device_id)
            if request.request_class not in CRITICAL_CLASSES:
                self._bump("normal_reserved_allocations", request.device_id)
                self.add_violation(
                    "reserved-tag-used-by-normal",
                    "ordinary traffic allocated a reserved tag",
                    device_id=request.device_id,
                    queue_id=queue.queue_id,
                    request_id=request.request_id,
                    details={"tag": tag.tag_id, "requestClass": request.request_class.value},
                )
        else:
            self._bump("ordinary_allocations", request.device_id)
        self._bump("dispatch_attempts", request.device_id)
        if attempt_no == 1:
            self._bump("dispatched_requests", request.device_id)
            self.active_count += 1
            self.statistics.max_active = max(self.statistics.max_active, self.active_count)
        if tag.allocations > 1:
            self._bump("tag_reuse", request.device_id)
        if attempt.timeout_after_ms is not None:
            self._schedule(
                self.now_ms + attempt.timeout_after_ms,
                "timeout",
                {
                    "requestId": request.request_id,
                    "attemptNo": attempt.attempt_no,
                    "generation": attempt.generation,
                },
            )
        else:
            completion_at = self.now_ms + attempt.service_ms
            event = CompletionEvent(
                event_id=f"complete-{request.request_id}-a{attempt.attempt_no}",
                at_ms=completion_at,
                device_id=request.device_id,
                queue_id=request.queue_id,
                request_id=request.request_id,
                tag=attempt.tag,
                attempt_no=attempt.attempt_no,
                generation=attempt.generation,
            )
            self._schedule(completion_at, "completion", event.to_dict())

    def _release_tag(self, queue: QueueRuntime, tag_id: int) -> None:
        tag = queue.tags[tag_id]
        if tag.binding is None:
            return
        tag.binding = None
        self._bump("tag_releases", queue.device_id)

    def _handle_timeout(self, payload: dict[str, Any]) -> None:
        request_id = payload["requestId"]
        request = self.requests[request_id]
        attempt = request.current_attempt
        if attempt is None or attempt.state != AttemptState.ACTIVE:
            return
        if attempt.attempt_no != int(payload["attemptNo"]) or attempt.generation != int(payload["generation"]):
            return
        attempt.state = AttemptState.TIMED_OUT
        attempt.finished_at_ms = self.now_ms
        self._bump("timeouts", request.device_id)
        queue = self.queues[(request.device_id, request.queue_id)]
        can_retry = len(request.attempts) < self.limits.max_attempts_per_request
        record = TimeoutRecord(
            timeout_id=f"timeout-{self.timeout_counter + 1:06d}",
            at_ms=self.now_ms,
            device_id=request.device_id,
            queue_id=request.queue_id,
            request_id=request_id,
            attempt_no=attempt.attempt_no,
            generation=attempt.generation,
            tag=attempt.tag,
            requeued=can_retry,
            terminal=not can_retry,
        )
        self.timeout_counter += 1
        self.timeout_records.append(record)
        self.statistics.max_timeout_queue = max(
            self.statistics.max_timeout_queue, len(self.timeout_records)
        )
        if self.policy.reclaim_timed_out_tag:
            self._release_tag(queue, attempt.tag)
        if can_retry:
            self._bump("timeout_requeues", request.device_id)
            request.state = RequestState.QUEUED
            if request_id not in queue.pending:
                queue.pending.append(request_id)
        else:
            self._bump("timeout_terminal_failures", request.device_id)
            self._terminate_request(
                request,
                attempt,
                CompletionStatus.TIMEOUT,
                f"timeout-terminal-{request_id}",
            )
        late_delay = request.arrival.late_delay_ms
        if late_delay is not None:
            late_event = CompletionEvent(
                event_id=f"late-{request_id}-a{attempt.attempt_no}",
                at_ms=self.now_ms + late_delay,
                device_id=request.device_id,
                queue_id=request.queue_id,
                request_id=request_id,
                tag=attempt.tag,
                attempt_no=attempt.attempt_no,
                generation=attempt.generation,
                status=CompletionStatus.OK,
            )
            self._schedule(late_event.at_ms, "completion", late_event.to_dict())

    def _terminate_request(
        self,
        request: RequestRuntime,
        attempt: Attempt,
        status: CompletionStatus,
        completion_id: str,
    ) -> None:
        queue = self.queues[(request.device_id, request.queue_id)]
        self._release_tag(queue, attempt.tag)
        request.state = RequestState.FAILED if status != CompletionStatus.OK else RequestState.SUCCEEDED
        request.final_status = status
        request.completed_at_ms = self.now_ms
        request.latency_ms = self.now_ms - request.arrival.at_ms
        request.valid_completion_id = completion_id
        request.writeback_count += 1
        self.active_count = max(0, self.active_count - 1)
        if status == CompletionStatus.OK:
            self._bump("requests_succeeded", request.device_id)
        else:
            self._bump("requests_failed", request.device_id)
        writeback = WritebackRecord(
            completion_id=completion_id,
            request_id=request.request_id,
            device_id=request.device_id,
            queue_id=request.queue_id,
            tag=attempt.tag,
            attempt_no=attempt.attempt_no,
            generation=attempt.generation,
            at_ms=self.now_ms,
            latency_ms=request.latency_ms,
            status=status,
        )
        self.writeback_records.append(writeback)
        self._bump("writeback_applications", request.device_id)

    def _handle_completion(self, event: CompletionEvent) -> None:
        self._bump("completion_events_received", event.device_id)
        self.completion_records.append(event)
        if event.event_id in self.seen_event_ids:
            self._bump("completion_duplicate", event.device_id)
            return
        self.seen_event_ids.put(event.event_id, True)
        request = self.requests.get(event.request_id)
        if request is None:
            self._bump("completion_unknown", event.device_id)
            self.add_violation(
                "unknown-completion",
                "completion references an unknown request",
                at_ms=event.at_ms,
                device_id=event.device_id,
                queue_id=event.queue_id,
                request_id=event.request_id,
                details=event.to_dict(),
            )
            return
        if self.policy.fencing and self.policy.idempotent_completion:
            self._handle_fenced_completion(request, event)
        else:
            self._handle_legacy_completion(request, event)

    def _handle_fenced_completion(self, request: RequestRuntime, event: CompletionEvent) -> None:
        current = request.current_attempt
        matches_current = (
            request.state == RequestState.ACTIVE
            and current is not None
            and current.state == AttemptState.ACTIVE
            and current.attempt_no == event.attempt_no
            and current.generation == event.generation
            and current.tag == event.tag
            and request.device_id == event.device_id
            and request.queue_id == event.queue_id
        )
        if matches_current:
            self._apply_valid_completion(request, current, event)
            return
        completed_attempt = next(
            (
                attempt
                for attempt in request.attempts
                if attempt.attempt_no == event.attempt_no and attempt.generation == event.generation
            ),
            None,
        )
        if completed_attempt is not None and completed_attempt.state == AttemptState.COMPLETED:
            self._bump("completion_duplicate", request.device_id)
            return
        self._bump("completion_stale", request.device_id)

    def _apply_valid_completion(
        self,
        request: RequestRuntime,
        attempt: Attempt,
        event: CompletionEvent,
    ) -> None:
        attempt.state = AttemptState.COMPLETED
        attempt.finished_at_ms = event.at_ms
        attempt.completion_event_id = event.event_id
        queue = self.queues[(request.device_id, request.queue_id)]
        self._release_tag(queue, attempt.tag)
        status = event.status
        request.state = RequestState.SUCCEEDED if status == CompletionStatus.OK else RequestState.FAILED
        request.final_status = status
        request.completed_at_ms = event.at_ms
        request.latency_ms = event.at_ms - request.arrival.at_ms
        request.valid_completion_id = event.event_id
        request.writeback_count += 1
        self.active_count = max(0, self.active_count - 1)
        self.last_completion_ms = max(self.last_completion_ms, event.at_ms)
        self._bump("completion_accepted", request.device_id)
        self._bump("writeback_applications", request.device_id)
        if status == CompletionStatus.OK:
            self._bump("requests_succeeded", request.device_id)
        else:
            self._bump("requests_failed", request.device_id)
        writeback = WritebackRecord(
            completion_id=event.event_id,
            request_id=request.request_id,
            device_id=request.device_id,
            queue_id=request.queue_id,
            tag=event.tag,
            attempt_no=event.attempt_no,
            generation=event.generation,
            at_ms=event.at_ms,
            latency_ms=request.latency_ms,
            status=status,
        )
        self.writeback_records.append(writeback)

    def _handle_legacy_completion(self, request: RequestRuntime, event: CompletionEvent) -> None:
        matching_attempt = next(
            (
                attempt
                for attempt in request.attempts
                if attempt.attempt_no == event.attempt_no
                and attempt.generation == event.generation
                and attempt.tag == event.tag
            ),
            request.current_attempt,
        )
        self._bump("completion_accepted", request.device_id)
        self._bump("writeback_applications", request.device_id)
        request.writeback_count += 1
        queue = self.queues[(request.device_id, request.queue_id)]
        if matching_attempt is not None:
            if matching_attempt.state == AttemptState.ACTIVE:
                matching_attempt.state = AttemptState.COMPLETED
                matching_attempt.finished_at_ms = event.at_ms
                matching_attempt.completion_event_id = event.event_id
            self._release_tag(queue, event.tag)
        writeback = WritebackRecord(
            completion_id=event.event_id,
            request_id=request.request_id,
            device_id=request.device_id,
            queue_id=event.queue_id,
            tag=event.tag,
            attempt_no=event.attempt_no,
            generation=event.generation,
            at_ms=event.at_ms,
            latency_ms=event.at_ms - request.arrival.at_ms,
            status=event.status,
        )
        self.writeback_records.append(writeback)
        if request.state == RequestState.QUEUED or request.state == RequestState.ACTIVE:
            request.state = (
                RequestState.SUCCEEDED if event.status == CompletionStatus.OK else RequestState.FAILED
            )
            request.final_status = event.status
            request.completed_at_ms = event.at_ms
            request.latency_ms = event.at_ms - request.arrival.at_ms
            request.valid_completion_id = event.event_id
            self.active_count = max(0, self.active_count - 1)
            if event.status == CompletionStatus.OK:
                self._bump("requests_succeeded", request.device_id)
            else:
                self._bump("requests_failed", request.device_id)
        if request.writeback_count > 1:
            self.add_violation(
                "duplicate-writeback",
                "one logical request received more than one applied completion",
                at_ms=event.at_ms,
                device_id=request.device_id,
                queue_id=event.queue_id,
                request_id=request.request_id,
                details={
                    "writebackCount": request.writeback_count,
                    "eventId": event.event_id,
                    "attemptNo": event.attempt_no,
                    "generation": event.generation,
                },
            )
        if matching_attempt is not None and matching_attempt is not request.current_attempt:
            self.add_violation(
                "stale-completion-applied",
                "legacy path wrote an old generation completion into the request context",
                at_ms=event.at_ms,
                device_id=request.device_id,
                queue_id=event.queue_id,
                request_id=request.request_id,
                details={
                    "eventAttempt": event.attempt_no,
                    "currentAttempt": request.current_attempt.attempt_no if request.current_attempt else None,
                    "eventGeneration": event.generation,
                },
            )

    def _finish_unfinished(self) -> None:
        unfinished = [
            request for request in self.requests.values()
            if request.state not in (RequestState.SUCCEEDED, RequestState.FAILED)
        ]
        self.statistics.requests_unfinished = len(unfinished)
        for request in unfinished:
            self.add_violation(
                "request-unfinished",
                "request did not reach a terminal completion before simulation horizon",
                device_id=request.device_id,
                queue_id=request.queue_id,
                request_id=request.request_id,
                details={"state": request.state.value, "attempts": len(request.attempts)},
            )

    def _tag_summary(self) -> tuple[dict[str, Any], int]:
        total_tags = 0
        used = 0
        reserved_used = 0
        ordinary_used = 0
        queues: list[dict[str, Any]] = []
        for device in self.scenario.devices:
            device_queues = []
            for queue_id in range(device.queue_count):
                queue = self.queues[(device.device_id, queue_id)]
                queue_used = sum(tag.binding is not None for tag in queue.tags)
                queue_reserved = sum(
                    tag.binding is not None and tag.pool == "reserved" for tag in queue.tags
                )
                queue_ordinary = queue_used - queue_reserved
                total_tags += len(queue.tags)
                used += queue_used
                reserved_used += queue_reserved
                ordinary_used += queue_ordinary
                device_queues.append(
                    {
                        "queueId": queue_id,
                        "totalTags": len(queue.tags),
                        "ordinaryTags": device.ordinary_tags_per_queue,
                        "reservedTags": device.reserved_tags_per_queue,
                        "used": queue_used,
                        "ordinaryUsed": queue_ordinary,
                        "reservedUsed": queue_reserved,
                        "free": len(queue.tags) - queue_used,
                        "pending": len(queue.pending),
                        "tags": [
                            {
                                "tag": tag.tag_id,
                                "pool": tag.pool,
                                "allocated": tag.binding is not None,
                                "requestId": tag.binding.request_id if tag.binding else None,
                                "attemptNo": tag.binding.attempt_no if tag.binding else None,
                                "generation": tag.binding.generation if tag.binding else None,
                                "allocations": tag.allocations,
                            }
                            for tag in queue.tags
                        ],
                    }
                )
            queues.append({"deviceId": device.device_id, "queues": device_queues})
        summary = {
            "totalTags": total_tags,
            "usedTags": used,
            "freeTags": total_tags - used,
            "ordinaryUsed": ordinary_used,
            "reservedUsed": reserved_used,
            "reservedCapacity": sum(
                device.queue_count * device.reserved_tags_per_queue for device in self.scenario.devices
            ),
            "devices": queues,
        }
        return summary, used

    def _build_report(self) -> SimulationReport:
        tag_summary, current_used = self._tag_summary()
        latencies = [
            request.latency_ms
            for request in self.requests.values()
            if request.latency_ms is not None
        ]
        steady_latencies = [
            request.latency_ms
            for request in self.requests.values()
            if request.latency_ms is not None
            and request.completed_at_ms is not None
            and self.scenario.measurement_start_ms <= request.completed_at_ms <= self.scenario.measurement_end_ms
        ]
        steady_completions = sum(
            1
            for request in self.requests.values()
            if request.completed_at_ms is not None
            and self.scenario.measurement_start_ms <= request.completed_at_ms <= self.scenario.measurement_end_ms
        )
        steady_window = max(
            1,
            self.scenario.measurement_end_ms - self.scenario.measurement_start_ms,
        )
        elapsed = max(
            (request.completed_at_ms or self.now_ms for request in self.requests.values()),
            default=self.now_ms,
        )
        reconciliation = self.statistics.reconciliation_errors(
            total_tags=tag_summary["totalTags"],
            current_tag_used=current_used,
        )
        device_reports = []
        for device_id, device_stats in self.device_statistics.items():
            spec = self.device_specs[device_id]
            device_latencies = [
                request.latency_ms
                for request in self.requests.values()
                if request.device_id == device_id and request.latency_ms is not None
            ]
            completed = device_stats.requests_succeeded + device_stats.requests_failed
            device_reports.append(
                {
                    "deviceId": device_id,
                    "queueCount": spec.queue_count,
                    "totalTags": spec.total_tags,
                    "reservedTags": spec.total_reserved_tags,
                    "counters": device_stats.as_dict(),
                    "latency": latency_summary(device_latencies),
                    "iops": throughput_iops(completed, elapsed),
                }
            )
        memory = {
            "requestRegistry": {
                "capacity": self.limits.max_tracked_requests,
                "current": len(self.requests),
            },
            "completionRecords": self.completion_records.snapshot(),
            "timeoutRecords": self.timeout_records.snapshot(),
            "eventRecords": self.event_records.snapshot(),
            "writebackRecords": self.writeback_records.snapshot(),
            "seenCompletionIds": self.seen_event_ids.snapshot(),
            "violationRecords": self.violation_records.snapshot(),
            "tagSlots": {
                "capacity": tag_summary["totalTags"],
                "current": tag_summary["usedTags"],
            },
        }
        ok = (
            self.mode != SimulationMode.LEGACY
            and not self.violation_records
            and not reconciliation
            and self.statistics.requests_unfinished == 0
        )
        return SimulationReport(
            mode=self.mode,
            scenario_name=self.scenario.name,
            seed=self.scenario.seed,
            policy={
                "fencing": self.policy.fencing,
                "reservedIsolation": self.policy.reserved_isolation,
                "reclaimTimedOutTag": self.policy.reclaim_timed_out_tag,
                "edfScheduling": self.policy.edf_scheduling,
                "idempotentCompletion": self.policy.idempotent_completion,
            },
            ok=ok,
            elapsed_ms=elapsed,
            statistics=self.statistics.as_dict(),
            latency=latency_summary(latencies),
            steady_latency=latency_summary(steady_latencies),
            iops_total=throughput_iops(
                self.statistics.requests_succeeded + self.statistics.requests_failed,
                elapsed,
            ),
            iops_steady=throughput_iops(steady_completions, steady_window),
            steady_window_ms=steady_window,
            tag_summary=tag_summary,
            devices=device_reports,
            completion_records=[record.to_dict() if hasattr(record, "to_dict") else record for record in self.completion_records],
            timeout_records=[record.to_dict() for record in self.timeout_records],
            writebacks=[record.to_dict() for record in self.writeback_records],
            violations=[violation.to_dict() for violation in self.violation_records],
            violation_count=self.violation_records.total_appended,
            reconciliation_errors=reconciliation,
            memory=memory,
        )


def run_simulation(
    scenario: Scenario,
    policy: PolicyConfig | None = None,
    limits: MemoryLimits | None = None,
    mode: str = SimulationMode.SAFE,
) -> SimulationReport:
    simulator = BlockTagSimulator(scenario, policy=policy, limits=limits, mode=mode)
    return simulator.run()
