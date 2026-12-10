from __future__ import annotations

import random
from dataclasses import dataclass
from typing import Any

from .errors import ScenarioError
from .model import Arrival, DeviceSpec, RequestClass


PRIMARY_DEVICE = "nvme0n1"
AUX_DEVICE = "nvme1n1"

CLASS_WEIGHTS: tuple[tuple[RequestClass, float], ...] = (
    (RequestClass.NORMAL, 0.58),
    (RequestClass.HIGH, 0.24),
    (RequestClass.METADATA, 0.09),
    (RequestClass.FLUSH, 0.09),
)

DEADLINE_SLACK_MS = {
    RequestClass.NORMAL: 500,
    RequestClass.HIGH: 250,
    RequestClass.METADATA: 100,
    RequestClass.FLUSH: 120,
}

SERVICE_RANGE_MS = {
    RequestClass.NORMAL: (8, 22),
    RequestClass.HIGH: (5, 14),
    RequestClass.METADATA: (2, 8),
    RequestClass.FLUSH: (1, 6),
}


@dataclass(frozen=True)
class WorkloadProfile:
    name: str
    duration_ms: int = 9000
    primary_rate_per_second: float = 240.0
    aux_rate_per_second: float = 80.0
    primary_fault_probability: float = 0.035
    measurement_start_ms: int = 1000
    measurement_end_ms: int = 9000


def performance_profile() -> WorkloadProfile:
    return WorkloadProfile(
        name="performance-baseline",
        primary_fault_probability=0.0,
    )


def chaos_profile() -> WorkloadProfile:
    return WorkloadProfile(
        name="mixed-priority-timeout-chaos",
        primary_fault_probability=0.006,
    )


@dataclass
class Scenario:
    name: str
    description: str
    seed: int
    devices: list[DeviceSpec]
    arrivals: list[Arrival]
    measurement_start_ms: int = 1000
    measurement_end_ms: int = 9000

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "description": self.description,
            "seed": self.seed,
            "measurementStartMs": self.measurement_start_ms,
            "measurementEndMs": self.measurement_end_ms,
            "devices": [
                {
                    "deviceId": device.device_id,
                    "queueCount": device.queue_count,
                    "tagsPerQueue": device.tags_per_queue,
                    "reservedTagsPerQueue": device.reserved_tags_per_queue,
                    "arrivalRatePerSecond": device.arrival_rate_per_second,
                    "faultProbability": device.fault_probability,
                }
                for device in self.devices
            ],
            "arrivals": [arrival.to_dict() for arrival in self.arrivals],
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "Scenario":
        devices = [
            DeviceSpec(
                device_id=str(item["deviceId"]),
                queue_count=int(item.get("queueCount", 4)),
                tags_per_queue=int(item.get("tagsPerQueue", 8)),
                reserved_tags_per_queue=int(item.get("reservedTagsPerQueue", 2)),
                arrival_rate_per_second=float(item.get("arrivalRatePerSecond", 0.0)),
                fault_probability=float(item.get("faultProbability", 0.0)),
            )
            for item in raw.get("devices", [])
        ]
        arrivals = []
        for item in raw.get("arrivals", []):
            timeout = item.get("timeoutAfterMs")
            late = item.get("lateDelayMs")
            arrivals.append(
                Arrival(
                    request_id=str(item["requestId"]),
                    at_ms=int(item["atMs"]),
                    device_id=str(item["deviceId"]),
                    queue_id=int(item["queueId"]),
                    request_class=RequestClass(str(item["requestClass"])),
                    sector=int(item.get("sector", 0)),
                    bytes_count=int(item.get("bytes", 4096)),
                    deadline_ms=int(item["deadlineMs"]),
                    service_ms=int(item["serviceMs"]),
                    timeout_after_ms=None if timeout is None else int(timeout),
                    late_delay_ms=None if late is None else int(late),
                )
            )
        return cls(
            name=str(raw.get("name", "imported-scenario")),
            description=str(raw.get("description", "")),
            seed=int(raw.get("seed", 0)),
            devices=devices,
            arrivals=arrivals,
            measurement_start_ms=int(raw.get("measurementStartMs", 0)),
            measurement_end_ms=int(raw.get("measurementEndMs", 0)),
        )


def _choose_class(rng: random.Random) -> RequestClass:
    roll = rng.random()
    cumulative = 0.0
    for request_class, weight in CLASS_WEIGHTS:
        cumulative += weight
        if roll <= cumulative:
            return request_class
    return RequestClass.NORMAL


def _uniform_times(count: int, duration_ms: int, rng: random.Random) -> list[int]:
    if count <= 0:
        return []
    interval = duration_ms / count
    times: list[int] = []
    for index in range(count):
        center = duration_ms * (index + 0.5) / count
        jitter = rng.uniform(-interval * 0.22, interval * 0.22)
        at_ms = int(round(center + jitter))
        times.append(max(0, min(duration_ms, at_ms)))
    return sorted(times)


def _service_ms(request_class: RequestClass, bytes_count: int, rng: random.Random) -> int:
    low, high = SERVICE_RANGE_MS[request_class]
    service = rng.randint(low, high)
    service += bytes_count // 65536
    return service


def build_mixed_workload(seed: int, profile: WorkloadProfile | None = None) -> Scenario:
    selected = profile or chaos_profile()
    rng = random.Random(seed)
    primary = DeviceSpec(
        device_id=PRIMARY_DEVICE,
        queue_count=4,
        tags_per_queue=8,
        reserved_tags_per_queue=2,
        arrival_rate_per_second=selected.primary_rate_per_second,
        fault_probability=selected.primary_fault_probability,
    )
    auxiliary = DeviceSpec(
        device_id=AUX_DEVICE,
        queue_count=2,
        tags_per_queue=16,
        reserved_tags_per_queue=2,
        arrival_rate_per_second=selected.aux_rate_per_second,
        fault_probability=0.0,
    )
    arrivals: list[Arrival] = []
    primary_count = int(round(selected.primary_rate_per_second * selected.duration_ms / 1000.0))
    primary_times = _uniform_times(primary_count, selected.duration_ms, rng)
    for index, at_ms in enumerate(primary_times):
        request_class = _choose_class(rng)
        bytes_count = rng.choice((4096, 8192, 16384, 65536, 131072))
        queue_id = rng.randrange(primary.queue_count)
        fault_roll = rng.random()
        timeout_after_ms: int | None = None
        late_delay_ms: int | None = None
        if fault_roll < primary.fault_probability:
            timeout_after_ms = rng.randint(18, 30)
            late_delay_ms = rng.randint(12, 55)
        arrivals.append(
            Arrival(
                request_id=f"req-{PRIMARY_DEVICE}-{index + 1:05d}",
                at_ms=at_ms,
                device_id=PRIMARY_DEVICE,
                queue_id=queue_id,
                request_class=request_class,
                sector=rng.randrange(0, 1 << 32) * 512,
                bytes_count=bytes_count,
                deadline_ms=at_ms + DEADLINE_SLACK_MS[request_class],
                service_ms=_service_ms(request_class, bytes_count, rng),
                timeout_after_ms=timeout_after_ms,
                late_delay_ms=late_delay_ms,
            )
        )

    aux_count = int(round(selected.aux_rate_per_second * selected.duration_ms / 1000.0))
    aux_times = _uniform_times(aux_count, selected.duration_ms, rng)
    for index, at_ms in enumerate(aux_times):
        request_class = _choose_class(rng)
        bytes_count = rng.choice((4096, 8192, 16384, 65536))
        arrivals.append(
            Arrival(
                request_id=f"req-{AUX_DEVICE}-{index + 1:05d}",
                at_ms=at_ms,
                device_id=AUX_DEVICE,
                queue_id=rng.randrange(auxiliary.queue_count),
                request_class=request_class,
                sector=rng.randrange(0, 1 << 32) * 512,
                bytes_count=bytes_count,
                deadline_ms=at_ms + DEADLINE_SLACK_MS[request_class],
                service_ms=_service_ms(request_class, bytes_count, rng),
            )
        )

    arrivals.sort(key=lambda item: (item.at_ms, item.request_id))
    return Scenario(
        name=selected.name,
        description="Low-depth multi-queue mixed workload with timeout requeue and late completions",
        seed=seed,
        devices=[primary, auxiliary],
        arrivals=arrivals,
        measurement_start_ms=selected.measurement_start_ms,
        measurement_end_ms=selected.measurement_end_ms,
    )


def build_incident_scenario() -> Scenario:
    primary = DeviceSpec(
        device_id=PRIMARY_DEVICE,
        queue_count=1,
        tags_per_queue=8,
        reserved_tags_per_queue=2,
    )
    auxiliary = DeviceSpec(
        device_id=AUX_DEVICE,
        queue_count=1,
        tags_per_queue=16,
        reserved_tags_per_queue=2,
    )
    arrivals: list[Arrival] = []
    for index in range(6):
        faulty = index < 4
        arrivals.append(
            Arrival(
                request_id=f"inc-normal-{index + 1}",
                at_ms=0,
                device_id=PRIMARY_DEVICE,
                queue_id=0,
                request_class=RequestClass.NORMAL,
                sector=index * 4096,
                bytes_count=4096,
                deadline_ms=2000,
                service_ms=300 if faulty else 500,
                timeout_after_ms=20 if faulty else None,
                late_delay_ms=800 if faulty else None,
            )
        )
    arrivals.append(
        Arrival(
            request_id="inc-flush-1",
            at_ms=40,
            device_id=PRIMARY_DEVICE,
            queue_id=0,
            request_class=RequestClass.FLUSH,
            sector=100000,
            bytes_count=512,
            deadline_ms=120,
            service_ms=3,
        )
    )
    arrivals.append(
        Arrival(
            request_id="inc-metadata-1",
            at_ms=42,
            device_id=PRIMARY_DEVICE,
            queue_id=0,
            request_class=RequestClass.METADATA,
            sector=200000,
            bytes_count=4096,
            deadline_ms=112,
            service_ms=4,
        )
    )
    for index in range(2):
        arrivals.append(
            Arrival(
                request_id=f"aux-normal-{index + 1}",
                at_ms=0,
                device_id=AUX_DEVICE,
                queue_id=0,
                request_class=RequestClass.NORMAL,
                sector=index * 4096,
                bytes_count=4096,
                deadline_ms=500,
                service_ms=10,
            )
        )
    return Scenario(
        name="tag-exhaustion-reserved-starvation",
        description="Deterministic timeout requeue, stale completion and reserved-tag starvation",
        seed=79728,
        devices=[primary, auxiliary],
        arrivals=arrivals,
        measurement_start_ms=0,
        measurement_end_ms=1000,
    )


def scenario_device_map(scenario: Scenario) -> dict[str, DeviceSpec]:
    devices = {device.device_id: device for device in scenario.devices}
    if len(devices) != len(scenario.devices):
        raise ScenarioError("device ids must be unique")
    for arrival in scenario.arrivals:
        if arrival.device_id not in devices:
            raise ScenarioError(f"unknown device in arrival: {arrival.device_id}")
        spec = devices[arrival.device_id]
        if not 0 <= arrival.queue_id < spec.queue_count:
            raise ScenarioError(f"queue id out of range: {arrival.device_id}:{arrival.queue_id}")
        if arrival.deadline_ms < arrival.at_ms:
            raise ScenarioError(f"deadline precedes arrival: {arrival.request_id}")
    return devices
