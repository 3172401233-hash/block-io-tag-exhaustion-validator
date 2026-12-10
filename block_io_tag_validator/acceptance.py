from __future__ import annotations

import argparse
import json
from dataclasses import replace
from pathlib import Path
from typing import Any, Sequence

from .engine import BlockTagSimulator, PolicyConfig, SimulationReport
from .model import CheckResult, MemoryLimits, RequestClass
from .scenario import (
    AUX_DEVICE,
    PRIMARY_DEVICE,
    build_incident_scenario,
    build_mixed_workload,
    chaos_profile,
)

DEFAULT_SEEDS = (7, 42, 101, 20261210)
IOPS_RATIO_LIMIT = 0.75
P99_RATIO_LIMIT = 1.15


def _check(
    check_id: str,
    name: str,
    passed: bool,
    details: dict[str, Any] | None = None,
) -> CheckResult:
    return CheckResult(check_id=check_id, name=name, passed=bool(passed), details=details or {})


def _run_keeping_simulator(
    scenario: Any,
    policy: PolicyConfig,
    mode: str,
    limits: MemoryLimits | None = None,
) -> tuple[SimulationReport, BlockTagSimulator]:
    simulator = BlockTagSimulator(scenario, policy=policy, limits=limits, mode=mode)
    report = simulator.run()
    return report, simulator


def _healthy_copy(scenario: Any) -> Any:
    return replace(
        scenario,
        name="healthy-baseline",
        arrivals=[
            replace(arrival, timeout_after_ms=None, late_delay_ms=None)
            for arrival in scenario.arrivals
        ],
    )


def _memory_checks(report: SimulationReport) -> list[CheckResult]:
    memory = report.memory
    checks: list[CheckResult] = []
    for key, snapshot in memory.items():
        if key == "tagSlots":
            passed = snapshot["current"] <= snapshot["capacity"]
            checks.append(
                _check(
                    f"memory-{key}",
                    f"{key} stays within its fixed bound",
                    passed,
                    snapshot,
                )
            )
        elif isinstance(snapshot, dict) and "capacity" in snapshot and "current" in snapshot:
            passed = snapshot["current"] <= snapshot["capacity"]
            checks.append(
                _check(
                    f"memory-{key}",
                    f"{key} stays within its bounded store",
                    passed,
                    snapshot,
                )
            )
    return checks


def _incident_checks() -> tuple[list[CheckResult], dict[str, Any]]:
    scenario = build_incident_scenario()
    safe, safe_sim = _run_keeping_simulator(scenario, PolicyConfig.safe(), "safe")
    legacy, _legacy_sim = _run_keeping_simulator(scenario, PolicyConfig.legacy(), "legacy")
    safe_stats = safe.statistics
    legacy_stats = legacy.statistics
    safe_critical = [
        request
        for request in safe_sim.requests.values()
        if request.request_class in {RequestClass.FLUSH, RequestClass.METADATA}
    ]
    critical_on_time = all(
        request.completed_at_ms is not None
        and request.completed_at_ms <= request.arrival.deadline_ms
        and not request.deadline_missed
        for request in safe_critical
    )
    checks = [
        _check(
            "incident-safe-completion-once",
            "Deterministic incident gives every request exactly one writeback",
            safe_stats["writeback_applications"] == safe_stats["submitted"]
            and all(request.writeback_count == 1 for request in safe_sim.requests.values()),
            {
                "submitted": safe_stats["submitted"],
                "writebackApplications": safe_stats["writeback_applications"],
                "maxWritebackCount": max(
                    request.writeback_count for request in safe_sim.requests.values()
                ),
            },
        ),
        _check(
            "incident-stale-events-fenced",
            "Four late old-generation completions are rejected",
            safe_stats["completion_stale"] == 4
            and safe_stats["completion_accepted"] == safe_stats["submitted"]
            and not any(violation["code"] == "stale-completion-applied" for violation in safe.violations),
            {"staleCompletions": safe_stats["completion_stale"]},
        ),
        _check(
            "incident-reserved-tags-isolated",
            "Normal traffic never allocates deterministic incident reserved tags",
            safe_stats["normal_reserved_allocations"] == 0
            and safe_stats["critical_deadline_misses"] == 0,
            {
                "normalReservedAllocations": safe_stats["normal_reserved_allocations"],
                "criticalDeadlineMisses": safe_stats["critical_deadline_misses"],
            },
        ),
        _check(
            "incident-critical-deadlines",
            "Flush and metadata complete before their deadlines",
            critical_on_time and len(safe_critical) == 2,
            {
                "critical": [
                    {
                        "requestId": request.request_id,
                        "deadlineMs": request.arrival.deadline_ms,
                        "completedAtMs": request.completed_at_ms,
                        "latencyMs": request.latency_ms,
                    }
                    for request in safe_critical
                ]
            },
        ),
        _check(
            "incident-legacy-reproduces-failure",
            "Legacy policy reproduces reserved starvation and duplicate writeback",
            legacy_stats["critical_deadline_misses"] == 2
            and legacy_stats["normal_reserved_allocations"] >= 2
            and legacy_stats["writeback_applications"] > legacy_stats["submitted"]
            and any(violation["code"] == "duplicate-writeback" for violation in legacy.violations),
            {
                "criticalDeadlineMisses": legacy_stats["critical_deadline_misses"],
                "normalReservedAllocations": legacy_stats["normal_reserved_allocations"],
                "writebackApplications": legacy_stats["writeback_applications"],
                "submitted": legacy_stats["submitted"],
                "violationCodes": sorted({item["code"] for item in legacy.violations}),
            },
        ),
        *_memory_checks(safe),
    ]
    details = {
        "safe": safe.to_dict(),
        "legacy": {
            "ok": legacy.ok,
            "statistics": legacy.statistics,
            "violations": legacy.violations,
            "tagSummary": legacy.tag_summary,
        },
    }
    return checks, details


def _seed_checks(seed: int) -> tuple[list[CheckResult], dict[str, Any]]:
    chaos = build_mixed_workload(seed, chaos_profile())
    healthy = _healthy_copy(chaos)
    baseline, _baseline_sim = _run_keeping_simulator(healthy, PolicyConfig.safe(), "baseline")
    safe, safe_sim = _run_keeping_simulator(chaos, PolicyConfig.safe(), "safe")
    legacy, _legacy_sim = _run_keeping_simulator(chaos, PolicyConfig.legacy(), "legacy")
    safe_stats = safe.statistics
    baseline_p99 = baseline.steady_latency.get("p99Ms")
    safe_p99 = safe.steady_latency.get("p99Ms")
    iops_ratio = (
        round(safe.iops_steady / baseline.iops_steady, 6)
        if baseline.iops_steady > 0
        else None
    )
    p99_ratio = (
        round(safe_p99 / baseline_p99, 6)
        if isinstance(baseline_p99, (int, float)) and baseline_p99 > 0 and safe_p99 is not None
        else None
    )
    aux_requests = [
        request
        for request in safe_sim.requests.values()
        if request.device_id == AUX_DEVICE
    ]
    aux_healthy = all(
        request.state.value in {"succeeded", "failed"}
        and not request.deadline_missed
        and request.writeback_count == 1
        for request in aux_requests
    )
    primary_requests = [
        request
        for request in safe_sim.requests.values()
        if request.device_id == PRIMARY_DEVICE
        and request.request_class in {RequestClass.FLUSH, RequestClass.METADATA}
    ]
    primary_critical_on_time = all(
        request.completed_at_ms is not None
        and request.completed_at_ms <= request.arrival.deadline_ms
        for request in primary_requests
    )
    multiple = [
        request.request_id
        for request in safe_sim.requests.values()
        if request.writeback_count != 1
    ]
    checks = [
        _check(
            f"seed-{seed}-completion-once",
            "All mixed-workload requests have exactly one writeback",
            not multiple
            and safe_stats["writeback_applications"] == safe_stats["submitted"]
            and safe_stats["requests_unfinished"] == 0,
            {
                "submitted": safe_stats["submitted"],
                "writebackApplications": safe_stats["writeback_applications"],
                "multipleWritebackRequests": multiple[:20],
            },
        ),
        _check(
            f"seed-{seed}-timeout-fencing",
            "Timeout requeue does not apply old completions",
            safe_stats["completion_stale"] == safe_stats["timeouts"]
            and safe_stats["completion_events_received"]
            == safe_stats["completion_accepted"]
            + safe_stats["completion_stale"]
            + safe_stats["completion_duplicate"]
            + safe_stats["completion_unknown"]
            + safe_stats["completion_invalid"],
            {
                "timeouts": safe_stats["timeouts"],
                "staleCompletions": safe_stats["completion_stale"],
                "completionEvents": safe_stats["completion_events_received"],
            },
        ),
        _check(
            f"seed-{seed}-reserved-protection",
            "Reserved tags remain unavailable to normal and high-priority traffic",
            safe_stats["normal_reserved_allocations"] == 0
            and not any(
                violation["code"] == "reserved-tag-used-by-normal"
                for violation in safe.violations
            ),
            {
                "normalReservedAllocations": safe_stats["normal_reserved_allocations"],
                "maxReservedUsed": safe_stats["max_reserved_used"],
                "reservedCapacity": safe.tag_summary["reservedCapacity"],
            },
        ),
        _check(
            f"seed-{seed}-critical-deadlines",
            "All primary flush and metadata requests meet deadlines",
            safe_stats["critical_deadline_misses"] == 0 and primary_critical_on_time,
            {
                "criticalRequests": len(primary_requests),
                "criticalDeadlineMisses": safe_stats["critical_deadline_misses"],
            },
        ),
        _check(
            f"seed-{seed}-iops-target",
            f"Sustained IOPS is at least {int(IOPS_RATIO_LIMIT * 100)}% of baseline",
            iops_ratio is not None and iops_ratio >= IOPS_RATIO_LIMIT,
            {
                "baselineIopsSteady": baseline.iops_steady,
                "safeIopsSteady": safe.iops_steady,
                "ratio": iops_ratio,
                "limit": IOPS_RATIO_LIMIT,
            },
        ),
        _check(
            f"seed-{seed}-p99-target",
            f"P99 latency increase is at most {int(P99_RATIO_LIMIT * 100 - 100)}%",
            p99_ratio is not None and p99_ratio <= P99_RATIO_LIMIT,
            {
                "baselineP99Ms": baseline_p99,
                "safeP99Ms": safe_p99,
                "ratio": p99_ratio,
                "limit": P99_RATIO_LIMIT,
            },
        ),
        _check(
            f"seed-{seed}-statistics-reconcile",
            "Tag, request, timeout and completion counters reconcile",
            not safe.reconciliation_errors,
            {"errors": safe.reconciliation_errors, "statistics": safe_stats},
        ),
        _check(
            f"seed-{seed}-unaffected-device",
            "The unrelated device completes its own mixed workload normally",
            aux_healthy
            and next(
                device for device in safe.devices if device["deviceId"] == AUX_DEVICE
            )["counters"]["deadline_misses"]
            == 0,
            {
                "auxRequests": len(aux_requests),
                "auxDevice": next(
                    device for device in safe.devices if device["deviceId"] == AUX_DEVICE
                ),
            },
        ),
        _check(
            f"seed-{seed}-legacy-negative-control",
            "Legacy policy produces observable duplicate writebacks",
            legacy.violation_count > 0
            and legacy.statistics["writeback_applications"] > legacy.statistics["submitted"],
            {
                "violationCount": legacy.violation_count,
                "writebackApplications": legacy.statistics["writeback_applications"],
                "submitted": legacy.statistics["submitted"],
                "codes": sorted({item["code"] for item in legacy.violations}),
            },
        ),
        *_memory_checks(safe),
    ]
    details = {
        "seed": seed,
        "baseline": baseline.to_dict(),
        "safe": safe.to_dict(),
        "legacy": {
            "ok": legacy.ok,
            "statistics": legacy.statistics,
            "violationCount": legacy.violation_count,
            "violations": legacy.violations,
        },
        "ratios": {"iops": iops_ratio, "p99": p99_ratio},
    }
    return checks, details


def run_acceptance(
    seeds: Sequence[int] = DEFAULT_SEEDS,
    output_path: str | Path | None = None,
    strict: bool = False,
) -> dict[str, Any]:
    seed_list = tuple(int(seed) for seed in seeds)
    incident_checks, incident_details = _incident_checks()
    seed_results: list[dict[str, Any]] = []
    all_checks = list(incident_checks)
    iops_ratios: list[float] = []
    p99_ratios: list[float] = []
    for seed in seed_list:
        checks, details = _seed_checks(seed)
        all_checks.extend(checks)
        seed_results.append(
            {
                "seed": seed,
                "checks": [check.to_dict() for check in checks],
                "ratios": details["ratios"],
            }
        )
        if details["ratios"]["iops"] is not None:
            iops_ratios.append(details["ratios"]["iops"])
        if details["ratios"]["p99"] is not None:
            p99_ratios.append(details["ratios"]["p99"])
    passed = sum(1 for check in all_checks if check.passed)
    report = {
        "ok": passed == len(all_checks),
        "strict": strict,
        "thresholds": {
            "iopsRatioMinimum": IOPS_RATIO_LIMIT,
            "p99RatioMaximum": P99_RATIO_LIMIT,
        },
        "seeds": list(seed_list),
        "summary": {
            "totalChecks": len(all_checks),
            "passedChecks": passed,
            "failedChecks": len(all_checks) - passed,
            "worstIopsRatio": min(iops_ratios) if iops_ratios else None,
            "worstP99Ratio": max(p99_ratios) if p99_ratios else None,
        },
        "incident": {
            "checks": [check.to_dict() for check in incident_checks],
            "safe": incident_details["safe"],
            "legacy": incident_details["legacy"],
        },
        "seedResults": seed_results,
        "checks": [check.to_dict() for check in all_checks],
    }
    if output_path is not None:
        path = Path(output_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False), encoding="utf-8")
    return report


def print_acceptance_summary(report: dict[str, Any]) -> None:
    summary = report["summary"]
    print(f"acceptance ok={report['ok']} checks={summary['passedChecks']}/{summary['totalChecks']}")
    print(
        f"worst_iops_ratio={summary['worstIopsRatio']} "
        f"worst_p99_ratio={summary['worstP99Ratio']}"
    )
    for group in [report["incident"], *report["seedResults"]]:
        if "checks" not in group:
            continue
        label = "incident" if "safe" in group else f"seed-{group['seed']}"
        failed = [check for check in group["checks"] if not check["passed"]]
        print(f"{label}: {len(group['checks']) - len(failed)}/{len(group['checks'])} passed")
        for check in failed:
            print(f"  FAIL {check['id']}: {check['name']}")
            print(f"    details={json.dumps(check['details'], ensure_ascii=False)[:1200]}")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Block I/O tag exhaustion acceptance validator")
    parser.add_argument("--seeds", default=",".join(map(str, DEFAULT_SEEDS)))
    parser.add_argument("--output", default="artifacts/acceptance-summary.json")
    parser.add_argument("--strict", action="store_true")
    args = parser.parse_args(argv)
    seeds = [int(item) for item in args.seeds.split(",") if item.strip()]
    report = run_acceptance(seeds=seeds, output_path=args.output, strict=args.strict)
    print_acceptance_summary(report)
    if not report["ok"] or args.strict and not report["ok"]:
        return 1
    return 0
