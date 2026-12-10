from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Sequence

from . import __version__
from .acceptance import DEFAULT_SEEDS, main as acceptance_main, run_acceptance
from .engine import PolicyConfig, SimulationMode, run_simulation
from .scenario import (
    Scenario,
    build_incident_scenario,
    build_mixed_workload,
    chaos_profile,
    performance_profile,
)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m block_io_tag_validator",
        description="Deterministic block multi-queue tag exhaustion validator",
    )
    parser.add_argument("--version", action="version", version=f"block-io-tag-validator {__version__}")
    subparsers = parser.add_subparsers(dest="command")

    subparsers.add_parser("demo", help="Run the deterministic incident and mixed workload")

    run_parser = subparsers.add_parser("run", help="Run a built-in or JSON scenario")
    run_parser.add_argument("--scenario", help="Path to a scenario JSON file")
    run_parser.add_argument(
        "--profile",
        choices=("chaos", "performance", "incident"),
        default="chaos",
    )
    run_parser.add_argument("--seed", type=int, default=7)
    run_parser.add_argument(
        "--mode",
        choices=(SimulationMode.SAFE, SimulationMode.BASELINE, SimulationMode.LEGACY),
        default=SimulationMode.SAFE,
    )
    run_parser.add_argument("--json", action="store_true", help="Print the full report as JSON")
    run_parser.add_argument("--output", help="Write the full report JSON to this path")

    acceptance_parser = subparsers.add_parser("acceptance", help="Run the acceptance matrix")
    acceptance_parser.add_argument("--seeds", default=",".join(map(str, DEFAULT_SEEDS)))
    acceptance_parser.add_argument("--output", default="artifacts/acceptance-summary.json")
    acceptance_parser.add_argument("--strict", action="store_true")
    return parser


def _load_scenario(args: argparse.Namespace) -> Scenario:
    if args.scenario:
        raw = json.loads(Path(args.scenario).read_text(encoding="utf-8"))
        return Scenario.from_dict(raw)
    if args.profile == "incident":
        return build_incident_scenario()
    if args.profile == "performance":
        return build_mixed_workload(args.seed, performance_profile())
    return build_mixed_workload(args.seed, chaos_profile())


def _policy_for_mode(mode: str) -> PolicyConfig:
    if mode == SimulationMode.LEGACY:
        return PolicyConfig.legacy()
    return PolicyConfig.safe()


def _print_run_summary(report: dict) -> None:
    stats = report["statistics"]
    print(f"scenario={report['scenarioName']} mode={report['mode']} ok={report['ok']}")
    print(
        f"requests={stats['submitted']} completed="
        f"{stats['requests_succeeded'] + stats['requests_failed']} unfinished={stats['requests_unfinished']}"
    )
    print(
        f"attempts={stats['dispatch_attempts']} timeouts={stats['timeouts']} requeues={stats['timeout_requeues']} "
        f"completionEvents={stats['completion_events_received']} stale={stats['completion_stale']} "
        f"duplicate={stats['completion_duplicate']} writebacks={stats['writeback_applications']}"
    )
    print(
        f"tags={report['tagSummary']['usedTags']}/{report['tagSummary']['totalTags']} "
        f"reservedUsed={report['tagSummary']['reservedUsed']}/{report['tagSummary']['reservedCapacity']} "
        f"normalReserved={stats['normal_reserved_allocations']}"
    )
    print(
        f"iopsSteady={report['iopsSteady']} p99SteadyMs={report['steadyLatency'].get('p99Ms')} "
        f"criticalDeadlineMisses={stats['critical_deadline_misses']}"
    )
    if report["reconciliationErrors"]:
        print("reconciliation_errors:")
        for error in report["reconciliationErrors"]:
            print(f"  {error}")
    if report["violations"]:
        print(f"violations={report['violationCount']}")
        for violation in report["violations"][:20]:
            print(f"  {violation['code']} {violation['requestId'] or ''} {violation['message']}")


def _run_demo() -> int:
    incident = build_incident_scenario()
    safe_incident = run_simulation(incident, PolicyConfig.safe(), mode=SimulationMode.SAFE)
    legacy_incident = run_simulation(incident, PolicyConfig.legacy(), mode=SimulationMode.LEGACY)
    mixed = build_mixed_workload(7, chaos_profile())
    safe_mixed = run_simulation(mixed, PolicyConfig.safe(), mode=SimulationMode.SAFE)
    print("== deterministic incident: safe policy ==")
    _print_run_summary(safe_incident.to_dict())
    print("\n== deterministic incident: legacy policy ==")
    _print_run_summary(legacy_incident.to_dict())
    print("\n== mixed priority chaos seed 7: safe policy ==")
    _print_run_summary(safe_mixed.to_dict())
    return 0 if safe_incident.ok and safe_mixed.ok else 1


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.command is None:
        return acceptance_main([])
    if args.command == "demo":
        return _run_demo()
    if args.command == "acceptance":
        seeds = [int(item) for item in args.seeds.split(",") if item.strip()]
        report = run_acceptance(seeds=seeds, output_path=args.output, strict=args.strict)
        summary = report["summary"]
        print(
            f"acceptance ok={report['ok']} checks={summary['passedChecks']}/{summary['totalChecks']} "
            f"worst_iops_ratio={summary['worstIopsRatio']} worst_p99_ratio={summary['worstP99Ratio']}"
        )
        for group in [report["incident"], *report["seedResults"]]:
            label = "incident" if "safe" in group else f"seed-{group['seed']}"
            failed = [check for check in group["checks"] if not check["passed"]]
            print(f"{label}: {len(group['checks']) - len(failed)}/{len(group['checks'])} passed")
            for check in failed:
                print(f"  FAIL {check['id']}: {check['name']}")
        if args.output:
            print(f"report written to {args.output}")
        return 0 if report["ok"] else 1
    scenario = _load_scenario(args)
    report = run_simulation(
        scenario,
        policy=_policy_for_mode(args.mode),
        mode=args.mode,
    ).to_dict()
    if args.output:
        output_path = Path(args.output)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        _print_run_summary(report)
    return 0 if report["ok"] or args.mode == SimulationMode.LEGACY else 1
