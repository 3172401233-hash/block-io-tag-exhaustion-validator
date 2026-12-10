import unittest
from dataclasses import replace

from block_io_tag_validator.engine import BlockTagSimulator, PolicyConfig, run_simulation
from block_io_tag_validator.model import (
    Arrival,
    CompletionEvent,
    CompletionStatus,
    DeviceSpec,
    MemoryLimits,
    RequestClass,
)
from block_io_tag_validator.scenario import Scenario, build_incident_scenario


class IncidentStateMachineTests(unittest.TestCase):
    def setUp(self) -> None:
        self.scenario = build_incident_scenario()

    def test_safe_policy_has_one_valid_completion_per_request(self) -> None:
        simulator = BlockTagSimulator(self.scenario, PolicyConfig.safe())
        report = simulator.run()
        stats = report.statistics

        self.assertTrue(report.ok)
        self.assertEqual(stats["submitted"], 10)
        self.assertEqual(stats["writeback_applications"], 10)
        self.assertEqual(stats["requests_succeeded"] + stats["requests_failed"], 10)
        self.assertEqual(stats["requests_unfinished"], 0)
        self.assertEqual(stats["max_tag_used"], 8)
        self.assertEqual(stats["max_reserved_used"], 2)
        self.assertTrue(all(request.writeback_count == 1 for request in simulator.requests.values()))
        self.assertTrue(
            all(request.state.value in {"succeeded", "failed"} for request in simulator.requests.values())
        )
        self.assertEqual(report.reconciliation_errors, [])

    def test_timeout_requeue_fences_old_completions(self) -> None:
        report = run_simulation(self.scenario, PolicyConfig.safe(), mode="safe")
        stats = report.statistics

        self.assertEqual(stats["timeouts"], 4)
        self.assertEqual(stats["timeout_requeues"], 4)
        self.assertEqual(stats["completion_events_received"], 14)
        self.assertEqual(stats["completion_accepted"], 10)
        self.assertEqual(stats["completion_stale"], 4)
        self.assertEqual(stats["completion_duplicate"], 0)
        self.assertEqual(len(report.writebacks), 10)

    def test_reserved_tags_remain_for_critical_requests(self) -> None:
        simulator = BlockTagSimulator(self.scenario, PolicyConfig.safe())
        report = simulator.run()
        stats = report.statistics

        self.assertEqual(stats["normal_reserved_allocations"], 0)
        self.assertEqual(stats["critical_deadline_misses"], 0)
        critical = [
            request
            for request in simulator.requests.values()
            if request.request_class in {RequestClass.FLUSH, RequestClass.METADATA}
        ]
        self.assertEqual(
            {request.request_id for request in critical},
            {"inc-flush-1", "inc-metadata-1"},
        )
        for request in critical:
            self.assertIsNotNone(request.completed_at_ms)
            self.assertLessEqual(request.completed_at_ms, request.arrival.deadline_ms)
        self.assertEqual(report.tag_summary["usedTags"], 0)

    def test_legacy_policy_reproduces_duplicates_and_starvation(self) -> None:
        report = run_simulation(self.scenario, PolicyConfig.legacy(), mode="legacy")
        stats = report.statistics
        codes = {violation["code"] for violation in report.violations}

        self.assertFalse(report.ok)
        self.assertEqual(stats["normal_reserved_allocations"], 4)
        self.assertEqual(stats["critical_deadline_misses"], 2)
        self.assertGreater(stats["writeback_applications"], stats["submitted"])
        self.assertIn("duplicate-writeback", codes)
        self.assertIn("stale-completion-applied", codes)
        self.assertIn("deadline-missed", codes)

    def test_bounded_records_keep_counters_accurate(self) -> None:
        limits = MemoryLimits(
            max_tracked_requests=10,
            max_completion_records=2,
            max_timeout_records=1,
            max_event_records=3,
            max_tombstones=2,
        )
        report = run_simulation(self.scenario, PolicyConfig.safe(), limits=limits, mode="safe")

        self.assertTrue(report.ok)
        self.assertLessEqual(len(report.completion_records), 2)
        self.assertLessEqual(len(report.timeout_records), 1)
        self.assertLessEqual(len(report.writebacks), 2)
        self.assertEqual(report.statistics["completion_events_received"], 14)
        self.assertEqual(report.statistics["writeback_applications"], 10)
        memory = report.memory
        self.assertLessEqual(
            memory["completionRecords"]["current"],
            memory["completionRecords"]["capacity"],
        )
        self.assertLessEqual(
            memory["timeoutRecords"]["current"],
            memory["timeoutRecords"]["capacity"],
        )
        self.assertEqual(memory["requestRegistry"]["current"], 10)


class DuplicateCompletionTests(unittest.TestCase):
    def test_repeated_current_completion_does_not_write_back_twice(self) -> None:
        device = DeviceSpec(device_id="d0", queue_count=1, tags_per_queue=4, reserved_tags_per_queue=1)
        arrival = Arrival(
            request_id="single-1",
            at_ms=0,
            device_id="d0",
            queue_id=0,
            request_class=RequestClass.NORMAL,
            sector=0,
            bytes_count=4096,
            deadline_ms=100,
            service_ms=5,
        )
        scenario = Scenario(
            name="small",
            description="single request",
            seed=1,
            devices=[device],
            arrivals=[arrival],
            measurement_start_ms=0,
            measurement_end_ms=100,
        )
        simulator = BlockTagSimulator(scenario, PolicyConfig.safe())
        report = simulator.run()
        self.assertEqual(report.statistics["completion_accepted"], 1)

        first = report.writebacks[0]
        exact = CompletionEvent(
            event_id=first["completionId"],
            at_ms=first["atMs"],
            device_id=first["deviceId"],
            queue_id=first["queueId"],
            request_id=first["requestId"],
            tag=first["tag"],
            attempt_no=first["attemptNo"],
            generation=first["generation"],
            status=CompletionStatus(first["status"]),
        )
        simulator._handle_completion(exact)
        self.assertEqual(simulator.statistics.completion_duplicate, 1)
        self.assertEqual(simulator.requests["single-1"].writeback_count, 1)

        repeated_new_event = replace(exact, event_id="duplicate-event-2", at_ms=first["atMs"] + 1)
        simulator._handle_completion(repeated_new_event)
        self.assertEqual(simulator.statistics.completion_duplicate, 2)
        self.assertEqual(simulator.requests["single-1"].writeback_count, 1)
        self.assertEqual(simulator.statistics.writeback_applications, 1)
