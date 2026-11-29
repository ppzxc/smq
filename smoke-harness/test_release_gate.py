import unittest
import json
import contextlib
import io
import tempfile
from unittest.mock import patch
from pathlib import Path
from datetime import datetime, timedelta, timezone

import release_gate


REVISION = "a" * 40


class ReleaseGateTest(unittest.TestCase):
    def test_secret_scan_allowlist_is_an_allowed_post_measurement_change(self):
        self.assertTrue(release_gate.result_path_allowed(".gitleaksignore"))

    def test_baseline_cli_can_accept_a_valid_external_reference_revision(self):
        report = make_report()
        with tempfile.TemporaryDirectory() as temporary:
            report_path = Path(temporary) / "reference.json"
            baseline_path = Path(temporary) / "baseline.json"
            report_path.write_text(json.dumps(report), encoding="utf-8")
            with patch.object(release_gate, "verify_current_host") as verify_host:
                with contextlib.redirect_stdout(io.StringIO()):
                    result = release_gate.main(
                        [
                            "baseline",
                            "--report",
                            str(report_path),
                            "--output",
                            str(baseline_path),
                            "--reference-kind",
                            "green-main",
                            "--reference-ref",
                            REVISION,
                            "--allow-external-revision",
                        ]
                    )

            self.assertEqual(0, result)
            verify_host.assert_called_once_with(report, verify_git_revision=False)
            baseline = release_gate.load_json(baseline_path)
            self.assertEqual("green-main", baseline["referenceKind"])
            self.assertEqual(REVISION, baseline["sourceRevision"])

    def test_timestamp_parser_accepts_java_nanosecond_precision(self):
        timestamp = release_gate.parse_timestamp("2026-11-28T10:55:30.716066426+00:00")

        self.assertEqual(datetime(2026, 11, 28, 10, 55, 30, 716066, timezone.utc), timestamp)

    def test_baseline_keeps_each_sample_and_reports_matching_results(self):
        report = make_report()

        baseline = release_gate.build_baseline(report, captured_at="2026-11-28T00:00:00Z")
        result = release_gate.check_report(report, baseline, expected_revision=REVISION)

        self.assertEqual([], result.failures)
        self.assertEqual("provisional", baseline["approvalStatus"])
        self.assertEqual("report-only", baseline["gateMode"])
        self.assertEqual("unverified", baseline["referenceKind"])
        self.assertTrue(any("baseline source is not an approved release" in item for item in result.advisories))
        reference = baseline["references"]["PROCESS_CRASH/DEFAULT/EMPTY"]
        self.assertEqual(10_200.0, reference["publishMedianMessagesPerSecond"])
        self.assertEqual(
            [
                {"repeat": 1, "messagesPerSecond": 10_100},
                {"repeat": 2, "messagesPerSecond": 10_200},
                {"repeat": 3, "messagesPerSecond": 10_300},
            ],
            reference["publishSamples"],
        )

    def test_baseline_can_record_a_provisional_depth_ratio_below_the_mapped_floor(self):
        report = make_report()
        for sample in report["results"]:
            if sample["preloadedMessages"] > 0:
                sample["settleThroughputMessagesPerSecond"] = 1.0

        baseline = release_gate.build_baseline(report)

        ratios = [
            row["settleThroughputRatio"]
            for row in baseline["depthRatios"]
            if row["durability"] == "PROCESS_CRASH" and row["queueKind"] == "DEFAULT"
        ]
        self.assertLess(ratios[0], 0.7)

    def test_zero_throughput_is_a_measured_value_not_a_missing_sample(self):
        report = make_report()
        sample = next(
            row
            for row in report["results"]
            if row["durability"] == "PROCESS_CRASH"
            and row["queueKind"] == "LEASED_HEAD"
            and row["preloadedMessages"] == 1_000_000
            and row["repeat"] == 2
        )
        sample["publishThroughputMessagesPerSecond"] = 0.0
        sample["settleThroughputMessagesPerSecond"] = 0.0

        baseline = release_gate.build_baseline(report)

        reference = baseline["references"]["PROCESS_CRASH/LEASED_HEAD/BACKLOG"]
        self.assertEqual(0.0, reference["publishSamples"][1]["messagesPerSecond"])

    def test_zero_median_throughput_remains_report_only_in_the_release_gate(self):
        report = make_report()
        for sample in report["results"]:
            if (
                sample["durability"] == "PROCESS_CRASH"
                and sample["queueKind"] == "DEFAULT"
                and sample["preloadedMessages"] == 0
            ):
                sample["publishThroughputMessagesPerSecond"] = 0.0
                sample["settleThroughputMessagesPerSecond"] = 0.0
        baseline = release_gate.build_baseline(report)

        result = release_gate.check_report(report, baseline, expected_revision=REVISION)

        self.assertEqual([], result.failures)
        self.assertTrue(any("baseline median throughput is zero" in item for item in result.advisories))

    def test_backlog_latency_can_be_unavailable_while_empty_latency_remains_gated(self):
        report = make_report()

        baseline = release_gate.build_baseline(report, captured_at="2026-11-28T00:00:00Z")
        result = release_gate.check_report(report, baseline, expected_revision=REVISION)

        self.assertEqual(
            [],
            result.failures,
            "backlog latency is undefined until consumers reach messages published during measurement",
        )
        self.assertIsNone(
            baseline["references"]["PROCESS_CRASH/DEFAULT/BACKLOG"]["deliveryLatencyP99MedianNanos"]
        )
        self.assertTrue(
            any(
                "provisional threshold met for delivery p99 latency PROCESS_CRASH/DEFAULT/EMPTY" in info
                for info in result.advisories
            )
        )

    def test_gate_rejects_an_incorrect_backlog_depth(self):
        report = make_report()
        next(row for row in report["results"] if row["preloadedMessages"] > 0)["preloadedMessages"] = 999

        with self.assertRaisesRegex(ValueError, "backlog sample depth must be 1000000"):
            release_gate.build_baseline(report, captured_at="2026-11-28T00:00:00Z")

    def test_empty_queue_sample_requires_delivery_latency(self):
        report = make_report()
        next(row for row in report["results"] if row["preloadedMessages"] == 0)["deliveryLatencyP99Nanos"] = None

        with self.assertRaisesRegex(ValueError, "invalid deliveryLatencyP99Nanos for an empty queue"):
            release_gate.build_baseline(report, captured_at="2026-11-28T00:00:00Z")

    def test_gate_rejects_missing_required_repeat(self):
        report = make_report()
        del report["results"][-1]
        baseline = release_gate.build_baseline(make_report(), captured_at="2026-11-28T00:00:00Z")

        result = release_gate.check_report(report, baseline, expected_revision=REVISION)

        self.assertTrue(any("missing required sample" in failure for failure in result.failures))

    def test_provisional_threshold_miss_is_reported_without_failing_the_gate(self):
        report = make_report()
        baseline = release_gate.build_baseline(report, captured_at="2026-11-28T00:00:00Z")
        for sample in report["results"]:
            if (
                sample["durability"] == "PROCESS_CRASH"
                and sample["queueKind"] == "DEFAULT"
                and sample["preloadedMessages"] == 0
            ):
                sample["publishThroughputMessagesPerSecond"] = 1.0

        result = release_gate.check_report(report, baseline, expected_revision=REVISION)

        self.assertEqual([], result.failures)
        self.assertTrue(any("provisional" in item and "publish throughput" in item for item in result.advisories))

    def test_baseline_rejects_non_designated_host(self):
        report = make_report()
        report["environment"]["host"] = "other-host"

        with self.assertRaisesRegex(ValueError, "designated host"):
            release_gate.build_baseline(report, captured_at="2026-11-28T00:00:00Z")

    def test_aggregator_combines_isolated_process_reports_and_requires_complete_coverage(self):
        with tempfile.TemporaryDirectory() as temporary:
            report_dir = Path(temporary)
            write_isolated_reports(report_dir)

            aggregate = release_gate.aggregate_reports(report_dir)

            self.assertEqual(48, len(aggregate["results"]))
            self.assertEqual(24, len(aggregate["depthRatios"]))
            self.assertEqual([1, 2, 3], sorted({row["repeat"] for row in aggregate["results"]}))
            (report_dir / "round-3-POWER_LOSS-LEASED_HEAD-BACKLOG.json").unlink()
            with self.assertRaisesRegex(ValueError, "missing required sample"):
                release_gate.aggregate_reports(report_dir)

    def test_aggregator_supports_ten_pair_confirmation_for_selected_conditions(self):
        with tempfile.TemporaryDirectory() as temporary:
            report_dir = Path(temporary)
            conditions = {"PROCESS_CRASH/DEFAULT/EMPTY", "PROCESS_CRASH/DEFAULT/BACKLOG"}
            write_isolated_reports(report_dir, repeats=10, conditions=conditions)

            aggregate = release_gate.aggregate_reports(
                report_dir,
                expected_repeats=list(range(1, 11)),
                required_conditions=conditions,
            )

            self.assertEqual(20, len(aggregate["results"]))
            self.assertEqual(10, len(aggregate["depthRatios"]))
            self.assertEqual(10, aggregate["config"]["repeats"])

    def test_committed_gate_rejects_source_changes_after_measurement(self):
        report = make_report()
        now = datetime.now(timezone.utc).isoformat()
        report["generatedAt"] = now
        report["measurementStartedAt"] = now
        baseline = release_gate.build_baseline(report)

        result = release_gate.check_committed_report(
            report, baseline, "b" * 40, ["src/main/java/io/github/ppzxc/smq/Smq.java"]
        )

        self.assertTrue(any("source files changed after the report was measured" in failure for failure in result.failures))

    def test_committed_gate_rejects_stale_measurement(self):
        report = make_report()
        stale = (datetime.now(timezone.utc) - timedelta(days=16)).isoformat()
        report["generatedAt"] = stale
        report["measurementStartedAt"] = stale
        baseline = release_gate.build_baseline(report)

        result = release_gate.check_committed_report(report, baseline, REVISION, [])

        self.assertTrue(any("release report is older" in failure for failure in result.failures))

    def test_committed_gate_does_not_block_on_provisional_threshold_misses(self):
        report = make_report()
        now = datetime.now(timezone.utc).isoformat()
        report["generatedAt"] = now
        report["measurementStartedAt"] = now
        baseline = release_gate.build_baseline(report)
        for sample in report["results"]:
            if sample["durability"] == "PROCESS_CRASH" and sample["queueKind"] == "DEFAULT":
                sample["publishThroughputMessagesPerSecond"] = 1.0

        result = release_gate.check_committed_report(report, baseline, REVISION, [])

        self.assertEqual([], result.failures)
        self.assertTrue(any("provisional threshold miss" in info for info in result.advisories))
        self.assertIsNone(result.analysis)
        self.assertTrue(any("paired statistical analysis is absent" in info for info in result.advisories))

    def test_committed_release_requires_a_paired_final_analysis_when_configured(self):
        report = make_report()
        now = datetime.now(timezone.utc).isoformat()
        report["generatedAt"] = now
        report["measurementStartedAt"] = now
        baseline = release_gate.build_baseline(report)
        baseline.update({"referenceKind": "approved-release", "referenceRef": "0.0.1"})
        screen = release_gate.analyze_paired_reports(report, report, stage="screen")
        screen["samplingManifest"] = make_sampling_manifest(report, stage="screen")
        report["statisticalAnalysis"] = release_gate.finalize_two_stage_analysis(screen)

        result = release_gate.check_committed_report(
            report,
            baseline,
            REVISION,
            [],
            require_statistical_analysis=True,
        )

        self.assertEqual([], result.failures)

    def test_committed_analysis_must_match_retained_paired_samples(self):
        root = Path(__file__).resolve().parents[1]
        report = release_gate.load_json(root / "benchmark-results/release-report.json")
        baseline = release_gate.load_json(root / "smoke-harness/release-baseline.json")
        forged = json.loads(json.dumps(report["statisticalAnalysis"]))
        forged["comparisons"][0].pop("confidenceInterval")

        with self.assertRaisesRegex(ValueError, "final analysis does not match"):
            release_gate.validate_analysis_evidence(
                report,
                baseline,
                forged,
                root / "benchmark-results/paired-release",
            )

    def test_committed_analysis_requires_paired_evidence_files(self):
        root = Path(__file__).resolve().parents[1]
        report = release_gate.load_json(root / "benchmark-results/release-report.json")
        baseline = release_gate.load_json(root / "smoke-harness/release-baseline.json")

        with tempfile.TemporaryDirectory() as temporary:
            with self.assertRaisesRegex(FileNotFoundError, "measurement-manifest"):
                release_gate.validate_analysis_evidence(
                    report,
                    baseline,
                    report["statisticalAnalysis"],
                    Path(temporary),
                )

    def test_committed_release_rejects_a_screen_inconclusive_without_fresh_confirmation(self):
        report = make_report()
        now = datetime.now(timezone.utc).isoformat()
        report["generatedAt"] = now
        report["measurementStartedAt"] = now
        baseline = release_gate.build_baseline(report)
        baseline.update({"referenceKind": "approved-release", "referenceRef": "0.0.1"})
        screen = release_gate.analyze_paired_reports(report, report, stage="screen")
        cell = "PROCESS_CRASH/DEFAULT/EMPTY"
        screen["samplingManifest"] = make_sampling_manifest(report, stage="screen")
        analysis = release_gate.finalize_two_stage_analysis(screen)
        next(row for row in analysis["screenComparisons"] if row["condition"] == cell)["status"] = "INCONCLUSIVE"
        analysis["requiredConfirmationConditions"] = [cell]
        report["statisticalAnalysis"] = analysis

        result = release_gate.check_committed_report(
            report,
            baseline,
            REVISION,
            [],
            require_statistical_analysis=True,
        )

        self.assertTrue(any("confirmation" in failure for failure in result.failures))

    def test_committed_release_rejects_analysis_for_a_different_candidate_revision(self):
        report = make_report()
        now = datetime.now(timezone.utc).isoformat()
        report["generatedAt"] = now
        report["measurementStartedAt"] = now
        baseline = release_gate.build_baseline(report)
        baseline.update({"referenceKind": "approved-release", "referenceRef": "0.0.1"})
        screen = release_gate.analyze_paired_reports(report, report, stage="screen")
        screen["samplingManifest"] = make_sampling_manifest(report, stage="screen")
        analysis = release_gate.finalize_two_stage_analysis(screen)
        analysis["candidateRevision"] = "b" * 40
        report["statisticalAnalysis"] = analysis

        result = release_gate.check_committed_report(
            report,
            baseline,
            REVISION,
            [],
            require_statistical_analysis=True,
        )

        self.assertTrue(
            any("candidate revision does not match" in failure for failure in result.failures)
        )

    def test_snapshot_compatibility_shim_does_not_invalidate_backlog_measurements(self):
        report = make_report()
        now = datetime.now(timezone.utc).isoformat()
        report["generatedAt"] = now
        report["measurementStartedAt"] = now
        baseline = release_gate.build_baseline(report)

        result = release_gate.check_committed_report(
            report,
            baseline,
            REVISION,
            ["smoke-harness/src/main/java/io/github/ppzxc/smq/harness/StorageLossController.java"],
        )

        self.assertEqual([], result.failures)

    def test_screening_analyzes_48_comparisons_and_requests_confirmation_for_overlapping_intervals(self):
        reference = make_report()
        candidate = make_report()
        cell = "PROCESS_CRASH/DEFAULT/EMPTY"
        reference_rows = [
            row for row in reference["results"]
            if row["durability"] == "PROCESS_CRASH"
            and row["queueKind"] == "DEFAULT"
            and row["preloadedMessages"] == 0
        ]
        candidate_rows = [
            row for row in candidate["results"]
            if row["durability"] == "PROCESS_CRASH"
            and row["queueKind"] == "DEFAULT"
            and row["preloadedMessages"] == 0
        ]
        for reference_row, candidate_row, ratio in zip(reference_rows, candidate_rows, (0.75, 0.8, 0.85)):
            candidate_row["publishThroughputMessagesPerSecond"] = (
                reference_row["publishThroughputMessagesPerSecond"] * ratio
            )

        analysis = release_gate.analyze_paired_reports(reference, candidate, stage="screen")

        self.assertEqual(48, len(analysis["comparisons"]))
        comparison = next(
            row for row in analysis["comparisons"]
            if row["key"] == f"{cell}/publish-throughput"
        )
        self.assertEqual("INCONCLUSIVE", comparison["status"])
        self.assertTrue(comparison["confidenceInterval"]["lower"] < 0.8)
        self.assertTrue(comparison["confidenceInterval"]["upper"] > 0.8)
        self.assertIn(cell, analysis["requiredConfirmationConditions"])

    def test_confirmation_uses_ten_fresh_pairs_only_and_holm_keeps_full_family_size(self):
        reference = make_report(repeats=10)
        candidate = make_report(repeats=10)
        selected = ["PROCESS_CRASH/DEFAULT/EMPTY"]
        for row in candidate["results"]:
            row["publishThroughputMessagesPerSecond"] *= 0.5

        analysis = release_gate.analyze_paired_reports(
            reference,
            candidate,
            stage="confirmation",
            selected_conditions=selected,
        )

        self.assertEqual(3, len(analysis["comparisons"]))
        self.assertEqual(48, analysis["familyComparisonCount"])
        comparison = next(
            row for row in analysis["comparisons"]
            if row["key"] == "PROCESS_CRASH/DEFAULT/EMPTY/publish-throughput"
        )
        self.assertEqual(10, comparison["sampleCount"])
        self.assertEqual("REGRESSION", comparison["status"])

    def test_confirmation_for_one_depth_does_not_require_the_other_depth(self):
        condition = "PROCESS_CRASH/DEFAULT/EMPTY"
        reference = make_report(repeats=10)
        candidate = make_report(repeats=10)
        for report in (reference, candidate):
            report["results"] = [
                row for row in report["results"]
                if row["durability"] == "PROCESS_CRASH"
                and row["queueKind"] == "DEFAULT"
                and row["preloadedMessages"] == 0
            ]

        analysis = release_gate.analyze_paired_reports(
            reference,
            candidate,
            stage="confirmation",
            selected_conditions=[condition],
        )

        self.assertEqual(3, analysis["comparisonCount"])
        self.assertEqual(
            {f"{condition}/publish-throughput", f"{condition}/settle-throughput", f"{condition}/delivery-p99"},
            {row["key"] for row in analysis["comparisons"]},
        )

    def test_final_analysis_replaces_screen_values_with_fresh_confirmation_results(self):
        screen_reference = make_report()
        screen_candidate = make_report()
        cell = "PROCESS_CRASH/DEFAULT/EMPTY"
        for row in screen_candidate["results"]:
            if row["durability"] == "PROCESS_CRASH" and row["queueKind"] == "DEFAULT" and row[
                "preloadedMessages"
            ] == 0:
                row["publishThroughputMessagesPerSecond"] *= 0.8
        screen = release_gate.analyze_paired_reports(screen_reference, screen_candidate, stage="screen")

        confirm_reference = make_report(repeats=10)
        confirm_candidate = make_report(repeats=10)
        for row in confirm_candidate["results"]:
            if row["durability"] == "PROCESS_CRASH" and row["queueKind"] == "DEFAULT":
                row["publishThroughputMessagesPerSecond"] *= 0.5
        confirmation = release_gate.analyze_paired_reports(
            confirm_reference,
            confirm_candidate,
            stage="confirmation",
            selected_conditions=[cell],
        )
        screen["samplingManifest"] = make_sampling_manifest(screen_reference, stage="screen")
        confirmation["samplingManifest"] = make_sampling_manifest(
            confirm_reference,
            stage="confirmation",
            conditions=confirmation["conditionKeys"],
        )

        final = release_gate.finalize_two_stage_analysis(screen, confirmation)
        comparison = next(
            row for row in final["comparisons"]
            if row["key"] == f"{cell}/publish-throughput"
        )

        self.assertEqual(48, final["comparisonCount"])
        self.assertEqual("confirmation", comparison["stage"])
        self.assertEqual(10, comparison["sampleCount"])
        baseline = release_gate.build_baseline(screen_reference)
        baseline.update({"referenceKind": "approved-release", "referenceRef": "0.0.1"})
        self.assertIsNone(release_gate.validate_final_analysis(final, screen_candidate, baseline))

    def test_holm_adjusted_p_values_preserve_input_order_and_monotonicity(self):
        adjusted = release_gate.holm_adjusted_p_values([0.01, 0.04, 0.03])

        self.assertEqual([0.03, 0.06, 0.06], adjusted)

    def test_student_t_interval_uses_small_sample_degrees_of_freedom(self):
        self.assertAlmostEqual(0.05, release_gate.student_t_two_sided_p_value(4.302652729, 2), places=6)
        self.assertAlmostEqual(2.262157, release_gate.student_t_quantile(0.975, 9), places=5)

    def test_settle_depth_interval_is_the_candidate_ratio_not_a_ratio_of_baseline_ratios(self):
        reference = make_report()
        candidate = make_report()
        for row in reference["results"]:
            if row["preloadedMessages"] > 0:
                row["settleThroughputMessagesPerSecond"] = 0.5 * (
                    9_000 + row["repeat"] * 100
                )
        for row in candidate["results"]:
            if row["preloadedMessages"] > 0:
                row["settleThroughputMessagesPerSecond"] = 0.65 * (
                    9_000 + row["repeat"] * 100
                )

        analysis = release_gate.analyze_paired_reports(reference, candidate, stage="screen")
        ratio = next(
            row for row in analysis["comparisons"]
            if row["key"] == "PROCESS_CRASH/DEFAULT/DEPTH_RATIO/settle-depth-ratio"
        )

        self.assertEqual([0.65, 0.65, 0.65], ratio["rawRatios"])
        self.assertEqual("REGRESSION", ratio["status"])

    def test_paired_analysis_rejects_mismatched_sample_counts(self):
        reference = make_report()
        candidate = make_report()
        candidate["results"].pop()

        with self.assertRaisesRegex(ValueError, "same complete condition matrix"):
            release_gate.analyze_paired_reports(reference, candidate, stage="screen")

    def test_sampling_manifest_binds_pairing_order_host_and_revisions(self):
        report = make_report()
        manifest = make_sampling_manifest(report, stage="screen")

        release_gate.validate_sampling_manifest(manifest, report, report, "screen", None)
        manifest["pairingOrder"] = "reference always runs first"

        with self.assertRaisesRegex(ValueError, "alternating reference/candidate order"):
            release_gate.validate_sampling_manifest(manifest, report, report, "screen", None)

    def test_analyze_command_writes_the_paired_stage_report(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            report = make_report()
            manifest = make_sampling_manifest(report, stage="screen")
            reference_path = directory / "reference.json"
            candidate_path = directory / "candidate.json"
            manifest_path = directory / "manifest.json"
            output_path = directory / "analysis.json"
            for path, value in (
                (reference_path, report),
                (candidate_path, report),
                (manifest_path, manifest),
            ):
                path.write_text(json.dumps(value), encoding="utf-8")

            with contextlib.redirect_stdout(io.StringIO()):
                exit_code = release_gate.main(
                    [
                        "analyze",
                        "--reference-report",
                        str(reference_path),
                        "--candidate-report",
                        str(candidate_path),
                        "--stage",
                        "screen",
                        "--manifest",
                        str(manifest_path),
                        "--output",
                        str(output_path),
                    ]
                )

            self.assertEqual(0, exit_code)
            analysis = json.loads(output_path.read_text(encoding="utf-8"))
            self.assertEqual(48, analysis["comparisonCount"])
            self.assertEqual(manifest, analysis["samplingManifest"])


def make_report(repeats=3):
    queue_kinds = ["DEFAULT", "MAX_DELIVERIES", "SINGLE_ACTIVE_CONSUMER", "LEASED_HEAD"]
    durabilities = ["PROCESS_CRASH", "POWER_LOSS"]
    report = {
        "schemaVersion": 1,
        "scenario": "backlog",
        "status": "SUCCESS",
        "revision": REVISION,
        "generatedAt": "2026-11-28T00:00:00+00:00",
        "measurementStartedAt": "2026-11-28T00:00:00+00:00",
        "environment": {"host": "ns0270.nanoit.kr", "workDirFileSystem": "xfs"},
        "config": {
            "durabilities": durabilities,
            "queueKinds": queue_kinds,
            "depths": ["EMPTY", "BACKLOG"],
            "backlogCount": 1_000_000,
            "durationMillis": 10_000,
            "warmupMillis": 3_000,
            "repeats": repeats,
            "payloadBytes": 256,
            "batchSize": 100,
            "chunkSize": 100,
            "publishers": 1,
            "consumers": 1,
        },
        "results": [],
    }
    for durability in durabilities:
        for queue_kind in queue_kinds:
            for repeat in range(1, repeats + 1):
                for backlog_count in (0, 1_000_000):
                    multiplier = 0.9 if backlog_count else 1.0
                    report["results"].append(
                        {
                            "durability": durability,
                            "queueKind": queue_kind,
                            "preloadedMessages": backlog_count,
                            "repeat": repeat,
                            "publishThroughputMessagesPerSecond": (10_000 + repeat * 100) * multiplier,
                            "settleThroughputMessagesPerSecond": (9_000 + repeat * 100) * multiplier,
                            "deliveryLatencyP99Nanos": (
                                None if backlog_count else 8_000_000 + repeat * 100_000
                            ),
                        }
                    )
    return report


def write_isolated_reports(report_dir, repeats=3, conditions=None):
    aggregate = make_report(repeats=repeats)
    for row in aggregate["results"]:
        repeat = row["repeat"]
        durability = row["durability"]
        queue_kind = row["queueKind"]
        depth = "EMPTY" if row["preloadedMessages"] == 0 else "BACKLOG"
        if conditions is not None and f"{durability}/{queue_kind}/{depth}" not in conditions:
            continue
        config = dict(aggregate["config"])
        config.update(
            {
                "durabilities": [durability],
                "queueKinds": [queue_kind],
                "depths": [depth],
                "repeats": 1,
            }
        )
        sample = dict(row)
        sample["repeat"] = 1
        report = dict(aggregate)
        report["config"] = config
        report["results"] = [sample]
        report["depthRatios"] = []
        path = report_dir / f"round-{repeat}-{durability}-{queue_kind}-{depth}.json"
        path.write_text(json.dumps(report), encoding="utf-8")


def make_sampling_manifest(report, stage, conditions=None):
    return {
        "schemaVersion": 1,
        "stage": stage,
        "referenceRevision": report["revision"],
        "candidateRevision": report["revision"],
        "referenceKind": "approved-release",
        "referenceRef": "0.0.1",
        "host": "ns0270.nanoit.kr",
        "filesystem": "xfs",
        "repeatsPerCondition": 3 if stage == "screen" else 10,
        "conditionKeys": conditions or release_gate.condition_keys(),
        "pairingOrder": "reference-first on odd pairs; candidate-first on even pairs",
    }


if __name__ == "__main__":
    unittest.main()
