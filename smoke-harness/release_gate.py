#!/usr/bin/env python3
"""Aggregate isolated designated-host samples and enforce the smq release baseline."""

from __future__ import annotations

import argparse
import json
import math
import re
import statistics
import subprocess
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path


DESIGNATED_HOST = "ns0270.nanoit.kr"
DESIGNATED_FILESYSTEM = "xfs"
DURABILITIES = ["PROCESS_CRASH", "POWER_LOSS"]
QUEUE_KINDS = ["DEFAULT", "MAX_DELIVERIES", "SINGLE_ACTIVE_CONSUMER", "LEASED_HEAD"]
DEPTHS = ["EMPTY", "BACKLOG"]
BACKLOG_COUNT = 1_000_000
REPEATS = [1, 2, 3]
THROUGHPUT_MINIMUM_FRACTION = 0.8
LATENCY_MAXIMUM_FRACTION = 1.2
MINIMUM_SETTLE_DEPTH_RATIO = 0.7
SCREENING_ALPHA = 0.025
CONFIRMATION_ALPHA = 0.025
STATISTICAL_COMPARISON_COUNT = 48
PAIRING_ORDER = "reference-first on odd pairs; candidate-first on even pairs"
# shortcut: mapped thresholds stay report-only until product targets and workload are approved.
SAMPLE_FILE = re.compile(r"round-(\d+)-([A-Z_]+)-([A-Z_]+)-(EMPTY|BACKLOG)\.json$")
MAX_RELEASE_RESULT_AGE_DAYS = 14
ALLOWED_RESULT_PATHS = {
    "benchmark-results/release-report.json",
    "benchmark-results/initial-comparison.json",
    "benchmark-results/initial-comparison.md",
    "smoke-harness/release-baseline.json",
    "smoke-harness/release_gate.py",
    "smoke-harness/test_release_gate.py",
    "smoke-harness/README.md",
    "smoke-harness/run-paired-release-suite.sh",
    "smoke-harness/run-release-gate.sh",
    "smoke-harness/build.gradle.kts",
    "smoke-harness/src/main/java/io/github/ppzxc/smq/harness/BacklogReport.java",
    "smoke-harness/src/test/java/io/github/ppzxc/smq/harness/BacklogReportTest.java",
    "smoke-harness/src/main/java/io/github/ppzxc/smq/harness/StorageLossController.java",
    "smoke-harness/src/main/java/io/github/ppzxc/smq/harness/StorageLossOptions.java",
    "smoke-harness/src/main/java/io/github/ppzxc/smq/harness/RecoveryController.java",
    "smoke-harness/src/main/java/io/github/ppzxc/smq/harness/RecoveryWorker.java",
    "smoke-harness/src/main/java/io/github/ppzxc/smq/harness/kafka/KafkaWorkloadRunner.java",
    "smoke-harness/src/test/java/io/github/ppzxc/smq/harness/SmokeCliTest.java",
    "smoke-harness/src/test/java/io/github/ppzxc/smq/harness/kafka/KafkaWorkloadRunnerTest.java",
    ".gitleaksignore",
    "docs/benchmark-transition.md",
    "docs/release.md",
    ".github/workflows/linux.yml",
    ".github/workflows/release.yml",
}


@dataclass
class GateResult:
    failures: list[str]
    passes: list[str]
    advisories: list[str]
    analysis: dict | None = None


def aggregate_reports(
    report_dir: Path,
    expected_repeats: list[int] | None = None,
    required_conditions: set[str] | None = None,
) -> dict:
    repeats = expected_repeats or REPEATS
    reports = sorted(report_dir.glob("round-*.json"))
    if not reports:
        raise ValueError(f"no round-*.json reports found in {report_dir}")

    samples = []
    seen = set()
    generated_times = []
    first_report = None
    normalized_config = None
    for path in reports:
        match = SAMPLE_FILE.fullmatch(path.name)
        if match is None:
            raise ValueError(f"unexpected report filename: {path.name}")
        repeat, durability, queue_kind, depth = match.groups()
        repeat = int(repeat)
        if repeat not in repeats:
            raise ValueError(f"repeat index out of range in {path.name}")
        report = load_json(path)
        validate_single_report(report, path)
        generated_times.append(parse_timestamp(report["generatedAt"]))
        if first_report is None:
            first_report = report
        elif report["revision"] != first_report["revision"]:
            raise ValueError("reports were produced from different source revisions")
        elif report["environment"]["host"] != first_report["environment"]["host"]:
            raise ValueError("reports were produced on different hosts")
        elif report["environment"]["workDirFileSystem"] != first_report["environment"]["workDirFileSystem"]:
            raise ValueError("reports used different work directory filesystems")

        config = report["config"]
        condition_config = dict(config)
        condition_config.update(
            {
                "durabilities": DURABILITIES,
                "queueKinds": QUEUE_KINDS,
                "depths": DEPTHS,
                "repeats": len(repeats),
            }
        )
        if normalized_config is None:
            normalized_config = condition_config
        elif condition_config != normalized_config:
            raise ValueError(f"reports used different workload configurations: {path.name}")
        expected_depth_count = 0 if depth == "EMPTY" else BACKLOG_COUNT
        if config.get("durabilities") != [durability]:
            raise ValueError(f"durability does not match report filename: {path.name}")
        if config.get("queueKinds") != [queue_kind]:
            raise ValueError(f"queue kind does not match report filename: {path.name}")
        if config.get("depths") != [depth]:
            raise ValueError(f"depth does not match report filename: {path.name}")
        if config.get("repeats") != 1:
            raise ValueError(f"isolated report must contain one repeat: {path.name}")
        if len(report.get("results", [])) != 1:
            raise ValueError(f"isolated report must contain one sample: {path.name}")

        sample = dict(report["results"][0])
        if sample.get("durability") != durability or sample.get("queueKind") != queue_kind:
            raise ValueError(f"sample condition does not match report filename: {path.name}")
        if sample.get("preloadedMessages") != expected_depth_count:
            raise ValueError(f"sample depth does not match report filename: {path.name}")
        if sample.get("repeat") != 1:
            raise ValueError(f"isolated sample repeat must be 1: {path.name}")
        key = (repeat, durability, queue_kind, depth)
        if key in seen:
            raise ValueError(f"duplicate sample: {key}")
        seen.add(key)
        sample["repeat"] = repeat
        samples.append(sample)

    required = {
        (repeat, durability, queue_kind, depth)
        for repeat in repeats
        for durability in DURABILITIES
        for queue_kind in QUEUE_KINDS
        for depth in DEPTHS
        if required_conditions is None
        or f"{durability}/{queue_kind}/{depth}" in required_conditions
    }
    missing = sorted(required - seen)
    if missing:
        raise ValueError(f"missing required sample(s): {missing}")

    config = dict(first_report["config"])
    config.update(
        {
            "durabilities": DURABILITIES,
            "queueKinds": QUEUE_KINDS,
            "depths": DEPTHS,
            "repeats": len(repeats),
        }
    )
    results = sorted(
        samples,
        key=lambda row: (
            DURABILITIES.index(row["durability"]),
            QUEUE_KINDS.index(row["queueKind"]),
            row["repeat"],
            row["preloadedMessages"],
        ),
    )
    aggregate = {
        "schemaVersion": 1,
        "scenario": "backlog",
        "status": "SUCCESS",
        "revision": first_report["revision"],
        "generatedAt": max(generated_times).isoformat(),
        "measurementStartedAt": min(generated_times).isoformat(),
        "environment": first_report["environment"],
        "productVersion": first_report.get("productVersion"),
        "config": config,
        "results": results,
        "depthRatios": calculate_depth_ratios(results, repeats),
        "sampleFiles": [path.name for path in reports],
    }
    validate_full_report(aggregate, repeats, required_conditions)
    return aggregate


def build_baseline(report: dict, captured_at: str | None = None) -> dict:
    validate_full_report(report)
    references = {}
    for durability in DURABILITIES:
        for queue_kind in QUEUE_KINDS:
            for depth in DEPTHS:
                rows = samples_for(report, durability, queue_kind, depth)
                references[f"{durability}/{queue_kind}/{depth}"] = {
                    "publishMedianMessagesPerSecond": median_metric(
                        rows, "publishThroughputMessagesPerSecond"
                    ),
                    "publishSamples": [
                        {
                            "repeat": row["repeat"],
                            "messagesPerSecond": row["publishThroughputMessagesPerSecond"],
                        }
                        for row in rows
                    ],
                    "settleMedianMessagesPerSecond": median_metric(
                        rows, "settleThroughputMessagesPerSecond"
                    ),
                    "settleSamples": [
                        {
                            "repeat": row["repeat"],
                            "messagesPerSecond": row["settleThroughputMessagesPerSecond"],
                        }
                        for row in rows
                    ],
                    "deliveryLatencyP99MedianNanos": (
                        median_metric(rows, "deliveryLatencyP99Nanos") if depth == "EMPTY" else None
                    ),
                    "deliveryLatencyP99Samples": (
                        [
                            {"repeat": row["repeat"], "nanos": row["deliveryLatencyP99Nanos"]}
                            for row in rows
                        ]
                        if depth == "EMPTY"
                        else []
                    ),
                }

    depth_ratios = calculate_depth_ratios(
        report["results"], list(range(1, report["config"]["repeats"] + 1))
    )

    return {
        "schemaVersion": 1,
        "approvalStatus": "provisional",
        "gateMode": "report-only",
        "referenceKind": "unverified",
        "designatedHost": DESIGNATED_HOST,
        "workDirFileSystem": DESIGNATED_FILESYSTEM,
        "capturedAt": captured_at or report["measurementStartedAt"],
        "sourceRevision": report["revision"],
        "sourceProductVersion": report.get("productVersion"),
        "measurementEnvironment": report["environment"],
        "config": report["config"],
        "limits": {
            "throughputMinimumFraction": THROUGHPUT_MINIMUM_FRACTION,
            "latencyP99MaximumFraction": LATENCY_MAXIMUM_FRACTION,
            "minimumSettleDepthRatio": MINIMUM_SETTLE_DEPTH_RATIO,
        },
        "references": references,
        "depthRatios": depth_ratios,
    }


def check_report(report: dict, baseline: dict, expected_revision: str) -> GateResult:
    failures = []
    passes = []
    advisories = []
    try:
        validate_full_report(report)
    except (KeyError, TypeError, ValueError) as error:
        return GateResult([str(error)], [], [])
    if baseline.get("schemaVersion") != 1:
        failures.append("unsupported baseline schemaVersion")
    if baseline.get("designatedHost") != DESIGNATED_HOST:
        failures.append("baseline is not for the designated host")
    if baseline.get("workDirFileSystem") != DESIGNATED_FILESYSTEM:
        failures.append("baseline is not for the designated XFS filesystem")
    if report.get("config") != baseline.get("config"):
        failures.append("candidate report configuration does not match the baseline")
    if baseline.get("approvalStatus") != "approved":
        advisories.append("baseline is provisional and cannot support a release-blocking comparison")
    if baseline.get("referenceKind") not in {"approved-release", "green-main"}:
        advisories.append("baseline source is not an approved release or green main revision")
    advisories.append("performance outcomes remain report-only until product thresholds are approved")
    revision = report.get("revision", "")
    if not re.fullmatch(r"[0-9a-f]{40}", expected_revision):
        failures.append("expected revision must be a full 40-character Git SHA")
    elif revision != expected_revision:
        failures.append(f"report revision {revision} does not match expected {expected_revision}")

    by_key = index_samples(report.get("results", []), failures)
    references = baseline.get("references", {})
    limits = baseline.get("limits", {})
    for durability in DURABILITIES:
        for queue_kind in QUEUE_KINDS:
            for depth in DEPTHS:
                key = f"{durability}/{queue_kind}/{depth}"
                rows = by_key.get(key, [])
                if len(rows) != len(REPEATS):
                    failures.append(f"missing required sample(s) for {key}: expected {len(REPEATS)}, got {len(rows)}")
                    continue
                reference = references.get(key)
                if reference is None:
                    failures.append(f"baseline is missing required reference: {key}")
                    continue
                checks = [
                    (
                        "publish throughput",
                        median_metric(rows, "publishThroughputMessagesPerSecond"),
                        reference.get("publishMedianMessagesPerSecond"),
                        limits.get("throughputMinimumFraction", THROUGHPUT_MINIMUM_FRACTION),
                        "minimum",
                    ),
                    (
                        "settle throughput",
                        median_metric(rows, "settleThroughputMessagesPerSecond"),
                        reference.get("settleMedianMessagesPerSecond"),
                        limits.get("throughputMinimumFraction", THROUGHPUT_MINIMUM_FRACTION),
                        "minimum",
                    ),
                ]
                if depth == "EMPTY":
                    checks.append(
                        (
                            "delivery p99 latency",
                            median_metric(rows, "deliveryLatencyP99Nanos"),
                            reference.get("deliveryLatencyP99MedianNanos"),
                            limits.get("latencyP99MaximumFraction", LATENCY_MAXIMUM_FRACTION),
                            "maximum",
                        )
                    )
                for name, candidate, reference_value, fraction, direction in checks:
                    if not is_positive_finite(reference_value):
                        if name in {"publish throughput", "settle throughput"} and is_nonnegative_finite(
                            reference_value
                        ):
                            advisories.append(
                                f"provisional comparison unavailable for {name} {key}: "
                                "baseline median throughput is zero"
                            )
                        else:
                            failures.append(f"baseline has invalid {name} reference for {key}")
                        continue
                    threshold = reference_value * fraction
                    regressed = (direction == "minimum" and candidate < threshold) or (
                        direction == "maximum" and candidate > threshold
                    )
                    outcome = "provisional threshold miss" if regressed else "provisional threshold met"
                    message = f"{outcome} for {name} {key}: median {candidate:.3f}, threshold {threshold:.3f}"
                    advisories.append(message)

            ratios = []
            for repeat in REPEATS:
                empty = _find_sample(by_key, durability, queue_kind, 0, repeat)
                backlog = _find_sample(by_key, durability, queue_kind, BACKLOG_COUNT, repeat)
                if empty is not None and backlog is not None and is_positive_finite(
                    empty["settleThroughputMessagesPerSecond"]
                ):
                    ratios.append(
                        backlog["settleThroughputMessagesPerSecond"]
                        / empty["settleThroughputMessagesPerSecond"]
                    )
            if len(ratios) == len(REPEATS):
                ratio = statistics.median(ratios)
                floor = limits.get("minimumSettleDepthRatio", MINIMUM_SETTLE_DEPTH_RATIO)
                regressed = ratio < floor
                outcome = "provisional settle-depth miss" if regressed else "provisional settle-depth met"
                message = f"{outcome} for {durability}/{queue_kind}: {ratio:.1%}, threshold {floor:.0%}"
                advisories.append(message)
            else:
                advisories.append(
                    f"provisional settle-depth ratio unavailable for {durability}/{queue_kind}: "
                    "an empty-queue settle throughput sample is zero"
                )
    analysis = report.get("statisticalAnalysis")
    if analysis is None:
        advisories.append("paired statistical analysis is absent; point comparisons are informational only")
    else:
        validation_error = validate_final_analysis(analysis, report, baseline)
        if validation_error:
            failures.append(validation_error)
        else:
            advisories.append(
                "paired statistical summary remains report-only: " + str(analysis.get("summary"))
            )
    return GateResult(failures, passes, advisories, analysis)


def validate_final_analysis(analysis: dict, report: dict, baseline: dict) -> str | None:
    if analysis.get("schemaVersion") != 1 or analysis.get("stage") != "final":
        return "release report statistical analysis must contain a finalized two-stage result"
    if analysis.get("candidateRevision") != report.get("revision"):
        return "statistical analysis candidate revision does not match the benchmark report"
    if analysis.get("referenceRevision") != baseline.get("sourceRevision"):
        return "statistical analysis reference revision does not match the release baseline"
    comparisons = analysis.get("comparisons")
    if analysis.get("familyComparisonCount") != STATISTICAL_COMPARISON_COUNT:
        return "statistical analysis has an invalid Holm family size"
    if analysis.get("comparisonCount") != STATISTICAL_COMPARISON_COUNT or not isinstance(comparisons, list):
        return "statistical analysis must include all 48 comparisons"
    if len(comparisons) != STATISTICAL_COMPARISON_COUNT or any(
        not isinstance(row, dict) for row in comparisons
    ):
        return "statistical analysis contains malformed comparisons"
    keys = [row.get("key") for row in comparisons]
    if any(not isinstance(key, str) for key in keys) or set(keys) != set(statistical_comparison_keys()):
        return "statistical analysis does not contain the complete comparison family"
    if any(
        row.get("status") not in {"MET", "REGRESSION", "INCONCLUSIVE"}
        or row.get("stage") not in {"screen", "confirmation"}
        for row in comparisons
    ):
        return "statistical analysis contains an invalid comparison status"
    screen_comparisons = analysis.get("screenComparisons")
    if not isinstance(screen_comparisons, list) or len(screen_comparisons) != STATISTICAL_COMPARISON_COUNT:
        return "statistical analysis must retain all screening comparisons"
    if any(
        not isinstance(row, dict)
        or row.get("stage") != "screen"
        or row.get("sampleCount") != 3
        or row.get("status") not in {"MET", "REGRESSION", "INCONCLUSIVE"}
        for row in screen_comparisons
    ):
        return "statistical analysis contains invalid screening comparisons"
    if {row.get("key") for row in screen_comparisons} != set(statistical_comparison_keys()):
        return "statistical analysis screening comparisons do not contain the complete family"
    required_conditions = sorted(
        {
            condition
            for row in screen_comparisons
            if row["status"] == "INCONCLUSIVE"
            for condition in conditions_for_confirmation(row["condition"])
        }
    )
    if analysis.get("requiredConfirmationConditions") != required_conditions:
        return "statistical analysis has inconsistent confirmation requirements"
    sample_counts = analysis.get("sampleCounts", {})
    if sample_counts.get("screen") != 3 or sample_counts.get("confirmation") not in {0, 10}:
        return "statistical analysis has invalid screening or confirmation sample counts"
    manifests = analysis.get("samplingManifests")
    if not isinstance(manifests, list) or not manifests or len(manifests) > 2:
        return "statistical analysis must retain its paired sampling manifest"
    stages = set()
    for manifest in manifests:
        if not isinstance(manifest, dict):
            return "statistical analysis has an invalid sampling manifest"
        stage = manifest.get("stage")
        if stage not in {"screen", "confirmation"} or stage in stages:
            return "statistical analysis has duplicate or invalid sampling stages"
        stages.add(stage)
        if manifest.get("referenceRevision") != analysis.get("referenceRevision") or manifest.get(
            "candidateRevision"
        ) != report.get("revision"):
            return "sampling manifest revisions do not match the final report"
        if manifest.get("referenceRevision") != baseline.get("sourceRevision"):
            return "sampling manifest reference revision does not match the baseline"
        if manifest.get("referenceKind") != baseline.get("referenceKind") or manifest.get(
            "referenceRef"
        ) != baseline.get("referenceRef"):
            return "sampling manifest reference source does not match the baseline"
        if manifest.get("host") != DESIGNATED_HOST or manifest.get("filesystem", "").lower() != DESIGNATED_FILESYSTEM:
            return "sampling manifest does not identify the designated host and XFS"
        if manifest.get("pairingOrder") != PAIRING_ORDER:
            return "sampling manifest does not record alternating reference/candidate order"
        expected_repeats = 3 if stage == "screen" else 10
        if manifest.get("repeatsPerCondition") != expected_repeats:
            return f"sampling manifest must record {expected_repeats} pairs for {stage}"
        conditions = manifest.get("conditionKeys")
        if not isinstance(conditions, list) or not conditions or not all(
            isinstance(condition, str) for condition in conditions
        ):
            return "sampling manifest has no condition keys"
        if stage == "screen" and set(conditions) != set(condition_keys()):
            return "screening sampling manifest must cover the complete condition matrix"
        if len(conditions) != len(set(conditions)) or not set(conditions).issubset(condition_keys()):
            return "sampling manifest has duplicate or unsupported condition keys"
    if "screen" not in stages:
        return "statistical analysis is missing the screening sample manifest"
    confirmation_manifest = next((manifest for manifest in manifests if manifest["stage"] == "confirmation"), None)
    confirmation_rows = [row for row in comparisons if row["stage"] == "confirmation"]
    expected_confirmation_keys = confirmation_comparison_keys(required_conditions)
    if required_conditions:
        if confirmation_manifest is None or analysis.get("sampleCounts", {}).get("confirmation") != 10:
            return "screening has inconclusive comparisons but fresh confirmation samples are missing"
        if set(confirmation_manifest.get("conditionKeys", [])) != set(required_conditions):
            return "confirmation manifest does not cover every required screening condition"
        if {row["key"] for row in confirmation_rows} != expected_confirmation_keys or any(
            row["sampleCount"] != 10 for row in confirmation_rows
        ):
            return "confirmation comparisons do not contain the required fresh ten-pair family"
    elif confirmation_manifest is not None or confirmation_rows or analysis.get("sampleCounts", {}).get(
        "confirmation"
    ) != 0:
        return "confirmation samples are present without an inconclusive screening comparison"
    if analysis.get("confirmedComparisonCount") != len(confirmation_rows):
        return "statistical analysis has a mismatched confirmation comparison count"
    if analysis.get("confirmedComparisonCount") != len(expected_confirmation_keys):
        return "statistical analysis confirmation count does not match the required comparisons"
    return None


def analyze_paired_reports(
    reference_report: dict,
    candidate_report: dict,
    stage: str,
    selected_conditions: list[str] | None = None,
) -> dict:
    """Analyze paired log-ratios and candidate settle-depth ratios for one gate stage."""
    if stage not in {"screen", "confirmation"}:
        raise ValueError("stage must be screen or confirmation")
    expected_repeats = REPEATS if stage == "screen" else list(range(1, 11))
    alpha = SCREENING_ALPHA if stage == "screen" else CONFIRMATION_ALPHA
    if stage == "screen" and selected_conditions is not None:
        raise ValueError("screening always evaluates the complete condition matrix")
    if stage == "confirmation" and not selected_conditions:
        raise ValueError("confirmation requires the screened condition list")

    selected = set(selected_conditions or condition_keys())
    valid_selection = set(condition_keys()) | {
        f"{durability}/{queue_kind}/DEPTH_RATIO"
        for durability in DURABILITIES
        for queue_kind in QUEUE_KINDS
    }
    if not selected or not selected.issubset(valid_selection):
        raise ValueError("selected conditions contain an unsupported condition")
    sample_conditions = expand_selected_conditions(selected)
    validate_paired_reports(reference_report, candidate_report, expected_repeats, sample_conditions)
    comparisons = []
    for durability in DURABILITIES:
        for queue_kind in QUEUE_KINDS:
            for depth in DEPTHS:
                condition = f"{durability}/{queue_kind}/{depth}"
                if condition not in selected:
                    continue
                target = 0 if depth == "EMPTY" else BACKLOG_COUNT
                reference_rows = sorted(
                    [row for row in reference_report["results"]
                     if row["durability"] == durability
                     and row["queueKind"] == queue_kind
                     and row["preloadedMessages"] == target],
                    key=lambda row: row["repeat"],
                )
                candidate_rows = sorted(
                    [row for row in candidate_report["results"]
                     if row["durability"] == durability
                     and row["queueKind"] == queue_kind
                     and row["preloadedMessages"] == target],
                    key=lambda row: row["repeat"],
                )
                comparisons.append(
                    make_comparison(
                        f"{condition}/publish-throughput",
                        condition,
                        [row["publishThroughputMessagesPerSecond"] for row in reference_rows],
                        [row["publishThroughputMessagesPerSecond"] for row in candidate_rows],
                        THROUGHPUT_MINIMUM_FRACTION,
                        "minimum",
                        stage,
                        paired=True,
                    )
                )
                comparisons.append(
                    make_comparison(
                        f"{condition}/settle-throughput",
                        condition,
                        [row["settleThroughputMessagesPerSecond"] for row in reference_rows],
                        [row["settleThroughputMessagesPerSecond"] for row in candidate_rows],
                        THROUGHPUT_MINIMUM_FRACTION,
                        "minimum",
                        stage,
                        paired=True,
                    )
                )
                if depth == "EMPTY":
                    comparisons.append(
                        make_comparison(
                            f"{condition}/delivery-p99",
                            condition,
                            [row["deliveryLatencyP99Nanos"] for row in reference_rows],
                            [row["deliveryLatencyP99Nanos"] for row in candidate_rows],
                            LATENCY_MAXIMUM_FRACTION,
                            "maximum",
                            stage,
                            paired=True,
                        )
                    )

            ratio_condition = f"{durability}/{queue_kind}/DEPTH_RATIO"
            if ratio_condition in selected or all(
                f"{durability}/{queue_kind}/{depth}" in selected for depth in DEPTHS
            ):
                reference_empty = sorted(
                    [row for row in reference_report["results"]
                     if row["durability"] == durability
                     and row["queueKind"] == queue_kind
                     and row["preloadedMessages"] == 0],
                    key=lambda row: row["repeat"],
                )
                reference_backlog = sorted(
                    [row for row in reference_report["results"]
                     if row["durability"] == durability
                     and row["queueKind"] == queue_kind
                     and row["preloadedMessages"] == BACKLOG_COUNT],
                    key=lambda row: row["repeat"],
                )
                candidate_empty = sorted(
                    [row for row in candidate_report["results"]
                     if row["durability"] == durability
                     and row["queueKind"] == queue_kind
                     and row["preloadedMessages"] == 0],
                    key=lambda row: row["repeat"],
                )
                candidate_backlog = sorted(
                    [row for row in candidate_report["results"]
                     if row["durability"] == durability
                     and row["queueKind"] == queue_kind
                     and row["preloadedMessages"] == BACKLOG_COUNT],
                    key=lambda row: row["repeat"],
                )
                comparisons.append(
                    make_comparison(
                        f"{ratio_condition}/settle-depth-ratio",
                        ratio_condition,
                        [
                            backlog["settleThroughputMessagesPerSecond"]
                            / empty["settleThroughputMessagesPerSecond"]
                            if is_positive_finite(empty["settleThroughputMessagesPerSecond"])
                            else None
                            for empty, backlog in zip(reference_empty, reference_backlog)
                        ],
                        [
                            backlog["settleThroughputMessagesPerSecond"]
                            / empty["settleThroughputMessagesPerSecond"]
                            if is_positive_finite(empty["settleThroughputMessagesPerSecond"])
                            else None
                            for empty, backlog in zip(candidate_empty, candidate_backlog)
                        ],
                        MINIMUM_SETTLE_DEPTH_RATIO,
                        "minimum",
                        stage,
                        paired=False,
                    )
                )

    if stage == "screen" and len(comparisons) != STATISTICAL_COMPARISON_COUNT:
        raise ValueError(
            f"screening must contain {STATISTICAL_COMPARISON_COUNT} statistical comparisons; got {len(comparisons)}"
        )
    p_values = [comparison["rawPValue"] for comparison in comparisons]
    adjusted = holm_adjusted_p_values(p_values, STATISTICAL_COMPARISON_COUNT)
    ordered = sorted(range(len(comparisons)), key=lambda index: (p_values[index], index))
    ranks = {comparison_index: rank for rank, comparison_index in enumerate(ordered)}
    for index, comparison in enumerate(comparisons):
        rank = ranks[index]
        comparison["holmAdjustedPValue"] = adjusted[index]
        comparison["holmRank"] = rank + 1
        comparison["stageAlpha"] = alpha
    for index, comparison in enumerate(comparisons):
        finalize_comparison(comparison, comparisons, index)

    confirmation_conditions = set()
    if stage == "screen":
        for comparison in comparisons:
            if comparison["status"] == "INCONCLUSIVE":
                confirmation_conditions.update(conditions_for_confirmation(comparison["condition"]))
    summary = {
        "REGRESSION": sum(row["status"] == "REGRESSION" for row in comparisons),
        "MET": sum(row["status"] == "MET" for row in comparisons),
        "INCONCLUSIVE": sum(row["status"] == "INCONCLUSIVE" for row in comparisons),
    }
    return {
        "schemaVersion": 1,
        "stage": stage,
        "referenceRevision": reference_report["revision"],
        "candidateRevision": candidate_report["revision"],
        "referenceProductVersion": reference_report.get("productVersion"),
        "candidateProductVersion": candidate_report.get("productVersion"),
        "stageAlpha": alpha,
        "familyComparisonCount": STATISTICAL_COMPARISON_COUNT,
        "samplePairs": len(expected_repeats),
        "comparisonCount": len(comparisons),
        "conditionKeys": sorted(selected),
        "summary": summary,
        "comparisons": comparisons,
        "requiredConfirmationConditions": sorted(confirmation_conditions),
    }


def finalize_two_stage_analysis(screen: dict, confirmation: dict | None = None) -> dict:
    if screen.get("stage") != "screen" or screen.get("comparisonCount") != STATISTICAL_COMPARISON_COUNT:
        raise ValueError("final analysis requires a complete screening analysis")
    final_comparisons = {row["key"]: dict(row) for row in screen["comparisons"]}
    required_conditions = sorted(set(screen.get("requiredConfirmationConditions", [])))
    if required_conditions and confirmation is None:
        raise ValueError("screening has inconclusive comparisons; fresh confirmation is required")
    expected_confirmation_keys = confirmation_comparison_keys(required_conditions)
    if confirmation is not None:
        if confirmation.get("stage") != "confirmation":
            raise ValueError("confirmation analysis has the wrong stage")
        if confirmation.get("referenceRevision") != screen.get("referenceRevision") or confirmation.get(
            "candidateRevision"
        ) != screen.get("candidateRevision"):
            raise ValueError("screen and confirmation analyses must use the same reference and candidate revisions")
        if set(confirmation.get("conditionKeys", [])) != set(required_conditions):
            raise ValueError("confirmation must use exactly the conditions selected by screening")
        if {row["key"] for row in confirmation.get("comparisons", [])} != expected_confirmation_keys:
            raise ValueError("confirmation analysis is missing required comparisons")
        if confirmation.get("samplePairs") != 10 or any(
            row.get("sampleCount") != 10 for row in confirmation.get("comparisons", [])
        ):
            raise ValueError("confirmation must use ten fresh pairs for every comparison")
        for comparison in confirmation.get("comparisons", []):
            final_comparisons[comparison["key"]] = dict(comparison)
    elif expected_confirmation_keys:
        raise ValueError("screening has inconclusive comparisons; fresh confirmation is required")
    comparisons = [final_comparisons[row["key"]] for row in screen["comparisons"]]
    summary = {
        status: sum(row["status"] == status for row in comparisons)
        for status in ("REGRESSION", "MET", "INCONCLUSIVE")
    }
    return {
        "schemaVersion": 1,
        "stage": "final",
        "referenceRevision": screen["referenceRevision"],
        "candidateRevision": screen["candidateRevision"],
        "referenceProductVersion": screen.get("referenceProductVersion"),
        "candidateProductVersion": screen.get("candidateProductVersion"),
        "familyComparisonCount": STATISTICAL_COMPARISON_COUNT,
        "comparisonCount": len(comparisons),
        "sampleCounts": {
            "screen": screen.get("samplePairs"),
            "confirmation": confirmation.get("samplePairs") if confirmation else 0,
        },
        "summary": summary,
        "screenSummary": screen.get("summary"),
        "screenComparisons": screen["comparisons"],
        "requiredConfirmationConditions": required_conditions,
        "confirmationSummary": confirmation.get("summary") if confirmation else None,
        "confirmedComparisonCount": len(confirmation.get("comparisons", [])) if confirmation else 0,
        "samplingManifests": [
            manifest
            for manifest in (
                screen.get("samplingManifest"),
                confirmation.get("samplingManifest") if confirmation else None,
            )
            if manifest is not None
        ],
        "comparisons": comparisons,
    }


def validate_sampling_manifest(
    manifest: dict,
    reference_report: dict,
    candidate_report: dict,
    stage: str,
    selected_conditions: list[str] | None,
) -> None:
    repeats = 3 if stage == "screen" else 10
    if manifest.get("schemaVersion") != 1 or manifest.get("stage") != stage:
        raise ValueError("sampling manifest stage or schema does not match the analysis")
    if manifest.get("referenceRevision") != reference_report.get("revision") or manifest.get(
        "candidateRevision"
    ) != candidate_report.get("revision"):
        raise ValueError("sampling manifest revisions do not match the paired reports")
    if manifest.get("referenceKind") not in {"approved-release", "green-main"}:
        raise ValueError("sampling manifest reference must be an approved release or green main")
    if not isinstance(manifest.get("referenceRef"), str) or not manifest["referenceRef"]:
        raise ValueError("sampling manifest must identify its release tag or green-main reference")
    if manifest.get("host") != DESIGNATED_HOST or manifest.get("filesystem", "").lower() != DESIGNATED_FILESYSTEM:
        raise ValueError("sampling manifest must identify the designated host and XFS")
    if manifest.get("pairingOrder") != PAIRING_ORDER:
        raise ValueError("sampling manifest must record alternating reference/candidate order")
    if manifest.get("repeatsPerCondition") != repeats:
        raise ValueError(f"sampling manifest must record {repeats} pairs per condition")
    expected_conditions = set(condition_keys()) if stage == "screen" else set(selected_conditions or [])
    manifest_conditions = manifest.get("conditionKeys")
    if not isinstance(manifest_conditions, list) or not all(
        isinstance(condition, str) for condition in manifest_conditions
    ) or set(manifest_conditions) != expected_conditions:
        raise ValueError("sampling manifest condition keys do not match the analyzed samples")
    if len(manifest_conditions) != len(expected_conditions):
        raise ValueError("sampling manifest contains duplicate condition keys")


def condition_keys() -> list[str]:
    return [
        f"{durability}/{queue_kind}/{depth}"
        for durability in DURABILITIES
        for queue_kind in QUEUE_KINDS
        for depth in DEPTHS
    ]


def statistical_comparison_keys() -> list[str]:
    keys = []
    for condition in condition_keys():
        keys.extend((f"{condition}/publish-throughput", f"{condition}/settle-throughput"))
        if condition.endswith("/EMPTY"):
            keys.append(f"{condition}/delivery-p99")
    for durability in DURABILITIES:
        for queue_kind in QUEUE_KINDS:
            keys.append(f"{durability}/{queue_kind}/DEPTH_RATIO/settle-depth-ratio")
    return keys


def expand_selected_conditions(selected: set[str]) -> set[str]:
    expanded = set()
    for condition in selected:
        parts = condition.split("/")
        if parts[-1] == "DEPTH_RATIO":
            expanded.add(f"{parts[0]}/{parts[1]}/EMPTY")
            expanded.add(f"{parts[0]}/{parts[1]}/BACKLOG")
        else:
            expanded.add(condition)
    return expanded


def validate_paired_reports(
    reference_report: dict,
    candidate_report: dict,
    repeats: list[int],
    selected_conditions: set[str],
) -> None:
    for report in (reference_report, candidate_report):
        validate_single_report(report, None)
        parse_timestamp(report["measurementStartedAt"])
        config = report.get("config", {})
        if config.get("repeats") != len(repeats):
            raise ValueError(f"{len(repeats)} samples per condition required for this stage")
        expected_config = {
            "durabilities": DURABILITIES,
            "queueKinds": QUEUE_KINDS,
            "depths": DEPTHS,
            "backlogCount": BACKLOG_COUNT,
            "durationMillis": 10_000,
            "warmupMillis": 3_000,
            "repeats": len(repeats),
            "payloadBytes": 256,
            "batchSize": 100,
            "chunkSize": 100,
            "publishers": 1,
            "consumers": 1,
        }
        if any(config.get(key) != value for key, value in expected_config.items()):
            raise ValueError("reports must use the same complete condition matrix")
    reference_config = dict(reference_report["config"])
    candidate_config = dict(candidate_report["config"])
    reference_config.pop("repeats", None)
    candidate_config.pop("repeats", None)
    if reference_config != candidate_config:
        raise ValueError("reports must use the same complete condition matrix")
    if reference_report["environment"].get("host") != candidate_report["environment"].get("host"):
        raise ValueError("paired reports must use the same designated host")
    if reference_report["environment"].get("workDirFileSystem") != candidate_report["environment"].get(
        "workDirFileSystem"
    ):
        raise ValueError("paired reports must use the same filesystem")
    for report in (reference_report, candidate_report):
        if report["environment"].get("host") != DESIGNATED_HOST:
            raise ValueError("paired reports must use the designated host")
        if report["environment"].get("workDirFileSystem", "").lower() != DESIGNATED_FILESYSTEM:
            raise ValueError("paired reports must use XFS")
        failures = []
        indexed = index_samples(report.get("results", []), failures, repeats)
        expected = {
            f"{durability}/{queue_kind}/{depth}"
            for condition in selected_conditions
            for durability, queue_kind, depth in [condition.split("/")]
        }
        if failures:
            raise ValueError("reports must use the same complete condition matrix: " + "; ".join(failures))
        for condition in expected:
            rows = indexed.get(condition, [])
            if len(rows) != len(repeats) or {row["repeat"] for row in rows} != set(repeats):
                raise ValueError("reports must use the same complete condition matrix")


def make_comparison(
    key: str,
    condition: str,
    reference_values: list[float | None],
    candidate_values: list[float | None],
    threshold: float,
    direction: str,
    stage: str,
    paired: bool,
) -> dict:
    if len(reference_values) != len(candidate_values) or not reference_values:
        raise ValueError(f"comparison {key} has incomplete paired samples")
    ratios = []
    for reference, candidate in zip(reference_values, candidate_values):
        if not is_positive_finite(candidate) or (paired and not is_positive_finite(reference)):
            return {
                "key": key,
                "condition": condition,
                "metric": key.rsplit("/", 1)[-1],
                "stage": stage,
                "paired": paired,
                "sampleCount": len(reference_values),
                "threshold": threshold,
                "direction": direction,
                "rawRatios": [
                    candidate / reference
                    if paired and is_positive_finite(reference) and is_positive_finite(candidate)
                    else candidate
                    if not paired and is_positive_finite(candidate)
                    else None
                    for reference, candidate in zip(reference_values, candidate_values)
                ],
                "confidenceInterval": None,
                "rawPValue": 1.0,
                "holmAdjustedPValue": 1.0,
                "status": "INCONCLUSIVE",
                "reason": "log-ratio interval unavailable because a measured value is zero or missing",
                "_meanLogRatio": None,
                "_standardError": None,
                "_degreesOfFreedom": len(reference_values) - 1,
            }
        ratios.append(candidate / reference if paired else candidate)
    logs = [math.log(value) for value in ratios]
    mean_log = statistics.mean(logs)
    standard_error = statistics.stdev(logs) / math.sqrt(len(logs)) if len(logs) > 1 else 0.0
    boundary = math.log(threshold)
    if standard_error == 0:
        p_value = 1.0 if mean_log == boundary else 0.0
    else:
        statistic = (mean_log - boundary) / standard_error
        p_value = student_t_two_sided_p_value(statistic, len(logs) - 1)
    return {
        "key": key,
        "condition": condition,
        "metric": key.rsplit("/", 1)[-1],
        "stage": stage,
        "paired": paired,
        "sampleCount": len(ratios),
        "threshold": threshold,
        "direction": direction,
        "rawRatios": ratios,
        "confidenceInterval": None,
        "rawPValue": p_value,
        "holmAdjustedPValue": 1.0,
        "status": "INCONCLUSIVE",
        "_meanLogRatio": mean_log,
        "_standardError": standard_error,
        "_degreesOfFreedom": len(logs) - 1,
    }


def finalize_comparison(comparison: dict, comparisons: list[dict], index: int) -> None:
    mean_log = comparison.pop("_meanLogRatio")
    standard_error = comparison.pop("_standardError")
    degrees = comparison.pop("_degreesOfFreedom")
    if mean_log is None or standard_error is None:
        return
    alpha = comparison["stageAlpha"]
    if standard_error == 0:
        lower = upper = math.exp(mean_log)
    else:
        lower_log = holm_interval_bound(mean_log, standard_error, degrees, comparisons, index, alpha, -1)
        upper_log = holm_interval_bound(mean_log, standard_error, degrees, comparisons, index, alpha, 1)
        lower = math.exp(lower_log)
        upper = math.exp(upper_log)
    comparison["confidenceInterval"] = {"lower": lower, "upper": upper}
    boundary = math.log(comparison["threshold"])
    if comparison["direction"] == "minimum":
        if math.log(upper) < boundary:
            comparison["status"] = "REGRESSION"
        elif math.log(lower) > boundary:
            comparison["status"] = "MET"
        else:
            comparison["status"] = "INCONCLUSIVE"
    else:
        if math.log(lower) > boundary:
            comparison["status"] = "REGRESSION"
        elif math.log(upper) < boundary:
            comparison["status"] = "MET"
        else:
            comparison["status"] = "INCONCLUSIVE"


def holm_interval_bound(
    mean: float,
    standard_error: float,
    degrees: int,
    comparisons: list[dict],
    index: int,
    alpha: float,
    direction: int,
) -> float:
    def adjusted_p(boundary: float) -> float:
        p_values = [comparison["rawPValue"] for comparison in comparisons]
        p_values[index] = student_t_two_sided_p_value((mean - boundary) / standard_error, degrees)
        return holm_adjusted_p_values(p_values, STATISTICAL_COMPARISON_COUNT)[index]

    inside = mean
    distance = standard_error
    outside = mean + direction * distance
    for _ in range(100):
        if adjusted_p(outside) <= alpha:
            break
        distance *= 2
        outside = mean + direction * distance
    else:
        return outside
    for _ in range(90):
        middle = (inside + outside) / 2
        if adjusted_p(middle) > alpha:
            inside = middle
        else:
            outside = middle
    return (inside + outside) / 2


def conditions_for_confirmation(condition: str) -> set[str]:
    parts = condition.split("/")
    if parts[-1] == "DEPTH_RATIO":
        return {f"{parts[0]}/{parts[1]}/EMPTY", f"{parts[0]}/{parts[1]}/BACKLOG"}
    return {condition}


def confirmation_comparison_keys(conditions: list[str]) -> set[str]:
    selected = set(conditions)
    keys = set()
    for condition in selected:
        parts = condition.split("/")
        if parts[-1] == "DEPTH_RATIO":
            keys.add(f"{condition}/settle-depth-ratio")
            continue
        keys.update({f"{condition}/publish-throughput", f"{condition}/settle-throughput"})
        if parts[-1] == "EMPTY":
            keys.add(f"{condition}/delivery-p99")
    for durability in DURABILITIES:
        for queue_kind in QUEUE_KINDS:
            empty = f"{durability}/{queue_kind}/EMPTY"
            backlog = f"{durability}/{queue_kind}/BACKLOG"
            if empty in selected and backlog in selected:
                keys.add(f"{durability}/{queue_kind}/DEPTH_RATIO/settle-depth-ratio")
    return keys


def holm_adjusted_p_values(p_values: list[float], family_size: int | None = None) -> list[float]:
    family_count = family_size if family_size is not None else len(p_values)
    if family_count < len(p_values) or family_count < 1:
        raise ValueError("Holm family size cannot be smaller than the tested comparison count")
    if any(not is_nonnegative_finite(value) or value > 1 for value in p_values):
        raise ValueError("p-values must be finite values between 0 and 1")
    order = sorted(range(len(p_values)), key=lambda index: (p_values[index], index))
    adjusted = [1.0] * len(p_values)
    running_max = 0.0
    for rank, index in enumerate(order):
        running_max = max(running_max, (family_count - rank) * p_values[index])
        adjusted[index] = min(1.0, running_max)
    return adjusted


def student_t_two_sided_p_value(statistic: float, degrees_of_freedom: int) -> float:
    cdf = student_t_cdf(abs(statistic), degrees_of_freedom)
    return min(1.0, max(0.0, 2 * (1 - cdf)))


def student_t_cdf(value: float, degrees_of_freedom: int) -> float:
    if degrees_of_freedom < 1:
        raise ValueError("Student-t degrees of freedom must be positive")
    if value == 0:
        return 0.5
    x = degrees_of_freedom / (degrees_of_freedom + value * value)
    beta = regularized_incomplete_beta(x, degrees_of_freedom / 2, 0.5)
    return 1 - beta / 2 if value > 0 else beta / 2


def student_t_quantile(probability: float, degrees_of_freedom: int) -> float:
    if not 0 < probability < 1:
        raise ValueError("Student-t quantile probability must be between 0 and 1")
    if probability == 0.5:
        return 0.0
    if probability < 0.5:
        return -student_t_quantile(1 - probability, degrees_of_freedom)
    lower = 0.0
    upper = 1.0
    while student_t_cdf(upper, degrees_of_freedom) < probability:
        upper *= 2
    for _ in range(100):
        middle = (lower + upper) / 2
        if student_t_cdf(middle, degrees_of_freedom) < probability:
            lower = middle
        else:
            upper = middle
    return (lower + upper) / 2


def regularized_incomplete_beta(x: float, a: float, b: float) -> float:
    if x <= 0:
        return 0.0
    if x >= 1:
        return 1.0
    factor = math.exp(
        math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b)
        + a * math.log(x) + b * math.log1p(-x)
    )
    if x < (a + 1) / (a + b + 2):
        return factor * beta_continued_fraction(a, b, x) / a
    return 1 - factor * beta_continued_fraction(b, a, 1 - x) / b


def beta_continued_fraction(a: float, b: float, x: float) -> float:
    max_iterations = 200
    epsilon = 3e-14
    tiny = 1e-300
    qab = a + b
    qap = a + 1
    qam = a - 1
    c = 1.0
    d = 1 - qab * x / qap
    if abs(d) < tiny:
        d = tiny
    d = 1 / d
    result = d
    for iteration in range(1, max_iterations + 1):
        m2 = 2 * iteration
        coefficient = iteration * (b - iteration) * x / ((qam + m2) * (a + m2))
        d = 1 + coefficient * d
        if abs(d) < tiny:
            d = tiny
        c = 1 + coefficient / c
        if abs(c) < tiny:
            c = tiny
        d = 1 / d
        result *= d * c
        coefficient = -(a + iteration) * (qab + iteration) * x / (
            (a + m2) * (qap + m2)
        )
        d = 1 + coefficient * d
        if abs(d) < tiny:
            d = tiny
        c = 1 + coefficient / c
        if abs(c) < tiny:
            c = tiny
        d = 1 / d
        delta = d * c
        result *= delta
        if abs(delta - 1) < epsilon:
            return result
    raise ArithmeticError("incomplete beta function did not converge")


def check_committed_report(
    report: dict,
    baseline: dict,
    current_revision: str,
    changed_paths: list[str],
    require_statistical_analysis: bool = False,
    evidence_root: Path | None = None,
) -> GateResult:
    result = check_report(report, baseline, report.get("revision", ""))
    failures = list(result.failures)
    passes = list(result.passes)
    advisories = list(result.advisories)
    if require_statistical_analysis and result.analysis is None:
        failures.append("release report is missing its paired Holm statistical analysis")
    if require_statistical_analysis and result.analysis is not None and evidence_root is not None:
        try:
            validate_analysis_evidence(report, baseline, result.analysis, evidence_root)
        except (OSError, KeyError, TypeError, ValueError, json.JSONDecodeError) as error:
            failures.append(f"paired statistical evidence is invalid: {error}")
    source_revision = report.get("revision", "")
    if not re.fullmatch(r"[0-9a-f]{40}", current_revision):
        failures.append("current revision must be a full 40-character Git SHA")
    elif not re.fullmatch(r"[0-9a-f]{40}", source_revision):
        failures.append("report source revision must be a full 40-character Git SHA")
    try:
        measured_at = parse_timestamp(report["measurementStartedAt"])
        age = datetime.now(timezone.utc) - measured_at.astimezone(timezone.utc)
        if age.total_seconds() < -300:
            failures.append("release report measurement time is in the future")
        elif age.total_seconds() > MAX_RELEASE_RESULT_AGE_DAYS * 24 * 60 * 60:
            failures.append(f"release report is older than {MAX_RELEASE_RESULT_AGE_DAYS} days")
    except (KeyError, ValueError) as error:
        failures.append(f"release report has an invalid measurement time: {error}")
    forbidden_paths = sorted(path for path in changed_paths if not result_path_allowed(path))
    if forbidden_paths:
        failures.append(
            "source files changed after the report was measured: " + ", ".join(forbidden_paths)
        )
    elif source_revision != current_revision:
        passes.append("post-measurement changes are limited to report interpretation, docs, workflows, and evidence")
    return GateResult(failures, passes, advisories, result.analysis)


def validate_analysis_evidence(report: dict, baseline: dict, analysis: dict, evidence_root: Path) -> None:
    revision = report["revision"]
    run_dir = evidence_root / revision
    screen_dir = run_dir / "screen"
    screen_manifest = load_json(screen_dir / "measurement-manifest.json")
    screen_reference = committed_stage_report(screen_dir, "reference", REPEATS, None)
    screen_candidate = committed_stage_report(screen_dir, "candidate", REPEATS, None)
    stored_screen = load_json(screen_dir / "screen-analysis.json")
    if screen_reference["revision"] != baseline.get("sourceRevision"):
        raise ValueError("screening reference report does not match the baseline revision")
    if screen_candidate.get("results") != report.get("results"):
        raise ValueError("screening candidate samples do not match the release report")
    if screen_candidate.get("config") != report.get("config"):
        raise ValueError("screening candidate configuration does not match the release report")
    recomputed_screen = analyze_paired_reports(screen_reference, screen_candidate, "screen")
    recomputed_screen["samplingManifest"] = screen_manifest
    if not equivalent_json(stored_screen, recomputed_screen):
        raise ValueError("stored screening analysis does not match its raw samples")

    confirmation = None
    confirmation_dir = run_dir / "confirmation"
    if analysis.get("sampleCounts", {}).get("confirmation"):
        confirmation_manifest = load_json(confirmation_dir / "measurement-manifest.json")
        conditions = set(recomputed_screen["requiredConfirmationConditions"])
        confirmation_repeats = list(range(1, 11))
        confirmation_reference = committed_stage_report(
            confirmation_dir, "reference", confirmation_repeats, conditions
        )
        confirmation_candidate = committed_stage_report(
            confirmation_dir, "candidate", confirmation_repeats, conditions
        )
        stored_confirmation = load_json(confirmation_dir / "confirmation-analysis.json")
        confirmation = analyze_paired_reports(
            confirmation_reference,
            confirmation_candidate,
            "confirmation",
            recomputed_screen["requiredConfirmationConditions"],
        )
        confirmation["samplingManifest"] = confirmation_manifest
        if not equivalent_json(stored_confirmation, confirmation):
            raise ValueError("stored confirmation analysis does not match its raw samples")
    expected = finalize_two_stage_analysis(recomputed_screen, confirmation)
    if not equivalent_json(expected, analysis):
        raise ValueError("final analysis does not match recomputed paired raw samples")


def committed_stage_report(
    stage_dir: Path, side: str, repeats: list[int], conditions: set[str] | None
) -> dict:
    side_dir = stage_dir / side
    aggregate = load_json(side_dir / "backlog-report.json")
    manifest = load_json(stage_dir / "measurement-manifest.json")
    if manifest.get("repeatsPerCondition") != len(repeats):
        raise ValueError(f"{stage_dir.name} manifest has an invalid repeat count")
    if conditions is not None and set(manifest.get("conditionKeys", [])) != conditions:
        raise ValueError(f"{stage_dir.name} manifest conditions do not match the screening result")
    samples = aggregate_reports(side_dir / "samples", repeats, conditions)
    for key in ("revision", "config", "environment", "results", "sampleFiles"):
        if samples.get(key) != aggregate.get(key):
            raise ValueError(f"{stage_dir.name} {side} report does not match its raw samples")
    return aggregate


def equivalent_json(actual, expected) -> bool:
    if isinstance(expected, dict):
        return isinstance(actual, dict) and actual.keys() == expected.keys() and all(
            equivalent_json(actual[key], value) for key, value in expected.items()
        )
    if isinstance(expected, list):
        return isinstance(actual, list) and len(actual) == len(expected) and all(
            equivalent_json(left, right) for left, right in zip(actual, expected)
        )
    if isinstance(expected, float) and isinstance(actual, (int, float)):
        return math.isclose(actual, expected, rel_tol=1e-12, abs_tol=1e-15)
    if type(actual) is not type(expected):
        return False
    return actual == expected


def result_path_allowed(path: str) -> bool:
    return path in ALLOWED_RESULT_PATHS or path.startswith(
        ("benchmark-results/initial/", "benchmark-results/paired-release/")
    )


def parse_timestamp(value: str) -> datetime:
    normalized = value.replace("Z", "+00:00")
    normalized = re.sub(r"(\.\d{6})\d+(?=(?:[+-]\d{2}:\d{2})?$)", r"\1", normalized)
    return datetime.fromisoformat(normalized)


def calculate_depth_ratios(results: list[dict], repeats: list[int] | None = None) -> list[dict]:
    expected_repeats = repeats or REPEATS
    by_key = {}
    for row in results:
        key = (row.get("durability"), row.get("queueKind"), row.get("repeat"), row.get("preloadedMessages"))
        by_key[key] = row
    ratios = []
    for durability in DURABILITIES:
        for queue_kind in QUEUE_KINDS:
            for repeat in expected_repeats:
                empty = by_key.get((durability, queue_kind, repeat, 0))
                backlog = by_key.get((durability, queue_kind, repeat, BACKLOG_COUNT))
                if empty is None or backlog is None:
                    continue
                ratios.append(
                    {
                        "durability": durability,
                        "queueKind": queue_kind,
                        "repeat": repeat,
                        "backlogCount": BACKLOG_COUNT,
                        "publishThroughputRatio": ratio_or_none(
                            backlog["publishThroughputMessagesPerSecond"],
                            empty["publishThroughputMessagesPerSecond"],
                        ),
                        "settleThroughputRatio": ratio_or_none(
                            backlog["settleThroughputMessagesPerSecond"],
                            empty["settleThroughputMessagesPerSecond"],
                        ),
                        "deliveryLatencyP99Ratio": (
                            backlog["deliveryLatencyP99Nanos"] / empty["deliveryLatencyP99Nanos"]
                            if is_positive_finite(backlog.get("deliveryLatencyP99Nanos"))
                            and is_positive_finite(empty.get("deliveryLatencyP99Nanos"))
                            else None
                        ),
                    }
                )
    return ratios


def validate_full_report(
    report: dict,
    repeats: list[int] | None = None,
    required_conditions: set[str] | None = None,
) -> None:
    expected_repeats = repeats or REPEATS
    validate_single_report(report, None)
    parse_timestamp(report["generatedAt"])
    parse_timestamp(report["measurementStartedAt"])
    config = report["config"]
    expected = {
        "durabilities": DURABILITIES,
        "queueKinds": QUEUE_KINDS,
        "depths": DEPTHS,
        "backlogCount": BACKLOG_COUNT,
        "durationMillis": 10_000,
        "warmupMillis": 3_000,
        "repeats": len(expected_repeats),
        "payloadBytes": 256,
        "batchSize": 100,
        "chunkSize": 100,
        "publishers": 1,
        "consumers": 1,
    }
    for key, value in expected.items():
        if config.get(key) != value:
            raise ValueError(f"required release benchmark config {key} must be {value!r}")
    failures = []
    index_samples(report.get("results", []), failures, expected_repeats)
    if failures:
        raise ValueError("; ".join(failures))
    keys = index_samples(report["results"], [], expected_repeats)
    required_keys = {
        f"{durability}/{queue_kind}/{depth}"
        for durability in DURABILITIES
        for queue_kind in QUEUE_KINDS
        for depth in DEPTHS
        if required_conditions is None
        or f"{durability}/{queue_kind}/{depth}" in required_conditions
    }
    for key in sorted(required_keys):
        rows = keys.get(key, [])
        repeats = {row.get("repeat") for row in rows}
        if repeats != set(expected_repeats) or len(rows) != len(expected_repeats):
            raise ValueError(
                f"missing required sample(s) for {key}: expected repeats {expected_repeats}, got {sorted(repeats)}"
            )


def validate_single_report(report: dict, path: Path | None) -> None:
    label = str(path) if path else "report"
    if report.get("schemaVersion") != 1 or report.get("scenario") != "backlog":
        raise ValueError(f"{label}: unsupported backlog report schema")
    if report.get("status") != "SUCCESS":
        raise ValueError(f"{label}: report status is not SUCCESS")
    if not re.fullmatch(r"[0-9a-f]{40}", report.get("revision", "")):
        raise ValueError(f"{label}: report has no full source revision")
    if not isinstance(report.get("generatedAt"), str):
        raise ValueError(f"{label}: report has no generatedAt timestamp")
    environment = report.get("environment", {})
    if environment.get("host") != DESIGNATED_HOST:
        raise ValueError(f"{label}: report was not produced on the designated host {DESIGNATED_HOST}")
    if environment.get("workDirFileSystem", "").lower() != DESIGNATED_FILESYSTEM:
        raise ValueError(f"{label}: report work directory must be on {DESIGNATED_FILESYSTEM}")
    config = report.get("config")
    if not isinstance(config, dict):
        raise ValueError(f"{label}: report has no config")
    if not isinstance(report.get("results"), list):
        raise ValueError(f"{label}: report results must be an array")


def index_samples(
    results: list[dict], failures: list[str], allowed_repeats: list[int] | None = None
) -> dict[str, list[dict]]:
    repeats = allowed_repeats or REPEATS
    indexed = {}
    seen = set()
    for row in results:
        try:
            durability = row["durability"]
            queue_kind = row["queueKind"]
            depth = "EMPTY" if row["preloadedMessages"] == 0 else "BACKLOG"
            repeat = row["repeat"]
            if durability not in DURABILITIES or queue_kind not in QUEUE_KINDS or depth not in DEPTHS:
                raise ValueError("sample has an unsupported condition")
            expected_preloaded = 0 if depth == "EMPTY" else BACKLOG_COUNT
            if row["preloadedMessages"] != expected_preloaded:
                raise ValueError(f"{depth.lower()} sample depth must be {expected_preloaded}")
            if repeat not in repeats:
                raise ValueError(f"sample repeat must be one of {repeats}")
            key_tuple = (durability, queue_kind, depth, repeat)
            if key_tuple in seen:
                raise ValueError(f"duplicate sample for {key_tuple}")
            seen.add(key_tuple)
            for metric in ("publishThroughputMessagesPerSecond", "settleThroughputMessagesPerSecond"):
                if not is_nonnegative_finite(row.get(metric)):
                    raise ValueError(f"sample has invalid {metric}")
            latency = row.get("deliveryLatencyP99Nanos")
            if depth == "EMPTY" and not is_positive_finite(latency):
                raise ValueError("sample has invalid deliveryLatencyP99Nanos for an empty queue")
            if latency is not None and not is_positive_finite(latency):
                raise ValueError("sample has invalid deliveryLatencyP99Nanos")
            key = f"{durability}/{queue_kind}/{depth}"
            indexed.setdefault(key, []).append(row)
        except (KeyError, TypeError, ValueError) as error:
            failures.append(f"invalid sample: {error}")
    return indexed


def samples_for(report: dict, durability: str, queue_kind: str, depth: str) -> list[dict]:
    target = 0 if depth == "EMPTY" else BACKLOG_COUNT
    return sorted(
        [
            row
            for row in report["results"]
            if row["durability"] == durability
            and row["queueKind"] == queue_kind
            and row["preloadedMessages"] == target
        ],
        key=lambda row: row["repeat"],
    )


def median_metric(rows: list[dict], metric: str) -> float:
    valid_metric = is_nonnegative_finite if metric in {
        "publishThroughputMessagesPerSecond",
        "settleThroughputMessagesPerSecond",
    } else is_positive_finite
    values = [float(row[metric]) for row in rows if valid_metric(row.get(metric))]
    if len(values) != len(rows):
        raise ValueError(f"missing or invalid metric {metric}")
    return statistics.median(values)


def _find_sample(indexed: dict, durability: str, queue_kind: str, depth: int, repeat: int):
    depth_name = "EMPTY" if depth == 0 else "BACKLOG"
    return next(
        (
            row
            for row in indexed.get(f"{durability}/{queue_kind}/{depth_name}", [])
            if row.get("repeat") == repeat
        ),
        None,
    )


def is_positive_finite(value) -> bool:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(number) and number > 0


def is_nonnegative_finite(value) -> bool:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return False
    return math.isfinite(number) and number >= 0


def ratio_or_none(numerator: float, denominator: float) -> float | None:
    if not is_nonnegative_finite(numerator) or not is_positive_finite(denominator):
        return None
    return numerator / denominator


def load_json(path: Path) -> dict:
    with path.open(encoding="utf-8") as source:
        return json.load(source)


def verify_current_host(
    report: dict,
    expected_revision: str | None = None,
    verify_git_revision: bool = True,
) -> None:
    actual_host = subprocess.run(
        ["hostname", "-f"], check=True, capture_output=True, text=True
    ).stdout.strip().lower()
    if actual_host != DESIGNATED_HOST:
        raise ValueError(f"release benchmark must run on {DESIGNATED_HOST}; current host is {actual_host}")
    work_dir = Path(report["environment"].get("workDir", ""))
    if not work_dir.is_dir():
        raise ValueError(f"report work directory does not exist: {work_dir}")
    filesystem = subprocess.run(
        ["stat", "-f", "-c", "%T", str(work_dir)], check=True, capture_output=True, text=True
    ).stdout.strip().lower()
    if filesystem != DESIGNATED_FILESYSTEM:
        raise ValueError(f"release benchmark work directory must use XFS; current filesystem is {filesystem}")
    if report["environment"].get("workDirFileSystem", "").lower() != filesystem:
        raise ValueError("report filesystem does not match the current work directory filesystem")
    if verify_git_revision:
        actual_revision = subprocess.run(
            ["git", "rev-parse", "HEAD"], check=True, capture_output=True, text=True
        ).stdout.strip()
        if report.get("revision") != actual_revision:
            raise ValueError(
                f"report source revision {report.get('revision')} does not match checkout {actual_revision}"
            )
        if expected_revision is not None and actual_revision != expected_revision:
            raise ValueError(f"checkout revision {actual_revision} does not match expected {expected_revision}")


def write_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    aggregate_parser = commands.add_parser("aggregate", help="aggregate isolated condition reports")
    aggregate_parser.add_argument("--report-dir", type=Path, required=True)
    aggregate_parser.add_argument("--output", type=Path, required=True)
    aggregate_parser.add_argument("--repeats", type=int, choices=(3, 10), default=3)
    aggregate_parser.add_argument("--conditions-file", type=Path)
    aggregate_parser.add_argument("--allow-external-revision", action="store_true")
    baseline_parser = commands.add_parser("baseline", help="derive baseline medians from a full report")
    baseline_parser.add_argument("--report", type=Path, required=True)
    baseline_parser.add_argument("--output", type=Path, required=True)
    baseline_parser.add_argument(
        "--reference-kind", choices=("unverified", "approved-release", "green-main"), default="unverified"
    )
    baseline_parser.add_argument("--reference-ref")
    baseline_parser.add_argument("--approval-reason")
    baseline_parser.add_argument(
        "--allow-external-revision",
        action="store_true",
        help="validate designated host and filesystem without requiring the report revision to equal HEAD",
    )
    check_parser = commands.add_parser("check", help="check a designated-host report against the baseline")
    check_parser.add_argument("--report", type=Path, required=True)
    check_parser.add_argument("--baseline", type=Path, required=True)
    check_parser.add_argument("--expected-revision", required=True)
    committed_parser = commands.add_parser(
        "check-committed", help="validate a fresh report committed with no later source changes"
    )
    committed_parser.add_argument("--report", type=Path, required=True)
    committed_parser.add_argument("--baseline", type=Path, required=True)
    committed_parser.add_argument("--current-revision", required=True)
    committed_parser.add_argument("--require-statistical-analysis", action="store_true")
    committed_parser.add_argument(
        "--evidence-root", type=Path, default=Path("benchmark-results/paired-release")
    )
    analysis_parser = commands.add_parser("analyze", help="analyze a paired screening or confirmation run")
    analysis_parser.add_argument("--reference-report", type=Path, required=True)
    analysis_parser.add_argument("--candidate-report", type=Path, required=True)
    analysis_parser.add_argument("--stage", choices=("screen", "confirmation"), required=True)
    analysis_parser.add_argument("--conditions-file", type=Path)
    analysis_parser.add_argument("--manifest", type=Path, required=True)
    analysis_parser.add_argument("--output", type=Path, required=True)
    finalize_parser = commands.add_parser("finalize", help="apply fresh confirmation results to screening outcomes")
    finalize_parser.add_argument("--screen-analysis", type=Path, required=True)
    finalize_parser.add_argument("--confirmation-analysis", type=Path)
    finalize_parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "aggregate":
            repeats = list(range(1, args.repeats + 1))
            required_conditions = None
            if args.conditions_file:
                condition_data = load_json(args.conditions_file)
                required_conditions = set(condition_data.get("conditions", condition_data))
            report = aggregate_reports(args.report_dir, repeats, required_conditions)
            verify_current_host(report, verify_git_revision=not args.allow_external_revision)
            write_json(args.output, report)
            print(f"aggregated {len(report['results'])} isolated samples into {args.output}")
            return 0
        if args.command == "analyze":
            selected_conditions = None
            if args.conditions_file:
                condition_data = load_json(args.conditions_file)
                selected_conditions = condition_data.get("conditions", condition_data)
            reference_report = load_json(args.reference_report)
            candidate_report = load_json(args.candidate_report)
            manifest = load_json(args.manifest)
            validate_sampling_manifest(
                manifest,
                reference_report,
                candidate_report,
                args.stage,
                selected_conditions,
            )
            analysis = analyze_paired_reports(
                reference_report,
                candidate_report,
                args.stage,
                selected_conditions,
            )
            analysis["samplingManifest"] = manifest
            write_json(args.output, analysis)
            print(
                f"{analysis['stage']} analysis: {analysis['comparisonCount']} comparisons, "
                f"{analysis['summary']['REGRESSION']} regression, "
                f"{analysis['summary']['INCONCLUSIVE']} inconclusive; report: {args.output}"
            )
            if analysis["requiredConfirmationConditions"]:
                print(
                    "fresh confirmation conditions: "
                    + ", ".join(analysis["requiredConfirmationConditions"])
                )
            return 0
        if args.command == "finalize":
            confirmation = (
                load_json(args.confirmation_analysis) if args.confirmation_analysis else None
            )
            analysis = finalize_two_stage_analysis(load_json(args.screen_analysis), confirmation)
            write_json(args.output, analysis)
            print(
                f"final analysis: {analysis['comparisonCount']} comparisons, "
                f"{analysis['confirmedComparisonCount']} confirmed; {analysis['summary']}"
            )
            return 0
        report = load_json(args.report)
        if args.command == "baseline":
            verify_current_host(report, verify_git_revision=not args.allow_external_revision)
            baseline = build_baseline(report)
            baseline["referenceKind"] = args.reference_kind
            baseline["referenceRef"] = args.reference_ref
            if args.approval_reason:
                baseline["approvalReason"] = args.approval_reason
            write_json(args.output, baseline)
            print(f"created baseline from {len(report['results'])} samples: {args.output}")
            return 0
        baseline = load_json(args.baseline)
        if args.command == "check-committed":
            head = subprocess.run(["git", "rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()
            if head != args.current_revision:
                raise ValueError(f"checkout revision {head} does not match expected {args.current_revision}")
            source = report.get("revision", "")
            subprocess.run(["git", "merge-base", "--is-ancestor", source, args.current_revision], check=True)
            changed = subprocess.run(
                ["git", "diff", "--name-only", f"{source}..{args.current_revision}"],
                check=True,
                capture_output=True,
                text=True,
            ).stdout.splitlines()
            result = check_committed_report(
                report,
                baseline,
                args.current_revision,
                changed,
                args.require_statistical_analysis,
                args.evidence_root,
            )
            for line in result.passes:
                print(f"PASS {line}")
            for line in result.advisories:
                print(f"INFO {line}")
            for line in result.failures:
                print(f"FAIL {line}", file=sys.stderr)
            print(
                "committed benchmark check: "
                f"{len(result.passes)} passed, {len(result.failures)} failed, "
                f"{len(result.advisories)} informational"
            )
            return 1 if result.failures else 0
        verify_current_host(report, args.expected_revision)
        result = check_report(report, baseline, args.expected_revision)
        for line in result.passes:
            print(f"PASS {line}")
        for line in result.advisories:
            print(f"INFO {line}")
        for line in result.failures:
            print(f"FAIL {line}", file=sys.stderr)
        print(
            "benchmark check: "
            f"{len(result.passes)} passed, {len(result.failures)} failed, "
            f"{len(result.advisories)} informational"
        )
        return 1 if result.failures else 0
    except (OSError, ValueError, json.JSONDecodeError, subprocess.CalledProcessError) as error:
        print(f"release gate failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
