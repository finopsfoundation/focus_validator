#!/usr/bin/env python3
"""Benchmark FOCUS validation by stage (rules load, data load, rule checks).

The benchmark exercises the same code paths as the CLI, but reports the time
spent in each stage so changes in the DuckDB engine can be attributed. Run it
from two virtual environments that differ only in the DuckDB version to compare
releases:

    python benchmarks/benchmark_validation.py --data-file focus-1m.csv --runs 5

Results are printed as a table and, optionally, written as JSON.
"""

from __future__ import annotations

import argparse
import json
import platform
import statistics
import sys
import time
from pathlib import Path
from typing import Any, Dict, List

import duckdb

from focus_validator.config_objects.json_loader import JsonLoader
from focus_validator.data_loaders.data_loader import DataLoader
from focus_validator.rules.spec_rules import SpecRules
from focus_validator.validator import DEFAULT_VERSION_SETS_PATH

STAGES = ("rules_load_s", "data_load_s", "validate_s", "total_s")


def make_spec_rules(version: str, criteria: List[str]) -> SpecRules:
    return SpecRules(
        rule_set_path=DEFAULT_VERSION_SETS_PATH,
        rules_file_prefix="model-",
        rules_version=version,
        rules_file_suffix=".json",
        focus_dataset="CostAndUsage",
        filter_rules=None,
        rules_force_remote_download=False,
        rules_block_remote_download=False,
        allow_draft_releases=False,
        allow_prerelease_releases=False,
        column_namespace=None,
        applicability_criteria_list=criteria,
    )


def all_applicability_criteria(version: str) -> List[str]:
    """Read the criteria IDs from the model that would be used for `version`."""
    probe = make_spec_rules(version, [])
    model = JsonLoader.load_json_rules(probe.get_spec_rules_path())
    return list(model.get("ApplicabilityCriteria", {}).keys())


def run_once(path: Path, version: str, criteria: List[str]) -> Dict[str, Any]:
    started = time.perf_counter()

    rules = make_spec_rules(version, criteria)
    rules.load()
    rules_loaded = time.perf_counter()

    data = DataLoader(
        data_filename=str(path), column_types=rules.get_column_types()
    ).load()
    data_loaded = time.perf_counter()

    results = rules.validate(data, data_filename=str(path), data_row_count=len(data))
    validated = time.perf_counter()

    failed = sum(1 for result in results.by_rule_id.values() if not result["ok"])
    return {
        "rules_load_s": rules_loaded - started,
        "data_load_s": data_loaded - rules_loaded,
        "validate_s": validated - data_loaded,
        "total_s": validated - started,
        "rows": len(data),
        "columns": len(data.columns),
        "rules": len(results.by_rule_id),
        "failed_rules": failed,
    }


def median(values: List[float]) -> float:
    return statistics.median(values) if values else 0.0


def summarize(runs: List[Dict[str, Any]]) -> Dict[str, float]:
    summary: Dict[str, float] = {
        stage: median([run[stage] for run in runs]) for stage in STAGES
    }
    summary["rows"] = runs[0]["rows"]
    summary["columns"] = runs[0]["columns"]
    summary["rules"] = runs[0]["rules"]
    summary["failed_rules"] = runs[0]["failed_rules"]
    return summary


def format_summary(summary: Dict[str, float], runs: List[Dict[str, Any]]) -> str:
    lines = [
        f"rows: {summary['rows']:,}  columns: {summary['columns']}  "
        f"rules: {summary['rules']}  failed rules: {summary['failed_rules']}",
        "",
        "stage          median      min       max",
        "-------------- --------- --------- ---------",
    ]
    for stage in STAGES:
        values = [run[stage] for run in runs]
        lines.append(
            f"{stage:<14} {median(values):>8.2f}s "
            f"{min(values):>8.2f}s {max(values):>8.2f}s"
        )
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-file", required=True, type=Path)
    parser.add_argument(
        "--validate-version", default="1.2", help="FOCUS version to validate against"
    )
    parser.add_argument(
        "--runs", type=int, default=3, help="Number of timed runs (default: 3)"
    )
    parser.add_argument(
        "--no-all-criteria",
        action="store_true",
        help="Do not enable every applicability criterion (the CLI default)",
    )
    parser.add_argument("--json-out", type=Path, help="Write results to this file")
    args = parser.parse_args()

    if not args.data_file.is_file():
        parser.error(f"data file not found: {args.data_file}")

    criteria: List[str] = []
    if not args.no_all_criteria:
        criteria = all_applicability_criteria(args.validate_version)

    runs = [
        run_once(args.data_file, args.validate_version, criteria)
        for _ in range(args.runs)
    ]
    summary = summarize(runs)

    header = (
        f"FOCUS Validator benchmark\n"
        f"duckdb {duckdb.__version__} | python {platform.python_version()} | "
        f"{platform.system()} {platform.machine()}\n"
        f"file {args.data_file} ({args.data_file.stat().st_size / 1024 / 1024:.1f} MB)"
        f" | FOCUS {args.validate_version} | runs {args.runs}"
    )
    print(header)
    print()
    print(format_summary(summary, runs))

    if args.json_out:
        payload = {
            "duckdb_version": duckdb.__version__,
            "python_version": platform.python_version(),
            "platform": f"{platform.system()} {platform.machine()}",
            "data_file": str(args.data_file),
            "file_size_mb": args.data_file.stat().st_size / 1024 / 1024,
            "validate_version": args.validate_version,
            "runs": runs,
            "summary": summary,
        }
        args.json_out.write_text(json.dumps(payload, indent=2) + "\n")
        print(f"\nWrote {args.json_out}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
