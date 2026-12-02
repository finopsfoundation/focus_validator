from __future__ import annotations

import argparse
import io
import logging
import logging.config
import os
import subprocess
import sys
import time
from importlib import resources as ir
from typing import Any, Dict, NoReturn, Optional, Tuple

import yaml

from focus_validator.config_objects.conditions import (
    CONDITIONS_TERMS,
    LEGACY_CONDITIONS_TERMS,
    ConditionsTerms,
    conditions_terms,
    parse_conditions_arg,
    resolve_conditions,
)
from focus_validator.exceptions import RuleDependencyCycleError
from focus_validator.validator import (
    COLUMN_NAMESPACE_WARNING,
    DEFAULT_VERSION_SETS_PATH,
    Validator,
)

from .outputter.outputter_validation_graph import build_validation_graph


def setup_logging(config_path: str | None = None) -> None:
    """
    Tries, in order:
      1) explicit path argument
      2) LOGGING_CONFIG env var
      3) package resource: focus_validator/config/logging.yaml or .ini
      4) fallback basicConfig
    Supports YAML (dictConfig) and INI (fileConfig).
    """
    # 1) explicit path
    if config_path:
        _load_config_path(config_path)
        return

    # 2) env var
    env = os.getenv("LOGGING_CONFIG")
    if env:
        _load_config_path(env)
        return

    # 3) package resource (preferred location)
    for name in ("logging.yaml", "logging.yml", "logging.ini"):
        try:
            res = ir.files("focus_validator.config").joinpath(name)  # package path
            if res.is_file():
                if name.endswith((".yaml", ".yml")):
                    cfg = yaml.safe_load(res.read_text(encoding="utf-8"))
                    logging.config.dictConfig(cfg)
                    return
                else:
                    # INI can be read from a file-like object
                    logging.config.fileConfig(
                        io.StringIO(res.read_text(encoding="utf-8")),
                        defaults={"logfilename": os.getenv("APP_LOG", "app.log")},
                        disable_existing_loggers=False,
                    )
                    return
        except Exception:
            # try next candidate
            pass

    # 4) last-resort fallback
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname).1s %(name)s:%(lineno)d - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        force=True,
    )


def _load_config_path(path: str) -> None:
    if path.lower().endswith((".yaml", ".yml")):
        with open(path, "r", encoding="utf-8") as f:
            logging.config.dictConfig(yaml.safe_load(f))
    else:
        # If your INI uses args=(sys.stdout,), ensure sys is imported
        logging.config.fileConfig(
            path,
            defaults={"logfilename": os.getenv("APP_LOG", "app.log")},
            disable_existing_loggers=False,
        )


def _select_conditions_args(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> Tuple[ConditionsTerms, Optional[str], bool]:
    """Check the conditions options suit --validate-version.

    FOCUS 1.5 and later take --conditions and --show-conditions; earlier
    versions take --applicability-criteria and --show-applicability-criteria.
    Exits with a usage error if the other version's options are given.

    Returns (terms, conditions value, show conditions flag).
    """
    given = {
        CONDITIONS_TERMS.option: args.conditions,
        CONDITIONS_TERMS.show_option: args.show_conditions,
        LEGACY_CONDITIONS_TERMS.option: args.applicability_criteria,
        LEGACY_CONDITIONS_TERMS.show_option: args.show_applicability_criteria,
    }
    try:
        terms = conditions_terms(args.validate_version)
    except ValueError as e:
        if any(given.values()):
            parser.error(str(e))
        return LEGACY_CONDITIONS_TERMS, None, False

    if terms is CONDITIONS_TERMS:
        other, versions = LEGACY_CONDITIONS_TERMS, "FOCUS 1.5 and later use"
    else:
        other, versions = CONDITIONS_TERMS, "FOCUS versions before 1.5 use"
    for wrong, right in (
        (other.option, terms.option),
        (other.show_option, terms.show_option),
    ):
        if given[wrong]:
            parser.error(
                f"{wrong} does not apply to FOCUS {args.validate_version}. "
                f"{versions} {right}."
            )

    return terms, given[terms.option], bool(given[terms.show_option])


def _check_conditions_known(
    parser: argparse.ArgumentParser,
    validator: Validator,
    terms: ConditionsTerms,
    conditions_value: str,
    args: argparse.Namespace,
) -> None:
    """Exit with a usage error if a requested name is not in the model."""
    try:
        available = validator.get_conditions().keys()
    except ValueError:
        available = {}.keys()
    _, unknown = resolve_conditions(parse_conditions_arg(conditions_value), available)
    if unknown:
        parser.error(
            f"Unknown {terms.label} for FOCUS {args.validate_version}: "
            f"{', '.join(unknown)}. Run with {terms.show_option} to list them."
        )


def _exit_on_dependency_loop(error: RuleDependencyCycleError) -> NoReturn:
    """Report a dependency loop in the rules model and exit without a traceback."""
    logging.getLogger(__name__).error("Rules model has a dependency loop: %s", error)
    print(f"Error: {error}", file=sys.stderr)
    sys.exit(1)


def main() -> None:
    # Ensure UTF-8 encoding for stdout/stderr on Windows
    if sys.platform.startswith("win"):
        if hasattr(sys.stdout, "reconfigure"):
            try:
                sys.stdout.reconfigure(encoding="utf-8", errors="replace")
                sys.stderr.reconfigure(encoding="utf-8", errors="replace")
            except (AttributeError, OSError):
                pass

    setup_logging()
    log = logging.getLogger(__name__)

    log.info("=== FOCUS Validator Starting ===")
    log.info("Python version: %s", sys.version.split()[0])
    log.info("Command line: %s", " ".join(sys.argv))
    log.debug("Full arguments: %s", sys.argv)
    parser = argparse.ArgumentParser(description="FOCUS specification validator.")
    parser.add_argument(
        "--data-file",
        help="Path to the data file (CSV/Parquet) or '-' for stdin (default: stdin)",
        default="-",
        required=False,
    )
    parser.add_argument(
        "--data-format",
        help="Data format; overrides file extension detection for files "
        "(default: csv for stdin)",
        choices=["csv", "parquet"],
        default=None,
        required=False,
    )
    parser.add_argument(
        "--column-namespace",
        help=(
            "Validate columns named '<namespace>:<Column>' and ignore the rest. "
            "FOCUS conformant datasets do not namespace columns"
        ),
    )
    parser.add_argument(
        "--output-format", default="text", help="Path to the output report file"
    )
    parser.add_argument(
        "--supported-versions",
        action="store_true",
        default=False,
        help="Return the supported FOCUS versions for validation",
    )
    parser.add_argument(
        "--transitional",
        action="store_true",
        default=False,
        help="Allow transitional rules in validation",
    )
    parser.add_argument(
        "--validate-version", default="1.2", help="Version of FOCUS to validate against"
    )
    parser.add_argument(
        "--rule-set-path",
        default=DEFAULT_VERSION_SETS_PATH,
        help="Path to rules definitions",
    )
    parser.add_argument(
        "--output-type",
        default="console",
        help="What type of output you would like",
        choices=["console", "unittest", "web"],
    )
    parser.add_argument(
        "--output-destination",
        default=None,
        help="filename of where to output the rules",
    )
    parser.add_argument(
        "--focus-dataset",
        default="CostAndUsage",
        help="Specify which FOCUS datasets to validate against (CostAndUsage)",
    )
    parser.add_argument(
        "--filter-rules",
        default=None,
        help="Filter rules to only those whose rule ID starts with this string",
    )
    parser.add_argument(
        "--visualize",
        action="store_true",
        default=False,
        help="Generate and open visualization of validation results showing passed/failed checks and dependencies",
    )
    parser.add_argument(
        "--force-download",
        action="store_true",
        default=False,
        help="Force download the FOCUS spec JSON from GitHub for the specified version",
    )
    parser.add_argument(
        "--block-download",
        action="store_true",
        default=False,
        help="Block download of the FOCUS spec JSON from GitHub for the specified version",
    )
    parser.add_argument(
        "--allow-draft-releases",
        action="store_true",
        default=False,
        help="Allow downloading draft releases of the FOCUS spec JSON from GitHub",
    )
    parser.add_argument(
        "--allow-prerelease-releases",
        action="store_true",
        default=False,
        help="Allow downloading prerelease versions of the FOCUS spec JSON from GitHub",
    )
    parser.add_argument(
        "--applicability-criteria",
        default=None,
        help="FOCUS versions before 1.5: comma-separated list of applicability criteria to apply during validation (e.g., 'AVAILABILITY_ZONE_SUPPORTED,MULTIPLE_SUB_ACCOUNT_TYPES_SUPPORTED'). Use 'ALL' to include all available criteria.",
    )
    parser.add_argument(
        "--show-applicability-criteria",
        action="store_true",
        default=False,
        help="FOCUS versions before 1.5: show available applicability criteria for the specified FOCUS version and exit",
    )
    parser.add_argument(
        "--conditions",
        default=None,
        help="FOCUS 1.5 and later: comma-separated list of conditions to apply during validation (e.g., 'IncludesAvailabilityZones,IncludesTags'). Use 'ALL' to include all available conditions.",
    )
    parser.add_argument(
        "--show-conditions",
        action="store_true",
        default=False,
        help="FOCUS 1.5 and later: show available conditions for the specified FOCUS version and exit",
    )
    parser.add_argument(
        "--explain-mode",
        action="store_true",
        default=False,
        help="Generate SQL explanations for validation rules without executing validation or requiring input data",
    )
    parser.add_argument(
        "--transpile",
        type=str,
        default=None,
        choices=[
            "bigquery",
            "clickhouse",
            "databricks",
            "drill",
            "duckdb",
            "hive",
            "mysql",
            "oracle",
            "postgres",
            "presto",
            "redshift",
            "snowflake",
            "spark",
            "sqlite",
            "starrocks",
            "tableau",
            "teradata",
            "trino",
        ],
        help="In explain mode, transpile SQL queries to the specified target dialect. Only works with --explain-mode.",
    )
    parser.add_argument(
        "--show-violations",
        action="store_true",
        default=False,
        help="Include up to 2 sample lines of violations in the console output",
    )

    args = parser.parse_args()

    # Log parsed configuration
    log.info("Configuration parsed:")
    log.info("  Data file: %s", args.data_file)
    log.info("  Validation version: %s", args.validate_version)
    log.info("  Focus dataset: %s", args.focus_dataset)
    log.info("  Output type: %s", args.output_type)
    log.info("  Output destination: %s", args.output_destination)
    log.info("  Rule set path: %s", args.rule_set_path)
    log.info("  Transitional rules: %s", args.transitional)
    log.info("  Visualization: %s", args.visualize)
    log.info("  Explain mode: %s", args.explain_mode)
    if args.filter_rules:
        log.info("  Filter rules: %s", args.filter_rules)
    if args.column_namespace:
        log.info("  Column namespace: %s", args.column_namespace)
        print(
            "Warning: " + COLUMN_NAMESPACE_WARNING % args.column_namespace,
            file=sys.stderr,
        )
    terms, conditions_value, show_conditions = _select_conditions_args(parser, args)
    if conditions_value:
        log.info("  %s: %s", terms.label.capitalize(), conditions_value)

    # Validate argument combinations
    if args.explain_mode:
        if args.visualize:
            log.error("--explain-mode and --visualize cannot be used together")
            parser.error("--explain-mode and --visualize are incompatible options")
            sys.exit(1)
        log.info(
            "Explain mode enabled - data file will be ignored, no validation will be executed"
        )

    if args.transpile and not args.explain_mode:
        log.error("--transpile can only be used with --explain-mode")
        parser.error("--transpile requires --explain-mode")
        sys.exit(1)

    if args.output_type != "console" and args.output_destination is None:
        log.error("Output destination required for output type: %s", args.output_type)
        parser.error("--output-destination required {}".format(args.output_type))
        sys.exit(1)

    validator = Validator(
        data_filename=args.data_file,
        data_format=args.data_format,
        rule_set_path=args.rule_set_path,
        rules_version=args.validate_version,
        output_type=args.output_type,
        output_destination=args.output_destination,
        column_namespace=args.column_namespace,
        focus_dataset=args.focus_dataset,
        filter_rules=args.filter_rules,
        rules_force_remote_download=args.force_download,
        rules_block_remote_download=args.block_download,
        allow_draft_releases=args.allow_draft_releases,
        allow_prerelease_releases=args.allow_prerelease_releases,
        conditions=conditions_value,
        explain_mode=args.explain_mode,
        transpile_dialect=args.transpile,
        show_violations=args.show_violations,
    )
    if conditions_value and not args.supported_versions:
        _check_conditions_known(parser, validator, terms, conditions_value, args)

    if args.supported_versions:
        log.info("Retrieving supported versions...")
        local, remote = validator.get_supported_versions()
        log.info("Local versions: %s", local)
        log.info("Remote versions: %s", remote)
        print("Supported local versions:", local)
        print("Supported remote versions:", remote)
    elif show_conditions:
        log.info("Retrieving %s for version %s...", terms.label, args.validate_version)
        try:
            conditions = validator.get_conditions()
            print(
                "Available {} for FOCUS version {}:".format(
                    terms.label, args.validate_version
                )
            )
            print(f"{terms.id_header}\tDescription")
            for condition_id, condition_data in conditions.items():
                if isinstance(condition_data, dict) and "Description" in condition_data:
                    description = condition_data["Description"]
                else:
                    description = str(condition_data)
                print(f"{condition_id}\t{description}")
        except Exception as e:
            log.error("Failed to retrieve %s: %s", terms.label, str(e))
            print(f"Error: {e}")
            sys.exit(1)
    elif args.explain_mode:
        log.info("Running in explain mode - generating SQL explanations...")
        startTime = time.time()
        try:
            explain_results = validator.explain()
            duration = time.time() - startTime
            log.info("SQL explanation generation completed in %.3f seconds", duration)

            # Output the results
            validator.print_sql_explanations(explain_results, verbose=False)

        except RuleDependencyCycleError as e:
            _exit_on_dependency_loop(e)
        except Exception as e:
            duration = time.time() - startTime
            log.error("Explain mode failed after %.3f seconds: %s", duration, str(e))
            raise
    else:
        log.info("Starting validation process...")
        startTime = time.time()
        try:
            results = validator.validate()
            duration = time.time() - startTime
            log.info("Validation completed in %.3f seconds", duration)

        except RuleDependencyCycleError as e:
            _exit_on_dependency_loop(e)
        except Exception as e:
            duration = time.time() - startTime
            log.error("Validation failed after %.3f seconds: %s", duration, str(e))
            raise

        if args.visualize:
            filename = "visualize"
            log.info("Generating visualization: %s", filename)
            try:
                # Get plan and sql_map from validator
                plan = validator.spec_rules.plan
                # For now, pass empty sql_map since we removed it from the return
                sql_map: Dict[str, Any] = {}
                g = build_validation_graph(plan=plan, results=results, sql_map=sql_map)
                g.render(filename, cleanup=True)

                log.info("Visualization generated successfully: %s", filename)

                # Open visualization
                if os.name == "nt":  # Windows
                    log.debug("Opening visualization with Windows default handler")
                    os.startfile(f"{filename}.svg")  # type: ignore
                elif os.name == "posix":  # macOS and Linux
                    openCmd = (
                        ["open", f"{filename}.svg"]
                        if sys.platform == "darwin"
                        else ["xdg-open", f"{filename}.svg"]
                    )
                    log.debug("Opening visualization with command: %s", openCmd)
                    subprocess.run(openCmd)

            except Exception as e:
                log.error("Failed to generate visualization: %s", str(e))
                print(f"Failed to generate visualization: {e}")

    log.info("=== FOCUS Validator Finished ===")


if __name__ == "__main__":
    main()
