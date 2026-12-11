import datetime
import unittest
from unittest.mock import Mock

import duckdb
import polars as pl
from helper import SpecRulesFromData, load_rule_data_from_file

from focus_validator.config_objects.focus_to_duckdb_converter import (
    FormatJSONGenerator,
    TypeJSONCheckGenerator,
)
from focus_validator.config_objects.rule import ModelRule


def _rule(check_function, keyword_text, condition=None, requirement=None):
    return {
        "Function": "Format" if check_function == "FormatJSON" else "Type",
        "Reference": "Tags",
        "EntityType": "Column",
        "Notes": "",
        "ModelVersionIntroduced": "1.4",
        "Status": "Active",
        "ApplicabilityCriteria": [],
        "Type": "Static",
        "ValidationCriteria": {
            "MustSatisfy": keyword_text,
            "Keyword": "MUST",
            "Requirement": requirement
            or {"CheckFunction": check_function, "ColumnName": "Tags"},
            "Condition": condition or {},
            "Dependencies": [],
        },
    }


def _spec_rules(model_rules):
    rule_data = load_rule_data_from_file("base_rule_data.json")
    rule_data["ModelDatasets"] = {"CostAndUsage": {"ModelRules": list(model_rules)}}
    rule_data["ModelRules"] = model_rules
    spec_rules = SpecRulesFromData(
        rule_data=rule_data,
        focus_dataset="CostAndUsage",
        filter_rules=None,
        applicability_criteria_list=["ALL"],
    )
    spec_rules.load()
    return spec_rules


class TestJSONStructColumns(unittest.TestCase):
    """FormatJSON and TypeJSON accept STRUCT columns (e.g. Parquet maps) as JSON."""

    def setUp(self):
        self.spec_rules = _spec_rules(
            {
                "Tags-C-001-M": _rule("FormatJSON", "Tags MUST be valid JSON format."),
                "Tags-C-002-M": _rule("TypeJSON", "Tags MUST be of type JSON."),
            }
        )

    def _assert_all(self, df, ok, violations=None):
        results = self.spec_rules.validate(focus_data=df)
        for rule_id in ("Tags-C-001-M", "Tags-C-002-M"):
            with self.subTest(rule_id=rule_id):
                rule_result = results.by_rule_id[rule_id]
                self.assertEqual(rule_result.get("ok"), ok, f"Got: {rule_result}")
                if violations is not None:
                    self.assertEqual(rule_result["details"]["violations"], violations)

    def test_struct_column_passes(self):
        df = pl.DataFrame({"Tags": [{"env": "prod", "team": "ml"}, None]})
        self._assert_all(df, ok=True)

    def test_invalid_json_text_fails(self):
        df = pl.DataFrame({"Tags": ['{"env": "prod"}', "{bad"]})
        self._assert_all(df, ok=False, violations=1)

    def test_binary_column_fails(self):
        # DuckDB casts any BLOB to a JSON string; that must not count as JSON
        df = pl.DataFrame({"Tags": pl.Series([b"{bad"], dtype=pl.Binary)})
        self._assert_all(df, ok=False, violations=1)

    def test_date_column_fails(self):
        # DuckDB casts any DATE to a JSON string; that must not count as JSON
        df = pl.DataFrame({"Tags": [datetime.date(2024, 1, 1)]})
        self._assert_all(df, ok=False, violations=1)


class TestJSONMapColumn(unittest.TestCase):
    """A DuckDB MAP column (Polars has no MAP type) passes FormatJSON and TypeJSON."""

    def test_map_column_passes(self):
        conn = duckdb.connect()
        conn.execute(
            "CREATE TABLE t AS SELECT MAP {'env': 'prod'} AS Tags "
            "UNION ALL SELECT NULL"
        )
        for generator_cls in (FormatJSONGenerator, TypeJSONCheckGenerator):
            with self.subTest(generator=generator_cls.__name__):
                generator = generator_cls(
                    rule=Mock(spec=ModelRule), rule_id="Tags-MAP", ColumnName="Tags"
                )
                sql = generator.generateSql()
                requirement = sql.get_requirement_sql().replace("{table_name}", "t")
                self.assertEqual(conn.execute(requirement).fetchone()[0], 0)
                matched = conn.execute(
                    f"SELECT COUNT(*) FROM t WHERE {sql.get_predicate_sql()}"
                ).fetchone()[0]
                self.assertEqual(matched, 1)


class TestTypeJSONCondition(unittest.TestCase):
    """A TypeJSON condition matches STRUCT rows, so the requirement is checked."""

    def test_condition_matches_struct_rows(self):
        spec_rules = _spec_rules(
            {
                "Tags-C-003-M": _rule(
                    "CheckValue",
                    "When Tags is JSON, Env MUST be prod.",
                    condition={"CheckFunction": "TypeJSON", "ColumnName": "Tags"},
                    requirement={
                        "CheckFunction": "CheckValue",
                        "ColumnName": "Env",
                        "Value": "prod",
                    },
                )
            }
        )
        df = pl.DataFrame(
            {
                "Tags": [{"team": "ml"}, {"team": "ops"}, None],
                "Env": ["prod", "dev", "dev"],
            }
        )
        results = spec_rules.validate(focus_data=df)
        rule_result = results.by_rule_id["Tags-C-003-M"]
        self.assertFalse(rule_result.get("ok"), f"Got: {rule_result}")
        self.assertEqual(rule_result["details"]["violations"], 1)


if __name__ == "__main__":
    unittest.main()
