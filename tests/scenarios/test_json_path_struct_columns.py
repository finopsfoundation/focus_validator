import json
import unittest
from unittest.mock import Mock

import duckdb

from focus_validator.config_objects.focus_to_duckdb_converter import (
    FormatJSONFormatGenerator,
    JSONCheckPathDistinctParentGenerator,
    JSONCheckPathKeyExistsGenerator,
    JSONCheckPathKeyStartsWithGenerator,
    JSONCheckPathKeyValueFormatGenerator,
    JSONCheckPathNotValueGenerator,
    JSONCheckPathNumericFormatGenerator,
    JSONCheckPathSameValueGenerator,
    JSONCheckPathTypeGenerator,
    JSONCheckPathUnitFormatGenerator,
    JSONCheckPathValueGenerator,
    JSONFormatNumericGenerator,
    JSONFormatStringGenerator,
    JSONFormatUnitGenerator,
)
from focus_validator.config_objects.rule import ModelRule

# One object that breaks every check below once
VALUE = {
    "Name": "other",
    "x_Ok": "1",
    "Bad": {"n": 1},
    "Num": "1e+5",
    "Unit": "bad unit!!",
    "Str": 5,
    "Elements": [
        {"Unit": "bad unit!!", "Num": "1e+5", "Str": 5, "Id": "a"},
        {"Unit": "Hours", "Num": "2", "Str": "s", "Id": "a"},
    ],
}

# The same shape with every check passing
VALID = {
    "Name": "expected",
    "x_Ok": "1",
    "Missing": "present",
    "Num": "2",
    "Unit": "Hours",
    "Str": "s",
    "Elements": [
        {"Unit": "Hours", "Num": "2", "Str": "s", "Id": "a"},
        {"Unit": "Hours", "Num": "3", "Str": "t", "Id": "b"},
    ],
}

# Params that differ for VALID (KeyValueFormat needs primitive values)
VALID_PARAMS = {
    JSONCheckPathKeyValueFormatGenerator: {"Path": "$.Elements[*]"},
    JSONCheckPathKeyStartsWithGenerator: {
        "Path": "$",
        "Prefix": "x_",
        "IgnoreKeys": ["Name", "Elements", "Missing", "Num", "Unit", "Str"],
    },
}

CASES = [
    (
        JSONCheckPathTypeGenerator,
        {"Path": "$.Elements[*].Str", "ExpectedType": "String"},
    ),
    (JSONCheckPathKeyValueFormatGenerator, {"Path": "$"}),
    (
        JSONCheckPathKeyStartsWithGenerator,
        {"Path": "$", "Prefix": "x_", "IgnoreKeys": ["Name", "Elements"]},
    ),
    (JSONCheckPathKeyExistsGenerator, {"Path": "$.Missing"}),
    (JSONCheckPathValueGenerator, {"Path": "$.Name", "Value": "expected"}),
    (JSONCheckPathNotValueGenerator, {"Path": "$.Name", "Value": "other"}),
    (JSONCheckPathNumericFormatGenerator, {"Path": "$.Elements[*].Num"}),
    (JSONCheckPathUnitFormatGenerator, {"Path": "$.Elements[*].Unit"}),
    (
        JSONCheckPathDistinctParentGenerator,
        {"ParentPath": "$.Elements[*]", "ChildPath": "Id", "ExpectedCount": 2},
    ),
    (JSONFormatStringGenerator, {"Path": "$.Elements[*].Str"}),
    (JSONFormatUnitGenerator, {"Path": "$.Elements[*].Unit"}),
    (JSONFormatNumericGenerator, {"Path": "$.Elements[*].Num"}),
    # Scalar paths take a separate SQL branch from array paths
    (JSONCheckPathNumericFormatGenerator, {"Path": "$.Num"}),
    (JSONCheckPathUnitFormatGenerator, {"Path": "$.Unit"}),
    (JSONFormatStringGenerator, {"Path": "$.Str"}),
    (JSONFormatUnitGenerator, {"Path": "$.Unit"}),
    (JSONFormatNumericGenerator, {"Path": "$.Num"}),
]


class TestJSONPathStructColumns(unittest.TestCase):
    """JSON path checks give a STRUCT column (e.g. Parquet) the same result as JSON text."""

    @classmethod
    def setUpClass(cls):
        cls.conn = duckdb.connect()
        for prefix, value in (("", VALUE), ("valid_", VALID)):
            text = json.dumps(value)
            cls.conn.execute(f"CREATE TABLE {prefix}text_t AS SELECT ? AS Tags", [text])
            cls.conn.execute(
                f"CREATE TABLE {prefix}struct_t AS "
                "SELECT json_transform(?, json_structure(?)) AS Tags",
                [text, text],
            )

    def _sql(self, generator_cls, **params):
        params.setdefault("ColumnName", "Tags")
        generator = generator_cls(rule=Mock(spec=ModelRule), rule_id="Tags-X", **params)
        return generator.generateSql()

    def _violations(self, generator_cls, table, **params):
        sql = self._sql(generator_cls, **params).get_requirement_sql()
        sql = sql.replace("{{table_name}}", table).replace("{table_name}", table)
        return self.conn.execute(sql).fetchone()[0]

    def _matching_rows(self, generator_cls, table, **params):
        predicate = self._sql(generator_cls, **params).get_predicate_sql()
        return self.conn.execute(
            f"SELECT COUNT(*) FROM {table} WHERE {predicate}"
        ).fetchone()[0]

    def test_struct_column_type(self):
        kind = self.conn.execute("SELECT typeof(Tags) FROM struct_t").fetchone()[0]
        self.assertTrue(kind.startswith("STRUCT("), kind)

    def test_path_checks_match_json_text(self):
        for generator_cls, params in CASES:
            with self.subTest(generator=generator_cls.__name__):
                text = self._violations(generator_cls, "text_t", **params)
                struct = self._violations(generator_cls, "struct_t", **params)
                self.assertEqual(text, 1)
                self.assertEqual(struct, text)

    def test_valid_struct_passes(self):
        for generator_cls, params in CASES:
            params = VALID_PARAMS.get(generator_cls, params)
            with self.subTest(
                generator=generator_cls.__name__, path=params.get("Path")
            ):
                self.assertEqual(
                    self._violations(generator_cls, "valid_text_t", **params), 0
                )
                self.assertEqual(
                    self._violations(generator_cls, "valid_struct_t", **params), 0
                )

    def test_condition_predicates_match_json_text(self):
        for generator_cls, params in CASES:
            with self.subTest(
                generator=generator_cls.__name__, path=params.get("Path")
            ):
                text = self._matching_rows(generator_cls, "text_t", **params)
                struct = self._matching_rows(generator_cls, "struct_t", **params)
                self.assertEqual(text, 0)
                self.assertEqual(struct, text)

    def test_varchar_list_keeps_string_elements(self):
        # A VARCHAR[] keeps its elements as JSON strings, as on dev
        conn = duckdb.connect()
        conn.execute("CREATE TABLE t AS SELECT ['1', '2'] AS Tags")
        for expected_type, violations in (("String", 0), ("Number", 1)):
            with self.subTest(expected_type=expected_type):
                sql = self._sql(
                    JSONCheckPathTypeGenerator, Path="$[*]", ExpectedType=expected_type
                )
                requirement = sql.get_requirement_sql().replace("{table_name}", "t")
                self.assertEqual(conn.execute(requirement).fetchone()[0], violations)
                rows = conn.execute(
                    f"SELECT COUNT(*) FROM t WHERE {sql.get_predicate_sql()}"
                ).fetchone()[0]
                self.assertEqual(rows, 1 - violations)

    def test_same_value_matches_json_text(self):
        params = {
            "ColumnAName": "Tags",
            "PathA": "$.Name",
            "ColumnBName": "Tags",
            "PathB": "$.x_Ok",
        }
        for table in ("text_t", "struct_t"):
            with self.subTest(table=table):
                generator = JSONCheckPathSameValueGenerator(
                    rule=Mock(spec=ModelRule), rule_id="Tags-X", **params
                )
                sql = generator.generateSql().get_requirement_sql()
                sql = sql.replace("{{table_name}}", table).replace(
                    "{table_name}", table
                )
                self.assertEqual(self.conn.execute(sql).fetchone()[0], 1)

    def test_format_json_format_accepts_struct(self):
        self.assertEqual(self._violations(FormatJSONFormatGenerator, "text_t"), 0)
        self.assertEqual(self._violations(FormatJSONFormatGenerator, "struct_t"), 0)

    def test_row_condition_filters_struct_rows(self):
        # Rule conditions (_apply_condition_to_table) keep the STRUCT type
        conn = duckdb.connect()
        conn.execute(
            "CREATE TABLE t AS SELECT * FROM (VALUES "
            "('Purchase', {'Unit': 'bad unit!!'}), "
            "('Usage', {'Unit': 'bad unit!!'})) v(ChargeCategory, Tags)"
        )
        for condition, violations in (
            (None, 2),
            ("ChargeCategory = 'Purchase'", 1),
            ("ChargeCategory = 'Tax'", 0),
        ):
            with self.subTest(condition=condition):
                generator = JSONCheckPathUnitFormatGenerator(
                    rule=Mock(spec=ModelRule),
                    rule_id="Tags-X",
                    ColumnName="Tags",
                    Path="$.Unit",
                )
                generator.row_condition_sql = condition
                sql = generator.generateSql().get_requirement_sql()
                sql = sql.replace("{{table_name}}", "t").replace("{table_name}", "t")
                self.assertEqual(conn.execute(sql).fetchone()[0], violations)

    def test_non_text_scalar_columns_are_not_json(self):
        # DATE, BLOB and INTEGER values do not become JSON documents
        conn = duckdb.connect()
        for name, value in (
            ("date_t", "DATE '2024-01-01'"),
            ("blob_t", "'{\"Missing\": 1}'::BLOB"),
            ("int_t", "5"),
        ):
            conn.execute(f"CREATE TABLE {name} AS SELECT {value} AS Tags")
            with self.subTest(table=name):
                sql = self._sql(JSONCheckPathKeyExistsGenerator, Path="$.Missing")
                requirement = sql.get_requirement_sql().replace("{table_name}", name)
                self.assertEqual(conn.execute(requirement).fetchone()[0], 0)
                rows = conn.execute(
                    f"SELECT COUNT(*) FROM {name} WHERE {sql.get_predicate_sql()}"
                ).fetchone()[0]
                self.assertEqual(rows, 0)

    def test_duckdb_map_column_is_read(self):
        # A native DuckDB MAP; polars loads a Parquet map as a list of structs
        conn = duckdb.connect()
        conn.execute("CREATE TABLE t AS SELECT MAP {'env': 'prod'} AS Tags")
        for path, violations in (("$.team", 1), ("$.env", 0)):
            with self.subTest(path=path):
                sql = self._sql(JSONCheckPathKeyExistsGenerator, Path=path)
                requirement = sql.get_requirement_sql().replace("{table_name}", "t")
                self.assertEqual(conn.execute(requirement).fetchone()[0], violations)


if __name__ == "__main__":
    unittest.main()
