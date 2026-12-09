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
    "Elements": [
        {"Unit": "bad unit!!", "Num": "1e+5", "Str": 5, "Id": "a"},
        {"Unit": "Hours", "Num": "2", "Str": "s", "Id": "a"},
    ],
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
]


class TestJSONPathStructColumns(unittest.TestCase):
    """JSON path checks give a STRUCT column (e.g. Parquet) the same result as JSON text."""

    @classmethod
    def setUpClass(cls):
        cls.conn = duckdb.connect()
        text = json.dumps(VALUE)
        cls.conn.execute("CREATE TABLE text_t AS SELECT ? AS Tags", [text])
        cls.conn.execute(
            "CREATE TABLE struct_t AS SELECT json_transform(?, json_structure(?)) AS Tags",
            [text, text],
        )

    def _violations(self, generator_cls, table, **params):
        params.setdefault("ColumnName", "Tags")
        generator = generator_cls(rule=Mock(spec=ModelRule), rule_id="Tags-X", **params)
        sql = generator.generateSql().get_requirement_sql()
        sql = sql.replace("{{table_name}}", table).replace("{table_name}", table)
        return self.conn.execute(sql).fetchone()[0]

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

    def test_map_column_is_read(self):
        conn = duckdb.connect()
        conn.execute("CREATE TABLE t AS SELECT MAP {'env': 'prod'} AS Tags")
        generator = JSONCheckPathKeyExistsGenerator(
            rule=Mock(spec=ModelRule),
            rule_id="Tags-X",
            ColumnName="Tags",
            Path="$.team",
        )
        sql = generator.generateSql().get_requirement_sql().replace("{table_name}", "t")
        self.assertEqual(conn.execute(sql).fetchone()[0], 1)


if __name__ == "__main__":
    unittest.main()
