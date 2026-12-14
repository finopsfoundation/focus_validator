"""Comprehensive tests for DuckDB SQL generators.

This module tests the SQL generation capabilities of various DuckDB check generators
using real rule configurations similar to those found in FOCUS specifications.
"""

import unittest
from unittest.mock import Mock, patch, MagicMock
from types import SimpleNamespace
import json
import sys

# Mock duckdb since it might not be available in test environment
sys.modules['duckdb'] = MagicMock()

from focus_validator.config_objects.focus_to_duckdb_converter import (
    # Core classes
    DuckDBColumnCheck,
    DuckDBCheckGenerator,
    SQLQuery,  # Add SQLQuery import
    
    # Type generators
    TypeDecimalCheckGenerator,
    TypeStringCheckGenerator,
    TypeJSONCheckGenerator,
    TypeDateTimeGenerator,
    
    # Format generators
    FormatNumericGenerator,
    FormatStringGenerator,
    FormatDateTimeGenerator,
    FormatBillingCurrencyCodeGenerator,
    FormatJSONGenerator,
    FormatCurrencyGenerator,
    CheckJSONSchemaGenerator,
    FocusToDuckDBSchemaConverter,
    
    # Value check generators
    CheckValueGenerator,
    CheckNotValueGenerator,
    CheckRegexMatchGenerator,
    CheckStringEndsWithGenerator,
    CheckSameValueGenerator,
    CheckNotSameValueGenerator,
    CheckGreaterOrEqualGenerator,
    CheckGreaterThanGenerator,
    CheckLessOrEqualGenerator,
    CheckColumnComparisonGenerator,
    CheckNoDuplicatesGenerator,
    
    # Column comparison generators
    ColumnByColumnEqualsColumnValueGenerator,
    
    # Advanced generators
    CheckDistinctCountGenerator,
    CheckModelRuleGenerator,
    CompositeBaseRuleGenerator,
    JSONCheckPathNumericFormatGenerator,
    
    # Utility functions
    _compact_json
)
from focus_validator.config_objects.rule import ModelRule, ValidationCriteria


def _extract_sql(sql_result):
    """Helper function to extract SQL from both string and SQLQuery returns."""
    if isinstance(sql_result, SQLQuery):
        return sql_result.get_requirement_sql()
    return sql_result


class TestDuckDBColumnCheck(unittest.TestCase):
    """Test the DuckDBColumnCheck data structure."""
    
    def setUp(self):
        """Set up test fixtures."""
        self.mock_rule = Mock(spec=ModelRule)
        self.mock_rule.rule_id = "TEST-001"
        self.mock_rule.function = "TypeDecimal"
    
    def test_basic_column_check_creation(self):
        """Test basic DuckDBColumnCheck creation."""
        check = DuckDBColumnCheck(
            rule_id="TEST-001",
            rule=self.mock_rule,
            check_type="type_decimal",
            check_sql="SELECT COUNT(*) AS violations FROM test",
            error_message="Type validation failed",
            nested_checks=[]
        )
        
        self.assertEqual(check.rule_id, "TEST-001")
        self.assertEqual(check.rule, self.mock_rule)
        self.assertEqual(check.checkType, "type_decimal")
        self.assertEqual(check.checkSql, "SELECT COUNT(*) AS violations FROM test")
        self.assertEqual(check.errorMessage, "Type validation failed")
        self.assertEqual(check.nestedChecks, [])
        self.assertEqual(check.exec_mode, "requirement")
        
    def test_column_check_with_metadata(self):
        """Test DuckDBColumnCheck with metadata."""
        meta = {"generator": "TypeDecimal", "column": "ListUnitPrice"}
        
        check = DuckDBColumnCheck(
            rule_id="TEST-002",
            rule=self.mock_rule,
            check_type="type_decimal",
            check_sql="SELECT COUNT(*) AS violations FROM test",
            error_message="Validation failed",
            nested_checks=None,
            meta=meta,
            exec_mode="condition"
        )
        
        self.assertEqual(check.meta, meta)
        self.assertEqual(check.exec_mode, "condition")
        self.assertEqual(check.nestedChecks, [])


class TestTypeDecimalGenerator(unittest.TestCase):
    """Test TypeDecimal SQL generation for FOCUS ListUnitPrice rule."""
    
    def setUp(self):
        """Set up test fixtures with real FOCUS rule structure."""
        # Create a ModelRule similar to the ListUnitPrice example
        self.rule_data = {
            "Function": "Type",
            "Reference": "ListUnitPrice", 
            "EntityType": "Column",
            "Notes": "",
            "ModelVersionIntroduced": "1.2",
            "Status": "Active",
            "ApplicabilityCriteria": [],
            "Type": "Static",
            "ValidationCriteria": {
                "MustSatisfy": "ListUnitPrice MUST be of type Decimal.",
                "Keyword": "MUST",
                "Requirement": {
                    "CheckFunction": "TypeDecimal",
                    "ColumnName": "ListUnitPrice"
                },
                "Condition": {},
                "Dependencies": []
            }
        }
        
        # Create ValidationCriteria
        self.validation_criteria = ValidationCriteria(
            MustSatisfy=self.rule_data["ValidationCriteria"]["MustSatisfy"],
            Keyword=self.rule_data["ValidationCriteria"]["Keyword"],
            Requirement=self.rule_data["ValidationCriteria"]["Requirement"],
            Condition=self.rule_data["ValidationCriteria"]["Condition"],
            Dependencies=self.rule_data["ValidationCriteria"]["Dependencies"]
        )
        
        # Create ModelRule 
        self.mock_rule = Mock(spec=ModelRule)
        self.mock_rule.rule_id = "ListUnitPrice-C-001-M"
        self.mock_rule.function = self.rule_data["Function"]
        self.mock_rule.validation_criteria = self.validation_criteria
        
        # Create generator with required parameters
        self.generator = TypeDecimalCheckGenerator(
            rule=self.mock_rule,
            rule_id="ListUnitPrice-C-001-M",
            ColumnName="ListUnitPrice"
        )
    
    def test_type_decimal_sql_generation(self):
        """Test SQL generation for TypeDecimal check."""
        sql_result = self.generator.generateSql()
        sql = _extract_sql(sql_result)
        
        # Verify SQL structure
        self.assertIn("WITH invalid AS", sql)
        self.assertIn("SELECT 1", sql)
        self.assertIn("FROM {table_name}", sql)
        self.assertIn("WHERE ListUnitPrice IS NOT NULL", sql)
        self.assertIn("typeof(ListUnitPrice) NOT IN ('DECIMAL', 'DOUBLE', 'FLOAT')", sql)
        self.assertIn("COUNT(*) AS violations", sql)
        self.assertIn("CASE WHEN COUNT(*) > 0", sql)
        
        # Verify error message
        self.assertIn("ListUnitPrice MUST be of type DECIMAL, DOUBLE, or FLOAT", sql)
        
    def test_type_decimal_check_type(self):
        """Test check type identification."""
        check_type = self.generator.getCheckType()
        self.assertEqual(check_type, "type_decimal")
        
    def test_type_decimal_with_custom_error_message(self):
        """Test TypeDecimal with custom error message."""
        self.generator.errorMessage = "Custom decimal validation failed"
        sql_result = self.generator.generateSql()
        sql = _extract_sql(sql_result)
        
        self.assertIn("Custom decimal validation failed", sql)
        
    def test_required_keys_validation(self):
        """Test that required keys are properly defined."""
        self.assertEqual(self.generator.REQUIRED_KEYS, {"ColumnName"})


class TestTypeStringGenerator(unittest.TestCase):
    """Test TypeString SQL generation."""
    
    def setUp(self):
        """Set up TypeString generator."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "BillingAccountId-TYPE-001"
        
        self.generator = TypeStringCheckGenerator(
            rule=mock_rule,
            rule_id="BillingAccountId-TYPE-001",
            ColumnName="BillingAccountId"
        )
        
    def test_type_string_sql_generation(self):
        """Test SQL generation for TypeString check."""
        sql_result = self.generator.generateSql()
        sql = _extract_sql(sql_result)
        
        # Verify SQL structure for string type validation
        self.assertIn("WITH invalid AS", sql)
        self.assertIn("BillingAccountId IS NOT NULL", sql)
        self.assertIn("typeof(BillingAccountId) != 'VARCHAR'", sql)
        self.assertIn("BillingAccountId MUST be of type VARCHAR", sql)
        
    def test_type_string_check_type(self):
        """Test check type identification."""
        check_type = self.generator.getCheckType()
        self.assertEqual(check_type, "type_string")


class TestTypeJSONGenerator(unittest.TestCase):
    """Test TypeJSON SQL generation."""

    def setUp(self):
        """Set up TypeJSON generator."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "Tags-TYPE-JSON-001"

        self.generator = TypeJSONCheckGenerator(
            rule=mock_rule,
            rule_id="Tags-TYPE-JSON-001",
            ColumnName="Tags"
        )

    def test_type_json_sql_generation(self):
        """Test SQL generation for TypeJSON check."""
        sql_result = self.generator.generateSql()
        sql = _extract_sql(sql_result)

        self.assertIn("WITH invalid AS", sql)
        self.assertIn("Tags IS NOT NULL", sql)
        self.assertIn("NOT json_valid(CASE WHEN", sql)
        self.assertIn("ELSE CAST(Tags AS VARCHAR) END)", sql)
        self.assertIn("Tags MUST be of type JSON", sql)

    def test_type_json_check_type(self):
        """Test check type identification."""
        check_type = self.generator.getCheckType()
        self.assertEqual(check_type, "type_json")


class TestCheckValueGenerator(unittest.TestCase):
    """Test CheckValue SQL generation for exact value matching."""
    
    def setUp(self):
        """Set up CheckValue generator."""
        self.mock_rule = Mock(spec=ModelRule)
        self.mock_rule.rule_id = "TEST-CHECK-VALUE"
        
    def test_check_value_with_string_value(self):
        """Test CheckValue with string value."""
        generator = CheckValueGenerator(
            rule=self.mock_rule,
            rule_id="TEST-CHECK-VALUE",
            ColumnName="Currency",
            Value="USD"
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        
        self.assertIn("WITH invalid AS", sql)
        self.assertIn("Currency != 'USD'", sql)
        self.assertIn("Currency MUST equal ''USD''", sql)
        
    def test_check_value_with_null_value(self):
        """Test CheckValue with NULL value."""
        generator = CheckValueGenerator(
            rule=self.mock_rule,
            rule_id="TEST-CHECK-VALUE-NULL",
            ColumnName="OptionalField",
            Value=None
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        
        self.assertIn("OptionalField IS NOT NULL", sql)
        self.assertIn("OptionalField MUST be NULL", sql)
        
    def test_check_value_with_numeric_value(self):
        """Test CheckValue with numeric value."""
        generator = CheckValueGenerator(
            rule=self.mock_rule,
            rule_id="TEST-CHECK-VALUE-NUM",
            ColumnName="Version",
            Value=1.0
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        
        self.assertIn("Version != '1.0'", sql)
        self.assertIn("Version MUST equal ''1.0''", sql)
        
    def test_check_value_sql_injection_prevention(self):
        """Test that single quotes are properly escaped."""
        generator = CheckValueGenerator(
            rule=self.mock_rule,
            rule_id="TEST-CHECK-VALUE-INJECT",
            ColumnName="TestField",
            Value="O'Reilly"
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        
        # Single quotes should be escaped
        self.assertIn("O''Reilly", sql)


class TestCheckRegexMatchGenerator(unittest.TestCase):
    """Test CheckRegexMatch SQL generation."""

    def setUp(self):
        """Set up CheckRegexMatch generator."""
        self.mock_rule = Mock(spec=ModelRule)
        self.mock_rule.rule_id = "TEST-CHECK-REGEX"

    def test_check_regex_match_sql_generation(self):
        """Test CheckRegexMatch emits regex validation SQL."""
        generator = CheckRegexMatchGenerator(
            rule=self.mock_rule,
            rule_id="TEST-CHECK-REGEX",
            ColumnName="ContractCommitmentDurationType",
            Pattern="^[1-9][0-9]*\\s+(Day|Days)$"
        )

        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)

        self.assertIn("WITH invalid AS", sql)
        self.assertIn("ContractCommitmentDurationType IS NOT NULL", sql)
        self.assertIn(
            "NOT regexp_matches(CAST(ContractCommitmentDurationType AS VARCHAR), '^[1-9][0-9]*\\s+(Day|Days)$')",
            sql,
        )
        self.assertIn("ContractCommitmentDurationType MUST match regex", sql)

    def test_check_regex_match_check_type(self):
        """Test CheckRegexMatch check type identification."""
        generator = CheckRegexMatchGenerator(
            rule=self.mock_rule,
            rule_id="TEST-CHECK-REGEX",
            ColumnName="ContractCommitmentDurationType",
            Pattern="^[1-9][0-9]*\\s+(Day|Days)$"
        )

        self.assertEqual(generator.getCheckType(), "check_regex_match")


class TestCheckStringEndsWithGenerator(unittest.TestCase):
    """Test CheckStringEndsWith SQL generation."""

    def setUp(self):
        """Set up CheckStringEndsWith generator."""
        self.mock_rule = Mock(spec=ModelRule)
        self.mock_rule.rule_id = "TEST-CHECK-ENDSWITH"

    def test_check_string_endswith_sql_generation(self):
        """Test CheckStringEndsWith emits suffix validation SQL."""
        generator = CheckStringEndsWithGenerator(
            rule=self.mock_rule,
            rule_id="TEST-CHECK-ENDSWITH",
            ColumnName="ContractCommitmentDurationType",
            Value="Years"
        )

        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)

        self.assertIn("WITH invalid AS", sql)
        self.assertIn("ContractCommitmentDurationType IS NOT NULL", sql)
        self.assertIn(
            "NOT ends_with(CAST(ContractCommitmentDurationType AS VARCHAR), 'Years')",
            sql,
        )
        self.assertIn("ContractCommitmentDurationType MUST end with ''Years''", sql)

    def test_check_string_endswith_check_type(self):
        """Test CheckStringEndsWith check type identification."""
        generator = CheckStringEndsWithGenerator(
            rule=self.mock_rule,
            rule_id="TEST-CHECK-ENDSWITH",
            ColumnName="ContractCommitmentDurationType",
            Value="Years"
        )

        self.assertEqual(generator.getCheckType(), "check_string_ends_with")


class TestDateTimeTypeNames(unittest.TestCase):
    """Test that datetime generators accept all DuckDB datetime type names."""

    def test_datetime_generators_accept_nanosecond_timestamptz(self):
        """Both SQL modes must accept TIMESTAMPTZ_NS from DuckDB 2.x."""
        mock_rule = Mock(spec=ModelRule)

        for generator_class, rule_id in (
            (TypeDateTimeGenerator, "TYPE-DATETIME-001"),
            (FormatDateTimeGenerator, "FORMAT-DATETIME-001"),
        ):
            generator = generator_class(
                rule=mock_rule,
                rule_id=rule_id,
                ColumnName="BillingPeriodStart",
            )
            sql_result = generator.generateSql()

            self.assertIsInstance(sql_result, SQLQuery)
            self.assertIn("'TIMESTAMPTZ_NS'", sql_result.requirement_sql)
            self.assertIn("'TIMESTAMPTZ_NS'", sql_result.predicate_sql)


class TestFormatGenerators(unittest.TestCase):
    """Test various format validation generators."""
    
    def test_format_numeric_generator(self):
        """Test FormatNumeric SQL generation."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "FORMAT-NUMERIC-001"
        
        generator = FormatNumericGenerator(
            rule=mock_rule,
            rule_id="FORMAT-NUMERIC-001",
            ColumnName="Amount"
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        
        self.assertIn("WITH invalid AS", sql)
        self.assertIn("Amount IS NOT NULL", sql)
        # Should validate numeric format (no currency symbols, proper decimal places)
        
    def test_format_datetime_generator(self):
        """Test FormatDateTime SQL generation."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "FORMAT-DATETIME-001"
        
        generator = FormatDateTimeGenerator(
            rule=mock_rule,
            rule_id="FORMAT-DATETIME-001",
            ColumnName="BillingPeriodStart"
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        
        self.assertIn("WITH invalid AS", sql)
        self.assertIn("BillingPeriodStart IS NOT NULL", sql)
        # Should validate ISO 8601 datetime format
        
    def test_format_currency_code_generator(self):
        """Test FormatBillingCurrencyCode SQL generation."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "FORMAT-CURRENCY-001"
        
        generator = FormatBillingCurrencyCodeGenerator(
            rule=mock_rule,
            rule_id="FORMAT-CURRENCY-001",
            ColumnName="BillingCurrency"
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        
        self.assertIn("WITH invalid AS", sql)
        self.assertIn("BillingCurrency IS NOT NULL", sql)
        # Should validate against ISO 4217 currency codes

    def test_format_json_generator_returns_sql_query(self):
        """Test FormatJSON SQL generation and predicate support."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "FORMAT-JSON-001"

        generator = FormatJSONGenerator(
            rule=mock_rule,
            rule_id="FORMAT-JSON-001",
            ColumnName="Tags",
        )

        sql_result = generator.generateSql()

        self.assertIsInstance(sql_result, SQLQuery)
        self.assertIn("WITH invalid AS", sql_result.get_requirement_sql())
        self.assertIn("Tags IS NOT NULL", sql_result.get_requirement_sql())
        self.assertIn("NOT json_valid(CASE WHEN", sql_result.get_requirement_sql())
        self.assertIn("AND json_valid(CASE WHEN", sql_result.get_predicate_sql())

    def test_format_json_generator_applies_row_condition_to_predicate(self):
        """Test FormatJSON predicate SQL includes row-level conditions."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "FORMAT-JSON-002"

        generator = FormatJSONGenerator(
            rule=mock_rule,
            rule_id="FORMAT-JSON-002",
            ColumnName="Tags",
            row_condition_sql="ProviderName = 'AWS'",
        )

        predicate = generator.generatePredicate()

        self.assertIsNotNone(predicate)
        self.assertIn("ProviderName = 'AWS'", predicate)

    def test_leaf_generators_apply_row_condition_to_predicate(self):
        """All leaf generators bake the row condition into their predicate SQL.

        FormatJSON established this pattern; it is now uniform across leaf
        generators so a check used in condition mode only matches rows within
        its declared scope. See the matching FormatJSON test above.
        """
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "ROW-COND-PREDICATE"
        row_condition = "ProviderName = 'AWS'"

        generators = [
            CheckSameValueGenerator(
                rule=mock_rule,
                rule_id="ROW-COND-PREDICATE",
                ColumnAName="ColA",
                ColumnBName="ColB",
                exec_mode="condition",
                row_condition_sql=row_condition,
            ),
            CheckGreaterOrEqualGenerator(
                rule=mock_rule,
                rule_id="ROW-COND-PREDICATE",
                ColumnName="Amount",
                Value=100,
                exec_mode="condition",
                row_condition_sql=row_condition,
            ),
            ColumnByColumnEqualsColumnValueGenerator(
                rule=mock_rule,
                rule_id="ROW-COND-PREDICATE",
                ColumnAName="EffectiveCost",
                ColumnBName="BilledCost",
                ResultColumnName="ExpectedCost",
                exec_mode="condition",
                row_condition_sql=row_condition,
            ),
        ]

        for generator in generators:
            predicate = generator.generatePredicate()
            self.assertIsNotNone(
                predicate,
                f"{type(generator).__name__} should produce a predicate",
            )
            self.assertIn(
                row_condition,
                predicate,
                f"{type(generator).__name__} should apply the row condition "
                f"to its predicate",
            )

    def test_check_json_schema_generator_validates_rows(self):
        """Test CheckJSONSchema validates JSON values against model schemas."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "CHECK-JSON-SCHEMA-001"

        generator = CheckJSONSchemaGenerator(
            rule=mock_rule,
            rule_id="CHECK-JSON-SCHEMA-001",
            ColumnName="Payload",
            Path="$",
            SchemaId="TEST-SCHEMA",
            schemas={
                "TEST-SCHEMA": {
                    "Schema": {
                        "$schema": "https://json-schema.org/draft/2020-12/schema",
                        "type": "object",
                        "required": ["foo"],
                        "properties": {"foo": {"type": "string"}},
                        "additionalProperties": False,
                    }
                }
            },
            row_condition_sql="ProviderName = 'AWS'",
        )

        check = generator.generateCheck()

        class FakeResult:
            def __init__(self, rows):
                self._rows = rows

            def fetchall(self):
                return self._rows

        class FakeConn:
            def __init__(self, rows):
                self.rows = rows
                self.last_sql = None

            def execute(self, sql):
                self.last_sql = sql
                return FakeResult(self.rows)

        fake_conn = FakeConn([
            ('{"foo": "ok"}',),
            ('{"foo": 1}',),
            ('not json',),
        ])

        ok, details = check.special_executor(fake_conn)

        self.assertFalse(ok)
        self.assertEqual(details["violations"], 2)
        self.assertEqual(details["schema_id"], "TEST-SCHEMA")
        self.assertIn("ProviderName = 'AWS'", fake_conn.last_sql)
        self.assertIn("row 2", details["failure_messages"][0])

    def test_converter_build_check_threads_schemas_to_check_json_schema(self):
        """Test converter build path passes Schemas data into CheckJSONSchema."""
        validation_criteria = ValidationCriteria(
            MustSatisfy="Payload MUST conform to schema.",
            Keyword="MUST",
            Requirement={
                "CheckFunction": "CheckJSONSchema",
                "ColumnName": "Payload",
                "Path": "$",
                "SchemaId": "TEST-SCHEMA",
            },
            Condition={},
            Dependencies=[],
        )

        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "CHECK-JSON-SCHEMA-002"
        mock_rule.validation_criteria = validation_criteria
        mock_rule.is_dynamic.return_value = False
        mock_rule.is_optional.return_value = False

        converter = FocusToDuckDBSchemaConverter(
            focus_data=None,
            explain_mode=True,
            schemas={
                "TEST-SCHEMA": {
                    "Schema": {
                        "$schema": "https://json-schema.org/draft/2020-12/schema",
                        "type": "object",
                        "required": ["foo"],
                        "properties": {"foo": {"type": "string"}},
                    }
                }
            },
        )
        converter.conn = MagicMock()
        converter.plan = SimpleNamespace(nodes=[])

        check = converter.build_check(
            rule=mock_rule,
            parent_results_by_idx={},
            parent_edges=(),
            rule_id="CHECK-JSON-SCHEMA-002",
            node_idx=0,
        )

        self.assertEqual(check.checkType, "json_schema")
        self.assertTrue(callable(check.special_executor))


class TestComparisonGenerators(unittest.TestCase):
    """Test comparison and relational check generators."""
    
    def test_check_greater_or_equal_generator(self):
        """Test CheckGreaterOrEqual SQL generation."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "CHECK-GTE-001"
        
        generator = CheckGreaterOrEqualGenerator(
            rule=mock_rule,
            rule_id="CHECK-GTE-001",
            ColumnName="UsageQuantity",
            Value=0
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        
        self.assertIn("WITH invalid AS", sql)
        self.assertIn("UsageQuantity < 0", sql)
        self.assertIn("UsageQuantity MUST be greater than or equal to 0", sql)

    def test_check_greater_than_generator(self):
        """Test CheckGreaterThan SQL generation."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "CHECK-GT-001"

        generator = CheckGreaterThanGenerator(
            rule=mock_rule,
            rule_id="CHECK-GT-001",
            ColumnName="PaymentCurrencyBilledCost",
            Value=0,
        )

        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)

        self.assertIn("PaymentCurrencyBilledCost <= 0", sql)
        self.assertIn("PaymentCurrencyBilledCost MUST be greater than 0", sql)

    def test_check_less_or_equal_generator(self):
        """Test CheckLessOrEqual SQL generation."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "CHECK-LTE-001"

        generator = CheckLessOrEqualGenerator(
            rule=mock_rule,
            rule_id="CHECK-LTE-001",
            ColumnName="ContractCommitmentDiscountPercentage",
            Value=1.0,
        )

        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)

        self.assertIn("ContractCommitmentDiscountPercentage > 1.0", sql)
        self.assertIn(
            "ContractCommitmentDiscountPercentage MUST be less than or equal to 1.0",
            sql,
        )
        
    def test_check_not_value_generator(self):
        """Test CheckNotValue SQL generation."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "CHECK-NOT-VALUE-001"
        
        generator = CheckNotValueGenerator(
            rule=mock_rule,
            rule_id="CHECK-NOT-VALUE-001",
            ColumnName="Status",
            Value="Invalid"
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        
        # Fixed: CheckNotValue should find violations where Status IS NOT NULL AND Status = 'Invalid'
        self.assertIn("Status IS NOT NULL AND Status = 'Invalid'", sql)
        self.assertIn("Status MUST NOT be ''Invalid''", sql)
        
    def test_check_not_value_generator_with_null_handling(self):
        """Test CheckNotValue handles NULL values correctly (ChargeClass != 'Correction' scenario)."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "CHECK-NOT-VALUE-002"
        
        # Test the ChargeClass != 'Correction' scenario that was failing
        generator = CheckNotValueGenerator(
            rule=mock_rule,
            rule_id="CHECK-NOT-VALUE-002",
            ColumnName="ChargeClass",
            Value="Correction"
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        
        # Should only find violations where ChargeClass is NOT NULL and equals 'Correction'
        # This will exclude NULL values (which should not be violations)
        self.assertIn("ChargeClass IS NOT NULL AND ChargeClass = 'Correction'", sql)
        self.assertIn("ChargeClass MUST NOT be ''Correction''", sql)
        
        # Verify SQL structure is valid
        self.assertIn("WITH invalid AS", sql)
        self.assertIn("COUNT(*) AS violations", sql)
        
    def test_column_comparison_generator(self):
        """Test ColumnByColumnEqualsColumnValue generator."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "COLUMN-COMPARE-001"
        
        generator = ColumnByColumnEqualsColumnValueGenerator(
            rule=mock_rule,
            rule_id="COLUMN-COMPARE-001",
            ColumnAName="EffectiveCost",
            ColumnBName="BilledCost",
            ResultColumnName="ExpectedCost"
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        
        self.assertIn("(EffectiveCost * BilledCost)", sql)

    def test_check_column_comparison_generator(self):
        """Test CheckColumnComparison SQL generation."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "COLUMN-COMPARE-002"

        generator = CheckColumnComparisonGenerator(
            rule=mock_rule,
            rule_id="COLUMN-COMPARE-002",
            ColumnAName="BillingPeriodLastUpdated",
            ColumnBName="BillingPeriodCreated",
            Comparator=">=",
        )

        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)

        self.assertIn("BillingPeriodLastUpdated >= BillingPeriodCreated", sql)
        self.assertIn("BillingPeriodLastUpdated MUST be >= BillingPeriodCreated", sql)
        

class TestAdvancedGenerators(unittest.TestCase):
    """Test advanced generator functionality."""
    
    def test_check_distinct_count_generator(self):
        """Test CheckDistinctCount SQL generation."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "DISTINCT-COUNT-001"
        
        generator = CheckDistinctCountGenerator(
            rule=mock_rule,
            rule_id="DISTINCT-COUNT-001",
            ColumnAName="BillingAccountId",
            ColumnBName="BillingAccountName",
            ExpectedCount=1
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        
        self.assertIn("GROUP BY BillingAccountId", sql)
        self.assertIn("COUNT(DISTINCT BillingAccountName)", sql)
        self.assertIn("<> 1", sql)

    def test_check_no_duplicates_generator(self):
        """Test CheckNoDuplicates SQL generation."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "NO-DUPES-001"

        generator = CheckNoDuplicatesGenerator(
            rule=mock_rule,
            rule_id="NO-DUPES-001",
            ColumnName="ContractCommitmentId",
        )

        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)

        self.assertIn("GROUP BY ContractCommitmentId", sql)
        self.assertIn("WHERE occurrences > 1", sql)
        self.assertIn("ContractCommitmentId MUST contain no duplicate values", sql)


class TestSQLGenerationPatterns(unittest.TestCase):
    """Test common SQL generation patterns and utilities."""
    
    def test_compact_json_function(self):
        """Test JSON compaction utility."""
        data = {"key": "value", "nested": {"inner": "data"}}
        
        # Short JSON should not be truncated
        result = _compact_json(data, max_len=1000)
        self.assertIn("key", result)
        self.assertIn("value", result)
        self.assertNotIn("truncated", result)
        
        # Long JSON should be truncated
        result = _compact_json(data, max_len=10)
        self.assertIn("truncated", result)
        
    def test_sql_template_structure(self):
        """Test that all generators follow consistent SQL template structure."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "TEMPLATE-TEST"
        
        generators = [
            TypeDecimalCheckGenerator(rule=mock_rule, rule_id="TEMPLATE-TEST", ColumnName="TestColumn"),
            TypeStringCheckGenerator(rule=mock_rule, rule_id="TEMPLATE-TEST", ColumnName="TestColumn"),
            TypeJSONCheckGenerator(rule=mock_rule, rule_id="TEMPLATE-TEST", ColumnName="TestColumn"),
            CheckValueGenerator(rule=mock_rule, rule_id="TEMPLATE-TEST", ColumnName="TestColumn", Value="TestValue"),
            CheckRegexMatchGenerator(rule=mock_rule, rule_id="TEMPLATE-TEST", ColumnName="TestColumn", Pattern="^ok$"),
            CheckStringEndsWithGenerator(rule=mock_rule, rule_id="TEMPLATE-TEST", ColumnName="TestColumn", Value="ok"),
            CheckGreaterThanGenerator(rule=mock_rule, rule_id="TEMPLATE-TEST", ColumnName="TestColumn", Value=0),
            CheckLessOrEqualGenerator(rule=mock_rule, rule_id="TEMPLATE-TEST", ColumnName="TestColumn", Value=1),
            CheckColumnComparisonGenerator(rule=mock_rule, rule_id="TEMPLATE-TEST", ColumnAName="TestColumn", ColumnBName="OtherColumn", Comparator=">="),
            FormatNumericGenerator(rule=mock_rule, rule_id="TEMPLATE-TEST", ColumnName="TestColumn")
        ]
        
        for generator in generators:
            
            sql_result = generator.generateSql()
            sql = _extract_sql(sql_result)
            
            # All generators should follow CTE pattern
            self.assertIn("WITH invalid AS", sql, f"Generator {type(generator)} missing CTE pattern")
            self.assertIn("COUNT(*) AS violations", sql, f"Generator {type(generator)} missing violations count")
            self.assertIn("FROM {table_name}", sql, f"Generator {type(generator)} missing table placeholder")


class TestRuleIntegration(unittest.TestCase):
    """Test integration with actual FOCUS rule structures."""
    
    def test_listunitprice_rule_integration(self):
        """Test complete ListUnitPrice rule processing."""
        # Real FOCUS rule structure
        rule_json = {
            "Function": "Type",
            "Reference": "ListUnitPrice",
            "EntityType": "Column", 
            "Notes": "",
            "ModelVersionIntroduced": "1.2",
            "Status": "Active",
            "ApplicabilityCriteria": [],
            "Type": "Static",
            "ValidationCriteria": {
                "MustSatisfy": "ListUnitPrice MUST be of type Decimal.",
                "Keyword": "MUST",
                "Requirement": {
                    "CheckFunction": "TypeDecimal",
                    "ColumnName": "ListUnitPrice"
                },
                "Condition": {},
                "Dependencies": []
            }
        }
        
        # Create ModelRule from JSON
        validation_criteria = ValidationCriteria(**rule_json["ValidationCriteria"])
        
        # Create and configure generator
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "ListUnitPrice-C-001-M"
        mock_rule.validation_criteria = validation_criteria
        
        generator = TypeDecimalCheckGenerator(
            rule=mock_rule,
            rule_id="ListUnitPrice-C-001-M",
            ColumnName=rule_json["ValidationCriteria"]["Requirement"]["ColumnName"]
        )
        
        # Generate SQL
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        
        # Validate generated SQL matches expected structure
        self.assertIn("ListUnitPrice", sql)
        self.assertIn("DECIMAL", sql)
        self.assertIn("DOUBLE", sql)
        self.assertIn("FLOAT", sql)
        
        # Verify SQL is executable (syntax check)
        # Note: We're not actually executing against a database
        self.assertTrue(sql.strip().endswith('invalid'))
        
    def test_multiple_generator_consistency(self):
        """Test that different generators produce consistent SQL patterns."""
        test_cases = [
            {
                "generator_class": TypeDecimalCheckGenerator,
                "params": {"ColumnName": "Amount"},
                "expected_patterns": ["DECIMAL", "DOUBLE", "FLOAT"]
            },
            {
                "generator_class": CheckValueGenerator, 
                "params": {"ColumnName": "Currency", "Value": "USD"},
                "expected_patterns": ["Currency != 'USD'", "MUST equal"]
            },
            {
                "generator_class": FormatDateTimeGenerator,
                "params": {"ColumnName": "Date"},
                "expected_patterns": ["Date IS NOT NULL"]
            }
        ]
        
        for case in test_cases:
            mock_rule = Mock(spec=ModelRule)
            mock_rule.rule_id = f"CONSISTENCY-TEST-{case['generator_class'].__name__}"
            
            generator = case["generator_class"](
                rule=mock_rule,
                rule_id=f"CONSISTENCY-TEST-{case['generator_class'].__name__}",
                **case["params"]
            )
            
            sql_result = generator.generateSql()
            sql = _extract_sql(sql_result)
            
            # Check expected patterns exist
            for pattern in case["expected_patterns"]:
                self.assertIn(pattern, sql, 
                    f"Pattern '{pattern}' not found in {case['generator_class'].__name__} SQL")
            
            # Verify common structure
            self.assertIn("WITH invalid AS", sql)
            self.assertIn("COUNT(*) AS violations", sql)


class TestGeneratePredicateFunctionality(unittest.TestCase):
    """Test the generatePredicate() functionality for condition mode."""
    
    def test_check_value_generate_predicate(self):
        """Test CheckValue generatePredicate for condition mode."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "TEST-PREDICATE-001"
        
        # Test with string value
        generator = CheckValueGenerator(
            rule=mock_rule,
            rule_id="TEST-PREDICATE-001",
            ColumnName="Currency",
            Value="USD",
            exec_mode="condition"  # This triggers predicate generation
        )
        
        predicate = generator.generatePredicate()
        self.assertIsNotNone(predicate)
        self.assertEqual(predicate, "Currency = 'USD'")
        
        # Test with NULL value
        null_generator = CheckValueGenerator(
            rule=mock_rule,
            rule_id="TEST-PREDICATE-002", 
            ColumnName="OptionalField",
            Value=None,
            exec_mode="condition"
        )
        
        null_predicate = null_generator.generatePredicate()
        self.assertIsNotNone(null_predicate)
        self.assertEqual(null_predicate, "OptionalField IS NULL")
        
    def test_check_not_same_value_generate_predicate(self):
        """Test CheckNotSameValue generatePredicate for condition mode."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "TEST-PREDICATE-003"
        
        generator = CheckNotSameValueGenerator(
            rule=mock_rule,
            rule_id="TEST-PREDICATE-003",
            ColumnAName="ProviderName",
            ColumnBName="InvoiceIssuerName", 
            exec_mode="condition"
        )
        
        predicate = generator.generatePredicate()
        self.assertIsNotNone(predicate)
        self.assertIn("ProviderName IS NOT NULL", predicate)
        self.assertIn("InvoiceIssuerName IS NOT NULL", predicate)
        self.assertIn("ProviderName <> InvoiceIssuerName", predicate)
        
        # Verify it's a boolean expression, not a full query
        self.assertNotIn("SELECT", predicate)
        self.assertNotIn("FROM", predicate)
        self.assertNotIn("WITH", predicate)
        
    def test_check_greater_or_equal_generate_predicate(self):
        """Test CheckGreaterOrEqual generatePredicate for condition mode."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "TEST-PREDICATE-004"
        
        generator = CheckGreaterOrEqualGenerator(
            rule=mock_rule,
            rule_id="TEST-PREDICATE-004",
            ColumnName="Amount",
            Value=100,
            exec_mode="condition"
        )
        
        predicate = generator.generatePredicate()
        self.assertIsNotNone(predicate)
        self.assertIn("Amount IS NOT NULL", predicate)
        self.assertIn("Amount >= 100", predicate)
        
    def test_generators_without_predicate_support(self):
        """Test generators that don't support generatePredicate (requirement mode only)."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "TEST-PREDICATE-005"
        
        # TypeDecimal generator now supports predicate generation  
        type_generator = TypeDecimalCheckGenerator(
            rule=mock_rule,
            rule_id="TEST-PREDICATE-005",
            ColumnName="Amount"
        )
        
        # Should return predicate when requested
        predicate = type_generator.generatePredicate()
        self.assertIsNotNone(predicate)
        self.assertIn("Amount IS NOT NULL", predicate)
        self.assertIn("typeof(Amount) IN", predicate)
        
    def test_predicate_vs_sql_difference(self):
        """Test the difference between generatePredicate() and generateSql()."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "TEST-PREDICATE-006"
        
        # Test same generator in different modes
        requirement_generator = CheckValueGenerator(
            rule=mock_rule,
            rule_id="TEST-PREDICATE-006",
            ColumnName="Status",
            Value="Active"
            # exec_mode defaults to "requirement"
        )
        
        condition_generator = CheckValueGenerator(
            rule=mock_rule,
            rule_id="TEST-PREDICATE-006",
            ColumnName="Status",
            Value="Active",
            exec_mode="condition"
        )
        
        # Requirement mode: full SQL query for violation detection
        requirement_sql_result = requirement_generator.generateSql()
        requirement_sql = _extract_sql(requirement_sql_result)
        self.assertIn("SELECT", requirement_sql)
        self.assertIn("COUNT(*) AS violations", requirement_sql)
        self.assertIn("Status != 'Active'", requirement_sql)
        
        # Condition mode: boolean predicate for WHERE clause
        condition_predicate = condition_generator.generatePredicate()
        self.assertEqual(condition_predicate, "Status = 'Active'")
        
        # Requirement generator should not generate predicate (wrong mode)
        requirement_predicate = requirement_generator.generatePredicate()
        self.assertIsNone(requirement_predicate)


class TestConditionalRules(unittest.TestCase):
    """Test conditional rules with requirements and conditions."""
    
    def setUp(self):
        """Set up test fixtures for conditional rules."""
        # Real FOCUS conditional rule structure - BilledCost with condition
        self.conditional_rule_data = {
            "Function": "Validation",
            "Reference": "BilledCost",
            "EntityType": "Column",
            "Notes": "",
            "ModelVersionIntroduced": "1.2",
            "Status": "Active",
            "ApplicabilityCriteria": [],
            "Type": "Static",
            "ValidationCriteria": {
                "MustSatisfy": "BilledCost MUST be 0 for charges where payments are received by a third party (e.g., marketplace transactions).",
                "Keyword": "MUST",
                "Requirement": {
                    "CheckFunction": "CheckValue",
                    "ColumnName": "BilledCost",
                    "Value": 0
                },
                "Condition": {
                    "CheckFunction": "CheckNotSameValue",
                    "ColumnAName": "ProviderName",
                    "ColumnBName": "InvoiceIssuerName"
                },
                "Dependencies": [
                    "ProviderName-C-000-M",
                    "InvoiceIssuerName-C-000-M"
                ]
            }
        }
        
        self.mock_rule = Mock(spec=ModelRule)
        self.mock_rule.rule_id = "BilledCost-C-004-C"
        self.mock_rule.function = "Validation"
    
    def test_check_value_with_condition_requirement(self):
        """Test CheckValue generator for requirement part of conditional rule."""
        # Test the requirement: BilledCost MUST be 0
        requirement_generator = CheckValueGenerator(
            rule=self.mock_rule,
            rule_id="BilledCost-C-004-C-REQ",
            ColumnName="BilledCost",
            Value=0
        )
        
        sql_result = requirement_generator.generateSql()
        sql = _extract_sql(sql_result)
        
        # Verify SQL structure for BilledCost = 0 check
        self.assertIn("WITH invalid AS", sql)
        self.assertIn("BilledCost != '0'", sql)
        self.assertIn("BilledCost MUST equal ''0''.", sql)  # Note: escaped quotes in SQL
        self.assertIn("COUNT(*) AS violations", sql)
        
    def test_check_not_same_value_condition(self):
        """Test CheckNotSameValue generator for condition part of conditional rule."""
        # Test the condition: ProviderName != InvoiceIssuerName
        condition_generator = CheckNotSameValueGenerator(
            rule=self.mock_rule,
            rule_id="BilledCost-C-004-C-COND",
            ColumnAName="ProviderName",
            ColumnBName="InvoiceIssuerName"
        )
        
        sql_result = condition_generator.generateSql()
        sql = _extract_sql(sql_result)
        
        # Verify SQL structure for column comparison
        self.assertIn("WITH invalid AS", sql)
        self.assertIn("ProviderName = InvoiceIssuerName", sql)
        self.assertIn("ProviderName and InvoiceIssuerName MUST NOT have the same value", sql)
        
    def test_conditional_rule_integration_pattern(self):
        """Test that both requirement and condition generators work together conceptually."""
        # In practice, these would be combined with AND/OR logic in the final SQL
        # This test verifies both parts generate valid SQL that could be combined
        
        # Create both generators
        requirement_gen = CheckValueGenerator(
            rule=self.mock_rule,
            rule_id="BilledCost-C-004-C-REQ",
            ColumnName="BilledCost",
            Value=0
        )
        
        condition_gen = CheckNotSameValueGenerator(
            rule=self.mock_rule,
            rule_id="BilledCost-C-004-C-COND",
            ColumnAName="ProviderName",
            ColumnBName="InvoiceIssuerName"
        )
        
        # Generate SQL for both parts
        requirement_sql_result = requirement_gen.generateSql()
        requirement_sql = _extract_sql(requirement_sql_result)
        condition_sql_result = condition_gen.generateSql()
        condition_sql = _extract_sql(condition_sql_result)
        
        # Both should be valid SQL with proper structure
        for sql in [requirement_sql, condition_sql]:
            self.assertIn("WITH invalid AS", sql)
            self.assertIn("SELECT", sql)
            self.assertIn("FROM {table_name}", sql)
            self.assertIn("COUNT(*) AS violations", sql)
            
        # Verify specific logic for each part
        self.assertIn("BilledCost", requirement_sql)
        self.assertIn("ProviderName", condition_sql)
        self.assertIn("InvoiceIssuerName", condition_sql)
    
    def test_marketplace_transaction_scenario(self):
        """Test the real-world scenario: marketplace transactions with third-party payments."""
        # This represents the business logic:
        # WHEN ProviderName != InvoiceIssuerName (third-party payment scenario)
        # THEN BilledCost MUST = 0 (no direct billing)
        
        # Test requirement part with descriptive error message
        requirement_gen = CheckValueGenerator(
            rule=self.mock_rule,
            rule_id="BilledCost-Marketplace-REQ",
            ColumnName="BilledCost",
            Value=0
        )
        requirement_gen.errorMessage = "BilledCost MUST be 0 for marketplace transactions where payments are received by a third party"
        
        sql_result = requirement_gen.generateSql()
        sql = _extract_sql(sql_result)
        
        # Verify the custom error message is included
        self.assertIn("marketplace transactions", sql)
        self.assertIn("third party", sql)
        
    def test_dependency_references_in_conditional_rules(self):
        """Test that conditional rules can reference their dependencies."""
        # The rule depends on ProviderName-C-000-M and InvoiceIssuerName-C-000-M
        # This tests that our generators can handle rules that reference other rules
        
        dependencies = self.conditional_rule_data["ValidationCriteria"]["Dependencies"]
        
        self.assertEqual(len(dependencies), 2)
        self.assertIn("ProviderName-C-000-M", dependencies)
        self.assertIn("InvoiceIssuerName-C-000-M", dependencies)
        
        # Test that condition generator can work with the dependent columns
        condition_gen = CheckNotSameValueGenerator(
            rule=self.mock_rule,
            rule_id="BilledCost-C-004-C-COND",
            ColumnAName="ProviderName",  # Referenced in dependency
            ColumnBName="InvoiceIssuerName"  # Referenced in dependency
        )
        
        sql_result = condition_gen.generateSql()
        sql = _extract_sql(sql_result)
        
        # SQL should reference both dependent columns
        self.assertIn("ProviderName", sql)
        self.assertIn("InvoiceIssuerName", sql)
        
    def test_complex_conditional_rule_validation(self):
        """Test validation of the complete conditional rule structure."""
        rule_data = self.conditional_rule_data
        validation_criteria = rule_data["ValidationCriteria"]
        
        # Validate rule structure
        self.assertEqual(validation_criteria["Keyword"], "MUST")
        self.assertIn("BilledCost MUST be 0", validation_criteria["MustSatisfy"])
        self.assertIn("third party", validation_criteria["MustSatisfy"])
        
        # Validate requirement structure
        requirement = validation_criteria["Requirement"]
        self.assertEqual(requirement["CheckFunction"], "CheckValue")
        self.assertEqual(requirement["ColumnName"], "BilledCost")
        self.assertEqual(requirement["Value"], 0)
        
        # Validate condition structure
        condition = validation_criteria["Condition"]
        self.assertEqual(condition["CheckFunction"], "CheckNotSameValue")
        self.assertEqual(condition["ColumnAName"], "ProviderName")
        self.assertEqual(condition["ColumnBName"], "InvoiceIssuerName")


class TestConditionCompilation(unittest.TestCase):
    """Test compiling rule Condition specs into row predicates."""

    def setUp(self):
        self.converter = FocusToDuckDBSchemaConverter(
            focus_data=None, explain_mode=True
        )
        self.mock_rule = Mock(spec=ModelRule)
        self.mock_rule.rule_id = "CapacityReservationStatus-C-004-C"
        self.items = [
            {
                "CheckFunction": "CheckNotValue",
                "ColumnName": "CapacityReservationId",
                "Value": None,
            },
            {
                "CheckFunction": "CheckValue",
                "ColumnName": "ChargeCategory",
                "Value": "Usage",
            },
        ]

    def _compile(self, spec):
        return self.converter._compile_condition_with_generators(
            spec, rule=self.mock_rule, rule_id=self.mock_rule.rule_id
        )

    def test_bare_and_list_matches_check_function_form(self):
        expected = self._compile({"CheckFunction": "AND", "Items": self.items})
        self.assertIsNotNone(expected)
        self.assertIn("CapacityReservationId IS NOT NULL", expected)
        self.assertEqual(self._compile({"AND": self.items}), expected)

    def test_bare_and_single_item(self):
        expected = self._compile(self.items[0])
        self.assertIsNotNone(expected)
        self.assertEqual(self._compile({"AND": self.items[0]}), f"({expected})")

    def test_bare_or_list_matches_check_function_form(self):
        expected = self._compile({"CheckFunction": "OR", "Items": self.items})
        self.assertIn(" OR ", expected)
        self.assertEqual(self._compile({"OR": self.items}), expected)

    def test_bare_and_nested_inside_items(self):
        expected = self._compile(
            {
                "CheckFunction": "OR",
                "Items": [
                    {"CheckFunction": "AND", "Items": self.items},
                    self.items[1],
                ],
            }
        )
        self.assertIn("CapacityReservationId IS NOT NULL", expected)
        self.assertEqual(
            self._compile(
                {"CheckFunction": "OR", "Items": [{"AND": self.items}, self.items[1]]}
            ),
            expected,
        )
        self.assertEqual(
            self._compile({"OR": [{"AND": self.items}, self.items[1]]}), expected
        )

    def test_unrecognized_condition_shape_logs_warning(self):
        logger = "focus_validator.config_objects.focus_to_duckdb_converter"
        with self.assertLogs(logger, level="WARNING") as cm:
            self.assertIsNone(self._compile({"NOT": self.items}))
        self.assertIn("no CheckFunction or AND/OR key", cm.output[0])
        self.assertIn(self.mock_rule.rule_id, cm.output[0])

    def test_unknown_check_function_logs_warning(self):
        logger = "focus_validator.config_objects.focus_to_duckdb_converter"
        with self.assertLogs(logger, level="WARNING") as cm:
            self.assertIsNone(self._compile({"CheckFunction": "CheckBogus"}))
        self.assertIn("unknown CheckFunction 'CheckBogus'", cm.output[0])


class TestAdvancedConditionalScenarios(unittest.TestCase):
    """Test advanced conditional rule scenarios and combinations."""
    
    def test_multiple_condition_types(self):
        """Test generators that could be used in various conditional scenarios."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "MULTI-CONDITION-TEST"
        
        # Test various condition types that might be used in complex rules
        test_scenarios = [
            {
                "name": "String comparison condition",
                "generator": CheckValueGenerator,
                "params": {"ColumnName": "ChargeCategory", "Value": "Usage"},
                "expected_patterns": ["ChargeCategory != 'Usage'"]
            },
            {
                "name": "Numeric threshold condition", 
                "generator": CheckGreaterOrEqualGenerator,
                "params": {"ColumnName": "UsageQuantity", "Value": 0},
                "expected_patterns": ["UsageQuantity < 0"]
            },
            {
                "name": "Column equality condition",
                "generator": CheckNotSameValueGenerator,
                "params": {"ColumnAName": "BillingAccountId", "ColumnBName": "PayerAccountId"},
                "expected_patterns": ["BillingAccountId = PayerAccountId"]
            }
        ]
        
        for scenario in test_scenarios:
            with self.subTest(scenario["name"]):
                generator = scenario["generator"](
                    rule=mock_rule,
                    rule_id=f"CONDITION-{scenario['name'].upper().replace(' ', '-')}",
                    **scenario["params"]
                )
                
                sql_result = generator.generateSql()
                sql = _extract_sql(sql_result)
                
                # Verify basic SQL structure
                self.assertIn("WITH invalid AS", sql)
                self.assertIn("COUNT(*) AS violations", sql)
                
                # Verify scenario-specific patterns
                for pattern in scenario["expected_patterns"]:
                    self.assertIn(pattern, sql)
    
    def test_nested_conditional_logic_preparation(self):
        """Test generators that could support nested conditional logic."""
        # This tests the building blocks for complex rules like:
        # IF (ServiceCategory = 'Compute' AND ChargeCategory = 'Usage') 
        # THEN UsageQuantity > 0
        
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "NESTED-LOGIC-TEST"
        
        # Generate components that could be combined with AND/OR logic
        service_condition = CheckValueGenerator(
            rule=mock_rule,
            rule_id="NESTED-SERVICE-COND",
            ColumnName="ServiceCategory",
            Value="Compute"
        )
        
        charge_condition = CheckValueGenerator(
            rule=mock_rule,
            rule_id="NESTED-CHARGE-COND", 
            ColumnName="ChargeCategory",
            Value="Usage"
        )
        
        quantity_requirement = CheckGreaterOrEqualGenerator(
            rule=mock_rule,
            rule_id="NESTED-QUANTITY-REQ",
            ColumnName="UsageQuantity",
            Value=0
        )
        
        # All should generate valid SQL that could be combined
        for generator in [service_condition, charge_condition, quantity_requirement]:
            sql_result = generator.generateSql()
            sql = _extract_sql(sql_result)
            self.assertIn("WITH invalid AS", sql)
            self.assertIn("FROM {table_name}", sql)
            
        # Verify specific logic for each component
        service_sql_result = service_condition.generateSql()
        service_sql = _extract_sql(service_sql_result)
        charge_sql_result = charge_condition.generateSql()
        charge_sql = _extract_sql(charge_sql_result)
        quantity_sql_result = quantity_requirement.generateSql()
        quantity_sql = _extract_sql(quantity_sql_result)
        
        self.assertIn("ServiceCategory", service_sql)
        self.assertIn("ChargeCategory", charge_sql)
        self.assertIn("UsageQuantity", quantity_sql)
        

class TestErrorHandling(unittest.TestCase):
    """Test error handling and edge cases in generators."""
    
    def test_missing_required_parameters(self):
        """Test generator behavior with missing required parameters."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "MISSING-PARAMS-TEST"
        
        # This should raise a KeyError for missing ColumnName
        with self.assertRaises(KeyError):
            TypeDecimalCheckGenerator(rule=mock_rule, rule_id="MISSING-PARAMS-TEST")
            
    def test_empty_column_name(self):
        """Test generator with empty column name."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "EMPTY-COLUMN-TEST"
        
        generator = TypeDecimalCheckGenerator(
            rule=mock_rule,
            rule_id="EMPTY-COLUMN-TEST",
            ColumnName=""
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        # Should still generate valid SQL structure
        self.assertIn("WITH invalid AS", sql)
        
    def test_special_characters_in_column_names(self):
        """Test generators with special characters in column names."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "SPECIAL-CHARS-TEST"
        
        generator = CheckValueGenerator(
            rule=mock_rule,
            rule_id="SPECIAL-CHARS-TEST",
            ColumnName="Column With Spaces",
            Value="test"
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        
        # Should handle column names with spaces
        self.assertIn("Column With Spaces", sql)


class TestApplyConditionToTable(unittest.TestCase):
    """Test restricting requirement SQL to rows matching the row condition."""

    def _generator(self, row_condition_sql):
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "JSON-COND-001"
        gen = JSONCheckPathNumericFormatGenerator(
            rule=mock_rule,
            rule_id="JSON-COND-001",
            ColumnName="ContractApplied",
            Path="$.Elements[*].ContractCommitmentAppliedQuantity",
        )
        gen.row_condition_sql = row_condition_sql
        return gen

    def test_both_template_forms_are_filtered(self):
        gen = self._generator("ChargeCategory = 'Purchase'")
        sql = gen._apply_condition_to_table(
            "SELECT 1 FROM {table_name} UNION ALL SELECT 1 FROM {{table_name}}"
        )
        filtered = "(SELECT * FROM {table_name} WHERE ChargeCategory = 'Purchase')"
        self.assertEqual(
            sql, f"SELECT 1 FROM {filtered} UNION ALL SELECT 1 FROM {filtered}"
        )

    def test_no_condition_leaves_sql_unchanged(self):
        gen = self._generator(None)
        sql = "SELECT 1 FROM {table_name}"
        self.assertEqual(gen._apply_condition_to_table(sql), sql)

    def test_json_generator_requirement_sql_is_filtered(self):
        gen = self._generator("ChargeCategory = 'Purchase'")
        sql = gen.generateSql().requirement_sql
        self.assertIn(
            "FROM (SELECT * FROM {table_name} WHERE ChargeCategory = 'Purchase')",
            sql,
        )
        self.assertNotIn("{{table_name}}", sql)


class TestFOCUSRuleScenarios(unittest.TestCase):
    """Test real FOCUS rule scenarios and edge cases."""
    
    def test_billing_currency_rule(self):
        """Test BillingCurrency format validation rule."""
        rule_json = {
            "Function": "FormatBillingCurrencyCode",
            "Reference": "BillingCurrency",
            "EntityType": "Column",
            "ValidationCriteria": {
                "MustSatisfy": "BillingCurrency MUST be a valid ISO 4217 currency code.",
                "Keyword": "MUST",
                "Requirement": {
                    "CheckFunction": "FormatBillingCurrencyCode",
                    "ColumnName": "BillingCurrency"
                },
                "Condition": {},
                "Dependencies": []
            }
        }
        
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "BillingCurrency-FORMAT-001"
        
        generator = FormatBillingCurrencyCodeGenerator(
            rule=mock_rule,
            rule_id="BillingCurrency-FORMAT-001",
            ColumnName="BillingCurrency"
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        
        # Should validate against ISO currency codes
        self.assertIn("WITH invalid AS", sql)
        self.assertIn("BillingCurrency IS NOT NULL", sql)
        self.assertIn("TRIM(BillingCurrency::TEXT) NOT IN", sql)
        
    def test_usage_quantity_range_rule(self):
        """Test UsageQuantity >= 0 validation rule."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "UsageQuantity-GTE-001"
        
        generator = CheckGreaterOrEqualGenerator(
            rule=mock_rule,
            rule_id="UsageQuantity-GTE-001",
            ColumnName="UsageQuantity",
            Value=0
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        
        # Should check for non-negative values
        self.assertIn("UsageQuantity IS NOT NULL", sql)
        self.assertIn("UsageQuantity < 0", sql)
        
    def test_composite_cost_calculation_rule(self):
        """Test composite rule: EffectiveCost = ListUnitPrice * UsageQuantity."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "EffectiveCost-CALC-001"
        
        generator = ColumnByColumnEqualsColumnValueGenerator(
            rule=mock_rule,
            rule_id="EffectiveCost-CALC-001",
            ColumnAName="ListUnitPrice",
            ColumnBName="UsageQuantity", 
            ResultColumnName="EffectiveCost"
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        
        # Should validate calculation with a relative float tolerance so that
        # IEEE-754 rounding of the product is not flagged as a violation.
        self.assertIn("ListUnitPrice IS NOT NULL", sql)
        self.assertIn("UsageQuantity IS NOT NULL", sql)
        self.assertIn("EffectiveCost IS NOT NULL", sql)
        self.assertIn("(ListUnitPrice * UsageQuantity)", sql)
        self.assertIn(
            "ABS((ListUnitPrice * UsageQuantity) - EffectiveCost)", sql
        )
        self.assertIn("GREATEST(ABS(EffectiveCost), 1)", sql)
        
    def test_account_id_consistency_rule(self):
        """Test BillingAccountId to BillingAccountName consistency."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "Account-CONSISTENCY-001"
        
        generator = CheckDistinctCountGenerator(
            rule=mock_rule,
            rule_id="Account-CONSISTENCY-001",
            ColumnAName="BillingAccountId",
            ColumnBName="BillingAccountName",
            ExpectedCount=1
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        
        # Should group by account ID and count distinct names
        self.assertIn("GROUP BY BillingAccountId", sql)
        self.assertIn("COUNT(DISTINCT BillingAccountName)", sql)
        self.assertIn("<> 1", sql)


class TestSQLSafetyAndPerformance(unittest.TestCase):
    """Test SQL safety, performance, and edge cases."""
    
    def test_sql_injection_protection(self):
        """Test protection against SQL injection in various generators."""
        dangerous_values = [
            "'; DROP TABLE users; --",
            "' OR '1'='1",
            "test'; SELECT * FROM sensitive_data; --"
        ]
        
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "INJECTION-TEST"
        
        for dangerous_value in dangerous_values:
            generator = CheckValueGenerator(
                rule=mock_rule,
                rule_id="INJECTION-TEST",
                ColumnName="TestColumn",
                Value=dangerous_value
            )
            
            sql_result = generator.generateSql()
            sql = _extract_sql(sql_result)
            
            # Should properly escape quotes to prevent SQL injection
            escaped_value = dangerous_value.replace("'", "''")
            self.assertIn(escaped_value, sql)
            
            # Dangerous values should be safely quoted in SQL literals
            # (they may appear in error messages but should be properly escaped)
            self.assertTrue("''" in sql)  # Should contain escaped quotes
            
    def test_null_handling_across_generators(self):
        """Test proper NULL handling in different generator types.""" 
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "NULL-HANDLING-TEST"
        
        generators = [
            TypeDecimalCheckGenerator(rule=mock_rule, rule_id="NULL-TEST-1", ColumnName="TestCol"),
            CheckValueGenerator(rule=mock_rule, rule_id="NULL-TEST-2", ColumnName="TestCol", Value=None),
            CheckNotValueGenerator(rule=mock_rule, rule_id="NULL-TEST-3", ColumnName="TestCol", Value=None)
        ]
        
        for generator in generators:
            sql_result = generator.generateSql()
            sql = _extract_sql(sql_result)
            
            # All generators should handle NULL appropriately
            self.assertIn("NULL", sql)
            # Should use proper SQL NULL handling
            if "Value=None" in str(type(generator)):
                self.assertTrue("IS NULL" in sql or "IS NOT NULL" in sql)
                
    def test_large_value_handling(self):
        """Test handling of large numeric and string values."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "LARGE-VALUE-TEST"
        
        # Test very large number
        large_number = 999999999999999999.99
        generator = CheckValueGenerator(
            rule=mock_rule,
            rule_id="LARGE-VALUE-TEST-NUM",
            ColumnName="LargeAmount",
            Value=large_number
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        self.assertIn(str(large_number), sql)
        
        # Test very long string
        long_string = "x" * 1000
        generator = CheckValueGenerator(
            rule=mock_rule, 
            rule_id="LARGE-VALUE-TEST-STR",
            ColumnName="LongString",
            Value=long_string
        )
        
        sql_result = generator.generateSql()
        sql = _extract_sql(sql_result)
        self.assertIn(long_string, sql)
        
    def test_unicode_and_special_characters(self):
        """Test handling of Unicode and special characters."""
        mock_rule = Mock(spec=ModelRule)
        mock_rule.rule_id = "UNICODE-TEST"
        
        unicode_values = [
            "Café",
            "北京",
            "Москва", 
            "emoji 🚀 test",
            "newline\ntest",
            "tab\ttest"
        ]
        
        for unicode_value in unicode_values:
            generator = CheckValueGenerator(
                rule=mock_rule,
                rule_id="UNICODE-TEST",
                ColumnName="UnicodeColumn",
                Value=unicode_value
            )
            
            sql_result = generator.generateSql()
            sql = _extract_sql(sql_result)
            
            # Should handle Unicode properly
            self.assertIn("WITH invalid AS", sql)
            self.assertTrue(len(sql) > 100)  # Should generate reasonable SQL


if __name__ == "__main__":
    unittest.main()