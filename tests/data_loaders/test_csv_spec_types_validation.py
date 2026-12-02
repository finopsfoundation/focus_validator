"""Validator-level checks that CSV values are typed by the FOCUS spec (issue #165)."""

import os
import tempfile
import unittest

import polars as pl

from focus_validator.validator import Validator

SAMPLE_CSV = "tests/samples/focus_sample_10000.csv"
TYPE_RULES = [
    "BillingAccountId-C-002-M",
    "SubAccountId-C-001-M",
    "PricingQuantity-C-001-M",
    "ConsumedQuantity-C-001-M",
]


class TestCSVSpecTypesValidation(unittest.TestCase):
    def setUp(self):
        # One valid row from the sample, with the issue #165 values: all-digit IDs
        # (one with a leading zero) and whole-number quantities
        row = pl.read_csv(SAMPLE_CSV, infer_schema=False, n_rows=1).with_columns(
            pl.lit("111111111111").alias("BillingAccountId"),
            pl.lit("022222222222").alias("SubAccountId"),
            pl.lit("1").alias("PricingQuantity"),
            pl.lit("1").alias("ConsumedQuantity"),
        )
        with tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False) as f:
            self.path = f.name
        row.write_csv(self.path)

    def tearDown(self):
        os.unlink(self.path)

    def test_all_digit_ids_and_whole_number_quantities_pass_type_rules(self):
        validator = Validator(
            data_filename=self.path,
            output_type="console",
            output_destination=None,
            rules_version="1.2",
            focus_dataset="CostAndUsage",
            rules_block_remote_download=True,
        )
        validator.load()

        self.assertEqual(validator.focus_data["SubAccountId"][0], "022222222222")

        results = validator.validate()
        for rule_id in TYPE_RULES:
            with self.subTest(rule_id=rule_id):
                result = results.by_rule_id[rule_id]
                self.assertTrue(result.get("ok"), f"{rule_id} failed: {result}")


if __name__ == "__main__":
    unittest.main()
