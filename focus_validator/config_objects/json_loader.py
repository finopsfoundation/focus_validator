import json
import logging
import os
from collections import OrderedDict
from typing import Any, Dict, List, Optional, Tuple

from focus_validator.config_objects.rule_dependency_resolver import (
    RuleDependencyResolver,
)

from .conditions import CONDITIONS_KEY, normalize_model_conditions, resolve_conditions
from .plan_builder import ValidationPlan


class JsonLoader:
    log = logging.getLogger(f"{__name__}.{__qualname__}")

    @staticmethod
    def load_json_rules(json_rule_file: str) -> Dict[str, Any]:
        if not os.path.exists(json_rule_file):
            raise FileNotFoundError(f"JSON rules file not found: {json_rule_file}")

        with open(json_rule_file, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            normalize_model_conditions(data)
        return data

    @staticmethod
    def _resolve_requested_conditions(
        model_data: Dict[str, Any], conditions_list: Optional[List[str]]
    ) -> List[str]:
        """Resolve requested conditions against the model, logging the outcome."""
        available = list((model_data.get(CONDITIONS_KEY) or {}).keys())
        resolved, unknown = resolve_conditions(conditions_list, available)
        for name in unknown:
            JsonLoader.log.warning(
                "Condition '%s' not found in rules file. Available: %s",
                name,
                available,
            )
        if not conditions_list:
            JsonLoader.log.info(
                "No conditions specified. Rules with conditions will be skipped."
            )
        elif not resolved:
            JsonLoader.log.warning(
                "No valid conditions found. Rules with conditions will be skipped."
            )
        else:
            JsonLoader.log.info("Using conditions (%d): %s", len(resolved), resolved)
        return resolved

    @staticmethod
    def load_json_rules_with_dependencies(
        json_rule_file: str,
        focus_dataset: Optional[str] = "",
        filter_rules: Optional[str] = None,
        conditions_list: Optional[List[str]] = None,
    ) -> ValidationPlan:
        """
        Load CR JSON, build the dependency graph with RuleDependencyResolver,
        select relevant rules, and return an execution-ready ValidationPlan
        (parents preserved, topo-ordered nodes + layers).
        """
        model_data = JsonLoader.load_json_rules(json_rule_file)

        # ---- dataset + base maps ------------------------------------------------
        datasets = model_data.get("ModelDatasets", {})
        if focus_dataset not in datasets:
            raise ValueError(
                f"Focus dataset '{focus_dataset}' not found in rules file '{json_rule_file}'"
            )

        dataset = datasets[focus_dataset]
        dataset_rules = dataset.get("ModelRules", [])
        rules_dict = model_data.get("ModelRules", {})
        checkfunctions_dict = OrderedDict(model_data.get("CheckFunctions", {}))
        validated_conditions = JsonLoader._resolve_requested_conditions(
            model_data, conditions_list
        )

        # ---- build dependency graph (closure + diagnostics) --------------------
        resolver = RuleDependencyResolver(
            dataset_rules=dataset_rules,
            raw_rules_data=rules_dict,
            validated_conditions=validated_conditions,
        )
        resolver.buildDependencyGraph(target_rule_prefix=filter_rules)
        relevant_rules = resolver.getRelevantRules()  # Dict[str, ModelRule]

        # ---- choose roots for the plan ------------------------------------------
        # If a filter prefix is provided, prefer roots drawn from the relevant set first.
        if filter_rules:
            entry_rule_ids: List[str] = [
                rid for rid in relevant_rules if rid.startswith(filter_rules)
            ]
            if not entry_rule_ids:
                raise ValueError(
                    f"No rule ID in dataset '{focus_dataset}' starts with '{filter_rules}'"
                )
        else:
            entry_rule_ids = list(relevant_rules.keys())

        # ---- build plan + compile to ValidationPlan ------------------------------
        val_plan: ValidationPlan = resolver.build_plan_and_schedule(
            entry_rule_ids=entry_rule_ids,
            rules_dict=rules_dict,
            checkfunctions_dict=checkfunctions_dict,
            exec_ctx=None,  # supply a runtime context later if you want gated edges
        )

        return val_plan

    @staticmethod
    def load_json_rules_with_dependencies_and_types(
        json_rule_file: str,
        focus_dataset: Optional[str] = "",
        filter_rules: Optional[str] = None,
        conditions_list: Optional[List[str]] = None,
    ) -> Tuple[ValidationPlan, Dict[str, str], Dict[str, Any]]:
        """
        Load CR JSON, build the dependency graph with RuleDependencyResolver,
        select relevant rules, and return both an execution-ready ValidationPlan
        (parents preserved, topo-ordered nodes + layers) and a column type mapping.

        Returns:
            Tuple of (ValidationPlan, Dict[column_name, pandas_dtype], Dict[model_data])
        """
        model_data = JsonLoader.load_json_rules(json_rule_file)

        # ---- dataset + base maps ------------------------------------------------
        datasets = model_data.get("ModelDatasets", {})
        if focus_dataset not in datasets:
            raise ValueError(
                f"Focus dataset '{focus_dataset}' not found in rules file '{json_rule_file}'"
            )

        dataset = datasets[focus_dataset]
        dataset_rules = dataset.get("ModelRules", [])
        rules_dict = model_data.get("ModelRules", {})
        checkfunctions_dict = OrderedDict(model_data.get("CheckFunctions", {}))
        validated_conditions = JsonLoader._resolve_requested_conditions(
            model_data, conditions_list
        )

        # ---- build dependency graph (closure + diagnostics) --------------------
        resolver = RuleDependencyResolver(
            dataset_rules=dataset_rules,
            raw_rules_data=rules_dict,
            validated_conditions=validated_conditions,
        )
        resolver.buildDependencyGraph(target_rule_prefix=filter_rules)
        relevant_rules = resolver.getRelevantRules()  # Dict[str, ModelRule]

        # ---- extract column type mapping from filtered rules -------------------
        column_types = resolver.getColumnTypeMapping()

        # ---- choose roots for the plan ------------------------------------------
        # If a filter prefix is provided, prefer roots drawn from the relevant set first.
        if filter_rules:
            entry_rule_ids: List[str] = [
                rid for rid in relevant_rules if rid.startswith(filter_rules)
            ]
            if not entry_rule_ids:
                raise ValueError(
                    f"No rule ID in dataset '{focus_dataset}' starts with '{filter_rules}'"
                )
        else:
            entry_rule_ids = list(relevant_rules.keys())

        # ---- build plan + compile to ValidationPlan ------------------------------
        val_plan: ValidationPlan = resolver.build_plan_and_schedule(
            entry_rule_ids=entry_rule_ids,
            rules_dict=rules_dict,
            checkfunctions_dict=checkfunctions_dict,
            exec_ctx=None,  # supply a runtime context later if you want gated edges
        )

        return val_plan, column_types, model_data
