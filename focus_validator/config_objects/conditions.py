"""Model Conditions, which FOCUS models before 1.5 call ApplicabilityCriteria.

The validator works with Conditions throughout. normalize_model_conditions is the
only place that knows the pre-1.5 name, so it can be removed once pre-1.5 models
are no longer supported.
"""

from typing import Any, Dict, Iterable, List, Optional, Tuple

CONDITIONS_KEY = "Conditions"
LEGACY_CONDITIONS_KEY = "ApplicabilityCriteria"
ALL_CONDITIONS = "ALL"


def _rename_legacy_key(data: Dict[str, Any]) -> None:
    if LEGACY_CONDITIONS_KEY in data and CONDITIONS_KEY not in data:
        data[CONDITIONS_KEY] = data.pop(LEGACY_CONDITIONS_KEY)


def normalize_model_conditions(model_data: Dict[str, Any]) -> Dict[str, Any]:
    """Rename pre-1.5 ApplicabilityCriteria keys to Conditions, in place.

    Applies to the top-level registry and to each entry in ModelRules.
    Returns model_data for convenience.
    """
    _rename_legacy_key(model_data)
    for rule in (model_data.get("ModelRules") or {}).values():
        if isinstance(rule, dict):
            _rename_legacy_key(rule)
    return model_data


def parse_conditions_arg(value: Optional[str]) -> List[str]:
    """Split a comma-separated conditions argument into names.

    Blank entries are dropped. "ALL" is passed through for resolve_conditions.
    """
    if not value:
        return []
    return [name.strip() for name in value.split(",") if name.strip()]


def resolve_conditions(
    requested: Optional[List[str]], available: Iterable[str]
) -> Tuple[List[str], List[str]]:
    """Resolve requested condition names against those a model defines.

    "ALL" (case insensitive, given alone) selects every available condition.
    Returns (resolved, unknown): the requested names the model defines, in
    request order, and the names it does not define.
    """
    available_list = list(available)
    if not requested:
        return [], []
    if len(requested) == 1 and requested[0].strip().upper() == ALL_CONDITIONS:
        return available_list, []

    known = set(available_list)
    resolved = [name for name in requested if name in known]
    unknown = [name for name in requested if name not in known]
    return resolved, unknown
