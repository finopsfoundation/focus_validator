"""Model Conditions, which FOCUS models before 1.5 call ApplicabilityCriteria.

The validator works with Conditions throughout. normalize_model_conditions is the
only place that knows the pre-1.5 name, so it can be removed once pre-1.5 models
are no longer supported.
"""

import re
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Tuple

CONDITIONS_KEY = "Conditions"
LEGACY_CONDITIONS_KEY = "ApplicabilityCriteria"
ALL_CONDITIONS = "ALL"

# First FOCUS version whose model uses Conditions
CONDITIONS_MIN_VERSION = (1, 5)


@dataclass(frozen=True)
class ConditionsTerms:
    """User-facing names for conditions in a given FOCUS version."""

    option: str
    show_option: str
    label: str
    id_header: str


CONDITIONS_TERMS = ConditionsTerms(
    option="--conditions",
    show_option="--show-conditions",
    label="conditions",
    id_header="ConditionId",
)
LEGACY_CONDITIONS_TERMS = ConditionsTerms(
    option="--applicability-criteria",
    show_option="--show-applicability-criteria",
    label="applicability criteria",
    id_header="ApplicabilityCriteriaId",
)


def version_uses_conditions(version: Optional[str]) -> bool:
    """Return True if a FOCUS version (e.g. "1.4.0.1", "1.5-cr") uses Conditions.

    Compares major and minor only. Raises ValueError if the version does not
    start with a number.
    """
    match = re.match(r"\s*(\d+)(?:\.(\d+))?", version or "")
    if not match:
        raise ValueError(f"Cannot read FOCUS version '{version}'")
    major, minor = int(match.group(1)), int(match.group(2) or 0)
    return (major, minor) >= CONDITIONS_MIN_VERSION


def conditions_terms(version: Optional[str]) -> ConditionsTerms:
    """Return the user-facing names for conditions in a FOCUS version."""
    if version_uses_conditions(version):
        return CONDITIONS_TERMS
    return LEGACY_CONDITIONS_TERMS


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
