from typing import List, Tuple


class FocusValidationError(Exception):
    pass


class RuleDependencyCycleError(FocusValidationError, ValueError):
    """The rules model has a dependency loop, so its rules cannot be ordered.

    loops holds one entry per loop: (members, path). members lists every rule
    in the loop, sorted. path is one closed path through it in which each rule
    depends on the next. blocked lists every rule that could not be scheduled,
    including rules that only depend on a loop.
    """

    def __init__(
        self, loops: List[Tuple[List[str], List[str]]], blocked: List[str]
    ) -> None:
        self.loops = loops
        self.blocked = blocked
        super().__init__(self._describe())

    def _describe(self) -> str:
        count = len(self.loops)
        lines = [
            f"The FOCUS rules model has {count} rule dependency "
            f"loop{'s' if count != 1 else ''}, so its rules cannot be ordered "
            "for validation. This is a problem in the model file, not in the "
            "data being validated."
        ]
        in_loops = set()
        for i, (members, path) in enumerate(self.loops, 1):
            in_loops.update(members)
            lines.append("")
            lines.append(f"Loop {i}: {len(members)} rules.")
            if path:
                lines.append(
                    "  One path through it, where each rule depends on the next:"
                )
                lines.append("    " + " -> ".join(path))
            lines.append("  Rules in the loop:")
            lines.extend(f"    {rule_id}" for rule_id in members)
        downstream = len(set(self.blocked) - in_loops)
        if downstream:
            lines.append("")
            lines.append(
                f"{downstream} other rule{'s' if downstream != 1 else ''} "
                "depend on these loops and cannot run either."
            )
        return "\n".join(lines)


class FocusNotImplementedError(FocusValidationError):
    def __init__(self, msg=None):
        super().__init__(msg)


class UnsupportedVersion(FocusValidationError):
    pass


class FailedDownloadError(FocusValidationError):
    pass


class InvalidRuleException(ValueError):
    """Raised when a rule's requirement/spec is invalid or incomplete."""

    pass
