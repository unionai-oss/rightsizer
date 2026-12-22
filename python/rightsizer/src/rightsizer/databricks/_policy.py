"""Databricks cluster policy evaluator (managed-ml.md §4).

Enforces ``fixed``, ``forbidden``, ``allowlist``, ``blocklist``, ``range``, and
``unlimited`` rules from a cluster policy JSON definition before any patch or
submission is emitted.
"""

from __future__ import annotations

import json
import re
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple


class PolicyViolation(ValueError):
    """Raised when a candidate node_type_id or cluster field violates a Databricks cluster policy."""

    def __init__(self, field: str, message: str) -> None:
        super().__init__(message)
        self.field = field


class ClusterPolicy:
    """Evaluates Databricks cluster policy rules (e.g. from ``cluster_policies.get``)."""

    def __init__(self, definition: Mapping[str, Any]) -> None:
        if isinstance(definition, str):
            definition = json.loads(definition)
        self.rules: Dict[str, Dict[str, Any]] = {k: dict(v) for k, v in definition.items() if isinstance(v, Mapping)}

    @classmethod
    def from_json(cls, text: str) -> "ClusterPolicy":
        return cls(json.loads(text))

    def check(self, field: str, value: Any) -> Tuple[bool, Optional[str]]:
        """Check whether ``value`` is permitted for ``field``."""
        rule = self.rules.get(field)
        if rule is None:
            return True, None
        kind = str(rule.get("type") or "").lower()
        if kind == "fixed":
            expected = rule.get("value")
            if value != expected:
                return False, f"cluster policy fixes {field} to {expected!r}, cannot set {value!r}"
        elif kind == "forbidden":
            return False, f"cluster policy forbids setting {field}"
        elif kind == "allowlist":
            allowed = list(rule.get("values") or ())
            if value not in allowed:
                return False, f"{value!r} is not in cluster policy {field} allowlist"
        elif kind == "blocklist":
            blocked = list(rule.get("values") or ())
            if value in blocked:
                return False, f"{value!r} is in cluster policy {field} blocklist"
        elif kind == "range":
            if isinstance(value, (int, float)):
                lo = rule.get("minValue")
                hi = rule.get("maxValue")
                if lo is not None and value < lo:
                    return False, f"{field}={value} below policy minValue {lo}"
                if hi is not None and value > hi:
                    return False, f"{field}={value} above policy maxValue {hi}"
        elif kind == "regex":
            pattern = rule.get("pattern")
            if isinstance(pattern, str):
                try:
                    if re.fullmatch(pattern, str(value)) is None:
                        return False, f"{value!r} does not match cluster policy {field} regex {pattern!r}"
                except re.error:
                    return False, f"invalid cluster policy {field} regex {pattern!r}"
        return True, None

    def validate_node_type(self, node_type: str, field: str = "node_type_id") -> None:
        ok, err = self.check(field, node_type)
        if not ok:
            raise PolicyViolation(field, err or f"cluster policy rejected {field}={node_type!r}")

    def filter_shapes(self, shapes: Sequence[Mapping[str, Any]], prior: Optional[str] = None) -> List[Dict[str, Any]]:
        """Return only shapes allowed by the ``node_type_id`` policy rule (preserving ``prior``)."""
        out: List[Dict[str, Any]] = []
        for s in shapes:
            name = s["name"]
            if name == prior or self.check("node_type_id", name)[0]:
                out.append(dict(s))
        return out
