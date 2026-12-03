"""Data-contract validation: schema check, type coercion and row-level quality rules.

Rows that violate a ``reject`` rule are separated into a quarantine frame, together with
the list of violated rules (``_reject_reasons``). ``warn`` rules only count failures.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import yaml

METADATA_PREFIX = "_"


class SchemaContractError(Exception):
    """Raised when a batch does not have the columns promised by the contract (schema drift)."""


class DataQualityGateError(Exception):
    """Raised when a batch fails the batch-level quality gate (too many rejects / too few rows)."""


@dataclass
class RuleResult:
    rule: str
    severity: str
    failed: int
    total: int

    @property
    def pass_rate(self) -> float:
        return 1.0 if self.total == 0 else 1 - self.failed / self.total


@dataclass
class ValidationResult:
    valid: pd.DataFrame
    quarantine: pd.DataFrame
    rule_results: list[RuleResult] = field(default_factory=list)

    @property
    def reject_rate(self) -> float:
        total = len(self.valid) + len(self.quarantine)
        return 0.0 if total == 0 else len(self.quarantine) / total


def load_contract(path: str | Path) -> dict[str, Any]:
    with open(path, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


# --------------------------------------------------------------------------- schema / types
def check_schema(df: pd.DataFrame, contract: dict[str, Any]) -> None:
    expected = [c["source"] for c in contract["schema"]]
    missing = [c for c in expected if c not in df.columns]
    if missing:
        raise SchemaContractError(f"missing columns {missing}; got {list(df.columns)}")


def _blank_to_na(s: pd.Series) -> pd.Series:
    s = s.astype("string").str.strip()
    return s.mask(s == "", pd.NA)


def coerce_types(df: pd.DataFrame, contract: dict[str, Any]) -> tuple[pd.DataFrame, dict[str, pd.Series]]:
    """Return a frame with target column names and proper dtypes, plus a mask per column of
    values that were present but could not be parsed (type errors)."""
    out = pd.DataFrame(index=df.index)
    type_errors: dict[str, pd.Series] = {}
    for col in contract["schema"]:
        raw = _blank_to_na(df[col["source"]])
        target, typ = col["target"], col["type"]
        if typ == "string":
            parsed = raw
        elif typ in ("integer", "decimal"):
            num = pd.to_numeric(raw, errors="coerce")
            if typ == "integer":
                non_int = num.notna() & (np.floor(num) != num)
                num = num.mask(non_int)
                parsed = num.astype("Int64")
            else:
                parsed = num.astype("float64")
        elif typ == "timestamp":
            parsed = pd.to_datetime(raw, errors="coerce", format="%Y-%m-%d %H:%M:%S")
        else:  # pragma: no cover - guarded by contract tests
            raise ValueError(f"unknown type {typ}")
        type_errors[target] = raw.notna() & pd.Series(parsed, index=df.index).isna()
        out[target] = parsed
    return out, type_errors


# --------------------------------------------------------------------------- rules
def _rule_mask(typed: pd.DataFrame, rule: dict[str, Any]) -> pd.Series:
    """Return boolean Series: True where the row FAILS the rule (nulls never fail value rules)."""
    check = rule["check"]
    if check == "expression":
        ok = typed.eval(rule["expression"], engine="python")
        return ~pd.Series(ok, index=typed.index).fillna(True).astype(bool)
    s = typed[rule["column"]]
    present = s.notna()
    if check == "not_null":
        return ~present
    if check == "regex":
        ok = s.astype("string").str.match(rule["pattern"]).fillna(True).astype(bool)
        return present & ~ok
    if check == "between":
        return present & ~s.between(rule["min"], rule["max"]).fillna(True).astype(bool)
    if check == "date_between":
        lo, hi = pd.Timestamp(rule["min"]), pd.Timestamp(rule["max"]) + pd.Timedelta(days=1)
        return present & ~((s >= lo) & (s < hi)).fillna(True).astype(bool)
    if check == "not_equal":
        return present & (s == rule["value"]).fillna(False).astype(bool)
    if check == "greater_than":
        return present & ~(s > rule["value"]).fillna(True).astype(bool)
    raise ValueError(f"unknown check {check}")


def _join_flags(flags: pd.DataFrame) -> pd.Series:
    """Vectorised 'rule_a;rule_b' string of the True columns of each row."""
    out = pd.Series("", index=flags.index, dtype=object)
    for c in flags.columns:
        out = out + np.where(flags[c].to_numpy(dtype=bool), c + ";", "")
    return out.str.rstrip(";").astype("string")


def validate_frame(raw: pd.DataFrame, contract: dict[str, Any]) -> ValidationResult:
    check_schema(raw, contract)
    raw = raw.reset_index(drop=True)
    typed, type_errors = coerce_types(raw, contract)
    total = len(raw)

    reject_masks: dict[str, pd.Series] = {}
    results: list[RuleResult] = []

    # implicit rules generated from the schema section
    for col in contract["schema"]:
        t = col["target"]
        reject_masks[f"type_{t}"] = type_errors[t]
        if col["required"]:
            reject_masks[f"required_{t}"] = typed[t].isna() & ~type_errors[t]
    for name, mask in reject_masks.items():
        results.append(RuleResult(name, "reject", int(mask.sum()), total))

    warn_masks: dict[str, pd.Series] = {}
    for rule in contract["rules"]:
        mask = _rule_mask(typed, rule).astype(bool)
        results.append(RuleResult(rule["name"], rule["severity"], int(mask.sum()), total))
        (reject_masks if rule["severity"] == "reject" else warn_masks)[rule["name"]] = mask

    reasons = pd.DataFrame(reject_masks).astype(bool) if reject_masks else pd.DataFrame(index=raw.index)
    is_rejected = reasons.any(axis=1) if len(reasons.columns) else pd.Series(False, index=raw.index)

    meta_cols = [c for c in raw.columns if c.startswith(METADATA_PREFIX)]

    quarantine = raw.loc[is_rejected].copy()
    if len(quarantine):
        quarantine["_reject_reasons"] = _join_flags(reasons.loc[is_rejected])
    else:
        quarantine["_reject_reasons"] = pd.Series(dtype="string")

    valid = typed.loc[~is_rejected].copy()
    for c in meta_cols:
        valid[c] = raw.loc[~is_rejected, c]
    if warn_masks:
        w = pd.DataFrame(warn_masks).loc[~is_rejected]
        valid["_dq_warnings"] = _join_flags(w)
    else:
        valid["_dq_warnings"] = ""
    return ValidationResult(valid.reset_index(drop=True), quarantine.reset_index(drop=True), results)


def enforce_quality_gate(result: ValidationResult, contract: dict[str, Any], batch: str) -> None:
    gate = contract.get("quality_gate", {})
    total = len(result.valid) + len(result.quarantine)
    min_rows = gate.get("min_rows_per_batch", 0)
    if total < min_rows:
        raise DataQualityGateError(f"batch {batch}: only {total} rows (< {min_rows})")
    max_rate = gate.get("max_reject_rate", 1.0)
    if result.reject_rate > max_rate:
        raise DataQualityGateError(f"batch {batch}: reject rate {result.reject_rate:.2%} exceeds {max_rate:.2%}")
