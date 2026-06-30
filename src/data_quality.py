"""Lightweight, framework-free data-quality checks.

Each check returns a ``QualityResult`` so the pipeline can log, emit metrics,
and decide whether to fail the batch. Building quality gates directly into the
pipeline is how data defects are caught before they reach the serving layer.
"""
from dataclasses import dataclass
from typing import List

from pyspark.sql import DataFrame, functions as F


@dataclass(frozen=True)
class QualityResult:
    check: str
    passed: bool
    failing_rows: int
    detail: str = ""


def check_not_null(df: DataFrame, columns: List[str]) -> QualityResult:
    """Fail if any of ``columns`` contains nulls."""
    condition = None
    for col in columns:
        c = F.col(col).isNull()
        condition = c if condition is None else (condition | c)
    failing = df.filter(condition).count() if columns else 0
    return QualityResult(
        check=f"not_null({', '.join(columns)})",
        passed=failing == 0,
        failing_rows=failing,
    )


def check_value_range(df: DataFrame, column: str, low: float, high: float) -> QualityResult:
    """Fail if ``column`` has values outside the inclusive ``[low, high]`` range."""
    failing = df.filter((F.col(column) < low) | (F.col(column) > high)).count()
    return QualityResult(
        check=f"range({column} in [{low}, {high}])",
        passed=failing == 0,
        failing_rows=failing,
    )


def check_unique(df: DataFrame, columns: List[str]) -> QualityResult:
    """Fail if the combination of ``columns`` is not unique."""
    total = df.count()
    distinct = df.select(*columns).distinct().count()
    dupes = total - distinct
    return QualityResult(
        check=f"unique({', '.join(columns)})",
        passed=dupes == 0,
        failing_rows=dupes,
    )


def run_quality_suite(df: DataFrame, config: dict) -> List[QualityResult]:
    """Run the configured quality suite and return all results."""
    dq = config["data_quality"]
    return [
        check_not_null(df, dq["required_columns"]),
        check_value_range(
            df, "watch_seconds", dq["watch_seconds_min"], dq["watch_seconds_max"]
        ),
    ]
