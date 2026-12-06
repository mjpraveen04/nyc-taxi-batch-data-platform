"""Pure date logic shared by the DAGs (no Airflow imports, unit-tested)."""
from __future__ import annotations

from datetime import date

# The TLC publishes each month's trip file roughly two months later.
PUBLICATION_LAG_MONTHS = 2


def shift_month(year: int, month: int, delta: int) -> tuple[int, int]:
    index = year * 12 + (month - 1) + delta
    return index // 12, index % 12 + 1


def default_ingest_month(run_date: date) -> tuple[int, int]:
    """Latest month expected to be published at run_date."""
    return shift_month(run_date.year, run_date.month, -PUBLICATION_LAG_MONTHS)


def default_feature_quarter(run_date: date) -> tuple[int, int]:
    """Latest quarter whose three months should all be ingested at run_date."""
    year, month = default_ingest_month(run_date)
    quarter = (month - 1) // 3 + 1
    if month % 3 != 0:  # last month of that quarter not published yet -> previous quarter
        quarter -= 1
        if quarter == 0:
            year, quarter = year - 1, 4
    return year, quarter


def quarter_months(quarter: int) -> list[int]:
    if quarter not in (1, 2, 3, 4):
        raise ValueError(f"quarter must be 1..4, got {quarter}")
    return [3 * quarter - 2, 3 * quarter - 1, 3 * quarter]
