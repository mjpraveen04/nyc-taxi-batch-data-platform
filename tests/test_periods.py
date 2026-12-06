import sys
from datetime import date
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipelines" / "dags"))
from lib.periods import (default_feature_quarter, default_ingest_month,  # noqa: E402
                         quarter_months, shift_month)


@pytest.mark.parametrize("ym, delta, expected", [
    ((2024, 3), -2, (2024, 1)),
    ((2024, 1), -2, (2023, 11)),
    ((2024, 12), 1, (2025, 1)),
])
def test_shift_month(ym, delta, expected):
    assert shift_month(*ym, delta) == expected


def test_ingest_month_respects_publication_lag():
    assert default_ingest_month(date(2024, 5, 15)) == (2024, 3)
    assert default_ingest_month(date(2024, 2, 15)) == (2023, 12)


@pytest.mark.parametrize("run_date, expected", [
    (date(2024, 5, 20), (2024, 1)),    # March published -> Q1 complete
    (date(2024, 8, 20), (2024, 2)),
    (date(2024, 2, 20), (2023, 4)),    # December published -> previous year's Q4
    (date(2024, 4, 20), (2023, 4)),    # only February published -> Q1 not complete yet
])
def test_feature_quarter(run_date, expected):
    assert default_feature_quarter(run_date) == expected


def test_quarter_months():
    assert quarter_months(4) == [10, 11, 12]
    with pytest.raises(ValueError):
        quarter_months(5)
