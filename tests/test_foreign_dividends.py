from decimal import Decimal

import polars as pl
import pytest

from official_dividends import normalize_foreign
from adjust_splits import process_file


def test_reviewed_rual_four_payments_and_idempotence():
    frame = pl.DataFrame({"closing_date": ["2015-10-29", "2016-10-03", "2017-09-08", None],
        "year": [2015, 2016, 2017, 2022], "period_type": ["full year"] * 4,
        "dividend_value": [0.01645, 0.01645, 0.0197, 0.0]})
    result = normalize_foreign(frame, "RUAL")
    assert result.filter(pl.col("dividend_value") > 0).height == 4
    assert result.filter(pl.col("closing_date") == "2015-10-29")["dividend_value"][0] == float(Decimal("0.01645493026") * Decimal("65.3159"))
    assert result.filter(pl.col("closing_date") == "2016-10-03")["dividend_value"][0] == 1.0428642
    assert result.filter(pl.col("closing_date") == "2022-10-20")["dividend_value"][0] == 1.23181
    assert normalize_foreign(result, "RUAL").equals(result)
    with pytest.raises(ValueError, match="unreviewed"):
        normalize_foreign(frame.with_columns(pl.lit(1.0).alias("dividend_value")), "RUAL")
    with pytest.raises(ValueError, match="duplicate"):
        normalize_foreign(pl.concat([frame, frame.head(1)]), "RUAL")


def test_unknown_foreign_payment_fails_closed():
    frame = pl.DataFrame({"closing_date": ["2026-01-01"], "year": [2026],
        "period_type": ["half year"], "dividend_value": [0.02], "currency": ["USD"]})
    with pytest.raises(ValueError, match="unreviewed"):
        normalize_foreign(frame, "RUAL")
    with pytest.raises(ValueError, match="unreviewed"):
        normalize_foreign(frame, "UNKNOWN")


def test_csv_rebuild_preserves_raw(tmp_path):
    source = tmp_path / "raw.csv"
    source.write_text("closing_date,year,period_type,dividend_value,currency\n2017-09-08,2017,half year,0.0197,USD\n", encoding="utf-8")
    original = source.read_bytes()
    output = tmp_path / "out.csv"
    process_file("RUAL", str(source), str(output), {})
    first = output.read_bytes()
    process_file("RUAL", str(source), str(output), {})
    assert output.read_bytes() == first
    assert source.read_bytes() == original
    assert pl.read_csv(output).columns == ["closing_date", "year", "period_type", "dividend_value"]


def test_parser_preserves_currency_and_rejects_unreviewed_overwrite(tmp_path):
    import pandas as pd
    from dividend_parser import _currency, _parse_dividend_amount, _save_raw_csv
    assert _currency("0,0197 $") == "USD"
    assert _currency("0.0197 USD") == "USD"
    assert _parse_dividend_amount("0.0197 USD") == 0.0197
    source = tmp_path / "UNKNOWN.csv"
    source.write_text("previous snapshot", encoding="utf-8")
    frame = pd.DataFrame([dict(closing_date=pd.Timestamp("2021-09-10"), year=2021,
        period_type="half year", dividend_value=.89, currency="USD")])
    with pytest.raises(ValueError, match="unreviewed"):
        _save_raw_csv(frame, source.name, str(tmp_path))
    assert source.read_text(encoding="utf-8") == "previous snapshot"
