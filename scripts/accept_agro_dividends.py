"""Preview/apply the reviewed AGRO projection to moexutils; update only adj_close."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT.parent / "moexutils"))
sys.path.insert(0, str(ROOT))
import polars as pl
from moexutils import stocks, lake

OUT = ROOT / "artifacts/agro-20261202"


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    registry = json.loads((ROOT / "metadata/foreign_dividends_AGRO.json").read_text(encoding="utf-8"))
    assert all(r["isin"] == "US7496552057" and r["gdrs_per_share"] == "5"
        and r["normalization_factor"] == "1" and r["amount_basis"] == "original_per_gdr" for r in registry["entries"])
    assert stocks.load_splits().filter(pl.col("ticker") == "AGRO").is_empty(), "AGRO basis changed"
    assert stocks.load_renames().filter((pl.col("old") == "AGRO") | (pl.col("new") == "AGRO")).is_empty(), "AGRO merged with another security"
    dividends = stocks.load_dividends("AGRO")
    assert dividends.height == 16, dividends
    before = stocks.read_stocks(["AGRO"], merge_renames=False).sort("date")
    assert before.height > 0 and before.select("date", "ticker").is_duplicated().sum() == 0
    candidate, skipped = stocks.adj_close(before, dividends, stocks.load_splits())
    assert not skipped, skipped
    assert before.drop("adj_close").equals(candidate.drop("adj_close"))
    old_dividends = stocks.load_dividends("AGRO", str(ROOT / "artifacts/agro-20261202/before-data"))
    old_model, _ = stocks.adj_close(before, old_dividends, stocks.load_splits(), ex_dates={})
    last_ex = stocks.ex_dividend_pos(before["date"].to_list(), dividends["closing_date"].max())
    assert candidate.slice(last_ex).equals(old_model.slice(last_ex))
    years = (before["date"][-1] - before["date"][0]).days / 365.25
    def cagr(frame):
        return (frame["adj_close"][-1] / frame["adj_close"][0]) ** (1 / years) - 1
    details = []
    ex_dates = stocks.load_dividend_ex_dates("AGRO")
    for row in dividends.iter_rows(named=True):
        pos = stocks.ex_dividend_pos(before["date"].to_list(), row["closing_date"], ex_dates.get(row["closing_date"]))
        if pos <= 0:
            details.append(dict(record_date=str(row["closing_date"]), rubles=row["dividend_value"],
                                applied=False, reason="before_MOEX_price_history"))
            continue
        details.append(dict(record_date=str(row["closing_date"]), rubles=row["dividend_value"],
                            applied=True,
                            reviewed_ex_date=str(ex_dates[row["closing_date"]]) if row["closing_date"] in ex_dates else None,
                            previous_close=before["close"][pos-1],
                            ex_date=str(ex_dates.get(row["closing_date"], before["date"][pos])),
                            first_observed_ex_date=str(before["date"][pos]),
                            yield_pct=100 * row["dividend_value"] / before["close"][pos-1]))
    result = dict(status="preview", observed_at=datetime.now(timezone.utc).isoformat(),
                  csv_sha256=sha(ROOT / "data/AGRO.csv"), registry_sha256=sha(ROOT / "metadata/foreign_dividends_AGRO.json"),
                  consumer_code_sha256=sha(Path(stocks.__file__)),
                  ex_dates_sha256=sha(Path(stocks.DIVIDEND_EX_DATES_FILE)),
                  rows=before.height, start=str(before["date"][0]), end=str(before["date"][-1]),
                  old_model_cagr_pct=cagr(old_model)*100, new_model_cagr_pct=cagr(candidate)*100,
                  cagr_change_pp=(cagr(candidate)-cagr(old_model))*100, dividends=details,
                  changed_rows=lake.changed_rows(before, candidate, ["date", "ticker"]).height)
    assert sum(r["applied"] for r in details) == 14
    may = next(r for r in details if r["record_date"] == "2015-05-22")
    assert may["ex_date"] == "2015-05-21" and may["first_observed_ex_date"] == "2015-05-25" and may["previous_close"] == 429
    if not args.apply:
        if (OUT / "acceptance.json").exists():
            prior = json.loads((OUT / "acceptance.json").read_text())
            assert prior["csv_sha256"] == result["csv_sha256"]
            assert prior["registry_sha256"] == result["registry_sha256"]
            assert prior["ex_dates_sha256"] == result["ex_dates_sha256"]
            assert candidate.equals(pl.read_parquet(OUT / "stocks-candidate.parquet"))
            result["status"] = "verified_existing_acceptance"
        else:
            before.write_parquet(OUT / "stocks-before.parquet")
            candidate.write_parquet(OUT / "stocks-candidate.parquet")
            (OUT / "preview.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    else:
        preview = json.loads((OUT / "preview.json").read_text())
        assert preview["csv_sha256"] == result["csv_sha256"]
        assert preview["registry_sha256"] == result["registry_sha256"]
        assert preview["ex_dates_sha256"] == result["ex_dates_sha256"]
        assert preview["consumer_code_sha256"] == result["consumer_code_sha256"]
        saved = pl.read_parquet(OUT / "stocks-before.parquet")
        accepted = pl.read_parquet(OUT / "stocks-candidate.parquet")
        assert candidate.equals(accepted) and (before.equals(saved) or before.equals(accepted)), "Concurrent change"
        counts = {}
        with lake.session() as con:
            con.execute("BEGIN")
            try:
                for table in ("stocks", "stocks_adjusted"):
                    # Check all other securities, including RUAL, before/after the targeted UPDATE.
                    other_sql = f"SELECT count(*), bit_xor(hash(date,ticker,adj_close)) FROM lake.{table} WHERE ticker <> 'AGRO'"
                    others_before = con.execute(other_sql).fetchone()
                    current = con.execute(f"SELECT * FROM lake.{table} WHERE ticker='AGRO' ORDER BY date").pl()
                    if table == "stocks":
                        assert current.equals(before), "Concurrent change"
                    assert current.select("date", "ticker").equals(candidate.select("date", "ticker"))
                    target = current.drop("adj_close").join(candidate.select("date", "ticker", "adj_close"),
                        on=["date", "ticker"], how="left").select(current.columns).sort("date")
                    backup = OUT / f"{table}-before-apply.parquet"
                    if not backup.exists():
                        current.write_parquet(backup)
                    target.write_parquet(OUT / f"{table}-accepted.parquet")
                    delta = lake.changed_rows(current, target, ["date", "ticker"])
                    counts[table] = delta.height
                    if delta.height:
                        con.register("_agro_dividend_delta", delta.select("date", "ticker", "adj_close"))
                        con.execute(f"UPDATE lake.{table} AS t SET adj_close=s.adj_close FROM _agro_dividend_delta AS s WHERE t.date=s.date AND t.ticker=s.ticker")
                        con.unregister("_agro_dividend_delta")
                    assert con.execute(other_sql).fetchone() == others_before, "Other securities changed"
                con.execute("COMMIT")
            except BaseException:
                con.execute("ROLLBACK")
                raise
        for table in counts:
            actual = lake.query(f"SELECT * FROM {lake.ref(table)} WHERE ticker='AGRO' ORDER BY date")
            assert actual.equals(pl.read_parquet(OUT / f"{table}-accepted.parquet"))
        repeated, rejected = stocks.adj_close(candidate, dividends, stocks.load_splits())
        assert not rejected and repeated.equals(candidate)
        result.update(status="accepted", updated_rows=counts)
        acceptance = OUT / "acceptance.json"
        if not acceptance.exists():
            acceptance.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
