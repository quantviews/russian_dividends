"""Reviewed official additions to the CSV projection; raw aggregator data stay intact."""
from datetime import date
from decimal import Decimal
import json
import hashlib
from io import BytesIO
from pathlib import Path
import xml.etree.ElementTree as ET
from datetime import datetime

import polars as pl

SUPPLEMENTS_PATH = Path(__file__).resolve().parent / "metadata/official_dividends.json"
KEY = ["closing_date", "year", "period_type"]
FOREIGN_PATH = SUPPLEMENTS_PATH.with_name("foreign_dividends.json")


def normalize_foreign(frame, ticker, path=FOREIGN_PATH):
    """Project reviewed foreign dividends to gross RUB; never mutate source amounts.

    Legacy currency-less rows are accepted only at reviewed dates and amounts.
    A fresh foreign payment needs review instead of silently becoming rubles.
    """
    registry = json.loads(Path(path).read_text(encoding="utf-8"))
    if registry["schema_version"] != 1:
        raise ValueError("Unsupported foreign dividend schema")
    # Separate reviewed registries keep previously accepted issuers immutable.
    if Path(path) == FOREIGN_PATH and ticker.isalnum():
        extra_path = FOREIGN_PATH.with_name(f"foreign_dividends_{ticker}.json")
        if extra_path.exists():
            extra = json.loads(extra_path.read_text(encoding="utf-8"))
            if extra["schema_version"] != 1 or any(r["ticker"] != ticker for r in extra["entries"]):
                raise ValueError("Invalid issuer foreign dividend registry")
            registry["entries"].extend(extra["entries"])
    entries = [r for r in registry["entries"] if r["ticker"] == ticker]
    if not entries:
        if "currency" in frame.columns and frame.filter(pl.col("currency") != "RUB").height:
            raise ValueError(f"{ticker}: unreviewed foreign dividends")
        return frame.drop("currency") if "currency" in frame.columns else frame
    rows = frame.to_dicts()
    seen = set()
    claimed_dates = set()
    for entry in entries:
        record = entry["closing_date"]
        if record in seen:
            raise ValueError("Duplicate foreign dividend date")
        seen.add(record)
        dates = {record, *entry.get("accepted_raw_dates", [])}
        if claimed_dates & dates:
            raise ValueError("Overlapping foreign dividend date aliases")
        claimed_dates.update(dates)
        if entry.get("security_type") == "depositary_receipt" and entry.get("amount_basis") != "original_per_gdr":
            raise ValueError("Unverified GDR amount basis")
        if entry.get("amount_basis") == "original_per_gdr":
            if (entry.get("normalization_factor") != "1" or not entry.get("isin")
                    or Decimal(entry.get("gdrs_per_share", "0")) <= 0
                    or not entry.get("basis_sources")):
                raise ValueError("Unverified GDR amount basis")
        rate_file = Path(path).parent.parent / entry["rate_path"]
        content = rate_file.read_bytes()
        if hashlib.sha256(content).hexdigest() != entry["rate_sha256"]:
            raise ValueError("CBR evidence hash mismatch")
        tree = ET.fromstring(content)
        effective = datetime.strptime(tree.attrib["Date"], "%d.%m.%Y").date()
        ccy = next(v for v in tree if v.findtext("CharCode") == entry["original_currency"])
        rate = Decimal(ccy.findtext("Value").replace(",", ".")) / Decimal(ccy.findtext("Nominal"))
        amount = Decimal(entry["original_amount"])
        rubles = Decimal(entry["dividend_value"])
        if (entry["fx_policy"] != "CBR_record_date" or entry["output_currency"] != "RUB"
                or not amount.is_finite() or amount <= 0 or rate <= 0
                or rate != Decimal(entry["rate"]) or amount * rate != rubles
                or effective.isoformat() != entry["rate_date"]
                or not 0 <= (date.fromisoformat(record) - effective).days <= 10):
            raise ValueError("Invalid foreign dividend conversion")
        matching = [r for r in rows if r["closing_date"] in dates]
        if len(matching) > 1:
            raise ValueError(f"{ticker}: duplicate dividend at {record}")
        accepted = {Decimal(v) for v in entry["accepted_raw_amounts"]}
        for old in matching:
            value = Decimal(str(old["dividend_value"]))
            currency = old.get("currency")
            if not ((currency in (None, entry["original_currency"]) and value in accepted)
                    or (currency in (None, "RUB") and value == rubles)):
                raise ValueError(f"{ticker}: unreviewed amount/currency at {record}")
        rows = [r for r in rows if r["closing_date"] not in dates]
        rows.append({**{k: entry[k] for k in KEY}, "dividend_value": float(rubles), "currency": "RUB"})
    if any(r.get("currency", "RUB") != "RUB" or (
            r["closing_date"] not in seen and r["dividend_value"] > 0 and r.get("currency") != "RUB") for r in rows):
        raise ValueError(f"{ticker}: unreviewed foreign dividend date")
    schema = {k: v for k, v in frame.schema.items() if k != "currency"}
    return pl.DataFrame([{k: r[k] for k in schema} for r in rows], schema=schema).sort(
        ["closing_date", "year"], descending=True, nulls_last=True, maintain_order=True)


def merge_official(frame, ticker, path=SUPPLEMENTS_PATH):
    if path is None:
        return frame
    registry = json.loads(Path(path).read_text(encoding="utf-8"))
    if registry["schema_version"] != 1:
        raise ValueError("Unsupported official dividend supplement schema")
    seen = set()
    for row in registry["entries"]:
        if row["ticker"] != ticker:
            continue
        key = tuple(str(row[k]) for k in KEY)
        if key in seen:
            raise ValueError("Duplicate official dividend key")
        seen.add(key)
        amount = Decimal(row["dividend_value"])
        if (row["status"] != "approved" or row["basis_verified"] is not True
                or row["amount_basis"] != "original_per_share" or row["currency"] != "RUB"
                or not amount.is_finite() or amount <= 0
                or not row.get("isin") or not row.get("regnumber") or not row.get("event_id")
                or len(row.get("source_sha256", "")) != 64):
            raise ValueError("Unverified official dividend supplement")
        date.fromisoformat(row["closing_date"])
        date.fromisoformat(row["basis_reviewed_at"][:10])
        match = pl.all_horizontal([pl.col(k).cast(pl.String) == str(row[k]) for k in KEY])
        old = frame.filter(match)
        if old.height > 1:
            raise ValueError(f"{ticker}: ambiguous duplicate raw dividend key {key}")
        if any(Decimal(str(v)) != amount for v in old["dividend_value"].to_list()):
            raise ValueError(f"{ticker}: raw dividend conflicts with official supplement {key}")
        addition = pl.DataFrame([{k: row[k] for k in KEY} | {"dividend_value": float(amount)}]).cast(frame.schema)
        frame = pl.concat([frame.filter(~match.fill_null(False)), addition])
    return frame.sort(["closing_date", "year"], descending=True, nulls_last=True, maintain_order=True) if seen else frame


def verified_csv_extension(baseline, current, ticker):
    """Acceptance exception for evidence-backed additions; never for changed raw CSV."""
    registry = json.loads(SUPPLEMENTS_PATH.read_text(encoding="utf-8"))
    entries = [r for r in registry['entries'] if r['ticker'] == ticker]
    if not entries or any(r.get('normalization_factor') != '1' for r in entries):
        return False
    project = SUPPLEMENTS_PATH.parent.parent
    for row in entries:
        manifest_path = (project/row['manifest_path']).resolve()
        if not manifest_path.is_relative_to(project.resolve()):
            return False
        if hashlib.sha256(manifest_path.read_bytes()).hexdigest() != row['manifest_sha256']:
            return False
        manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
        for relative, sha in manifest['artifacts'].items():
            p = (manifest_path.parent/relative).resolve()
            if not p.is_relative_to(manifest_path.parent) or hashlib.sha256(p.read_bytes()).hexdigest() != sha:
                return False
        facts = pl.read_parquet(manifest_path.parent/'events.parquet').filter(pl.col('event_id') == row['event_id']).to_dicts()
        if len(facts) != 1:
            return False
        e = facts[0]
        if (e['ticker'], e['status'], e['amount'], e['record_date'], e['sha256']) != (
                ticker, 'approved', row['dividend_value'], row['closing_date'], row['source_sha256']):
            return False
    schema = {'closing_date': pl.String, 'year': pl.Int64, 'dividend_value': pl.Float64}
    original = pl.read_csv(BytesIO(baseline), schema_overrides=schema)
    actual = pl.read_csv(BytesIO(current), schema_overrides=schema)
    expected = merge_official(original, ticker)
    return expected.equals(actual)
