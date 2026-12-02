"""Build reviewed USD/GDR -> RUB/GDR projection using pinned primary evidence."""
from datetime import datetime
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import xml.etree.ElementTree as ET
import requests

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "artifacts/agro-20261202/evidence"
TARGET = ROOT / "metadata/foreign_dividends_AGRO.json"
# Record date, financial year, period, USD/GDR, accepted aggregator amount, record evidence.
PAYMENTS = [
    ("2014-05-26", 2013, "full year", "0.24", "0.24", "article-172.html"),
    ("2014-10-03", 2014, "half year", "0.46", "0.46", "article-189.html"),
    ("2015-05-22", 2014, "full year", "0.47", "0.47", "article-283.html"),
    ("2015-10-02", 2015, "half year", "0.23", "0.23", "article-353.html"),
    ("2016-05-27", 2015, "full year", "0.58", "0.58", "article-501.html"),
    ("2016-09-23", 2016, "half year", "0.23", "0.23", "article-555.html"),
    ("2017-04-13", 2016, "full year", "0.58", "0.58", "article-657.html"),
    ("2017-09-14", 2017, "half year", "0.23", "0.23", "2017-bod.pdf"),
    ("2018-04-13", 2017, "full year", "0.29", "0.29", "article-777.html"),
    ("2018-09-14", 2018, "half year", "0.12", "0.12", "2018-bod.pdf"),
    ("2019-04-26", 2018, "full year", "0.39", "0.41", "article-891.html"),
    ("2019-09-13", 2019, "half year", "0.19", "0.19", "article-915.html"),
    ("2020-04-17", 2019, "full year", "0.32", "0.32", "2019.pdf"),
    ("2020-09-18", 2020, "half year", "0.19", "0.19", "article-977.html"),
    ("2021-04-16", 2020, "full year", "1.04", "1.04", "article-1027.html"),
    ("2021-09-10", 2021, "half year", "0.89", "0.89", "2021-egm.pdf"),
]


def main():
    import truststore
    truststore.inject_into_ssl()
    manifest = json.loads((EVIDENCE / "sources-v2.json").read_text(encoding="utf-8"))
    sources = {Path(r["path"]).name: r for r in manifest["sources"]}
    for row in sources.values():
        assert hashlib.sha256((ROOT / row["path"]).read_bytes()).hexdigest() == row["sha256"]
    moex = json.loads((EVIDENCE / "moex-AGRO.json").read_text(encoding="utf-8"))
    description = {r[0]:r[2] for r in moex["description"]["data"]}
    assert description["ISIN"] == "US7496552057" and description["TYPE"] == "depositary_receipt"
    assert "5 GDRs represent 1 share" in (EVIDENCE / "article-353.txt").read_text(encoding="utf-8")
    assert "7,0135" in (EVIDENCE / "distribution-octan.txt").read_text(encoding="utf-8")
    import fitz
    annual = fitz.open(EVIDENCE / "2019.pdf")
    assert any("17 April 2020" in page.get_text() for page in annual)
    entries = []
    for record, year, period, amount, old, source in PAYMENTS:
        rate_file = ROOT / f"metadata/fx/cbr-{record}.xml"
        url = "https://www.cbr.ru/scripts/XML_daily.asp?date_req=" + datetime.fromisoformat(record).strftime("%d/%m/%Y")
        if not rate_file.exists():
            response = requests.get(url, timeout=(15, 45))
            response.raise_for_status()
            rate_file.write_bytes(response.content)
        content = rate_file.read_bytes()
        tree = ET.fromstring(content)
        usd = next(v for v in tree if v.findtext("CharCode") == "USD")
        rate = Decimal(usd.findtext("Value").replace(",", ".")) / Decimal(usd.findtext("Nominal"))
        report = "2016.pdf" if year <= 2016 else "2023.pdf"
        entries.append(dict(ticker="AGRO", isin="US7496552057", security_type="depositary_receipt",
            closing_date=record, year=year, period_type=period, original_currency="USD", original_amount=amount,
            accepted_raw_amounts=sorted({amount, old}), accepted_raw_dates=["2014-10-01"] if record == "2014-10-03" else [],
            dividend_value=str(Decimal(amount) * rate), output_currency="RUB", fx_policy="CBR_record_date",
            rate=str(rate), rate_date=datetime.strptime(tree.attrib["Date"], "%d.%m.%Y").date().isoformat(),
            rate_url=url, rate_path=rate_file.relative_to(ROOT).as_posix(), rate_sha256=hashlib.sha256(content).hexdigest(),
            amount_basis="original_per_gdr", gdrs_per_share="5", normalization_factor="1", reviewed_at="2026-12-02",
            basis_sources=[sources["moex-AGRO.json"], sources["2021-egm.pdf"]],
            sources=[sources[source], sources[report]]))
    result = dict(schema_version=1, observed_at=manifest["observed_at"],
        basis_review=dict(ticker="AGRO", isin="US7496552057", price_unit="RUB per GDR", dividend_unit="RUB per GDR",
            gdrs_per_old_share="5", dividend_normalization_factor="1", share_distribution_ratio="7.0135",
            distributed_ticker="RAGR", distributed_isin="RU000A0JQUZ6", automatic_rename=False,
            note="Distribution of a different issuer's shares is not a split of the historical AGRO GDR series.",
            sources=[sources[n] for n in ("distribution-octan.html", "distribution.html", "moex-AGRO.json", "moex-RAGR.json", "ragr-history.pdf")]),
        entries=entries)
    if TARGET.exists():
        assert json.loads(TARGET.read_text(encoding="utf-8")) == result, "Pinned registry changed"
    else:
        TARGET.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps([{k:r[k] for k in ("closing_date", "original_amount", "rate", "dividend_value")} for r in entries], indent=2))


if __name__ == "__main__":
    main()
