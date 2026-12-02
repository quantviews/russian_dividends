"""Download primary RUAL evidence and pin CBR record-date rates (TLS verified)."""
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import xml.etree.ElementTree as ET

import requests

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "artifacts/rual-20261202"
SOURCES = {
    "history.html": "https://www.rusal.ru/investors/information-for-shareholders/dividend/",
    "2015.pdf": "https://echanges.dila.gouv.fr/OPENDATA/AMF/BWR/8888/01/FCBWR092524_20160429.pdf",
    "2016.pdf": "https://www.hkexnews.hk/listedco/listconews/sehk/2017/0428/ltn20170428229.pdf",
    "2017.pdf": "https://www.hkexnews.hk/listedco/listconews/sehk/2018/0427/ltn20180427141.pdf",
    "2022.pdf": "https://www.hkex.com.hk/-/media/HKEX-Market/Services/Circulars-and-Notices/Participant-and-Members-Circulars/HKSCC/2022/ce_HKSCC_NOM_277_2022.pdf",
}


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    evidence = []
    for name, url in SOURCES.items():
        path = OUT / name
        if not path.exists():
            response = requests.get(url, timeout=(15, 90))
            response.raise_for_status()
            path.write_bytes(response.content)
        evidence.append(dict(path=str(path.relative_to(ROOT)), url=url,
                             sha256=hashlib.sha256(path.read_bytes()).hexdigest()))
    entries = []
    for record, amount, old, period in [
        ("2015-10-29", "0.01645493026", "0.01645", "half year"),
        ("2016-10-03", "0.01645", "0.01645", "half year"),
        ("2017-09-08", "0.0197", "0.0197", "half year"),
        ("2022-10-20", "0.02", "0.02", "half year"),
    ]:
        rate_path = ROOT / f"metadata/fx/cbr-{record}.xml"
        rate_path.parent.mkdir(parents=True, exist_ok=True)
        url = "https://www.cbr.ru/scripts/XML_daily.asp?date_req=" + datetime.fromisoformat(record).strftime("%d/%m/%Y")
        if not rate_path.exists():
            response = requests.get(url, timeout=(15, 45))
            response.raise_for_status()
            rate_path.write_bytes(response.content)
        tree = ET.fromstring(rate_path.read_bytes())
        usd = next(v for v in tree if v.findtext("CharCode") == "USD")
        rate = Decimal(usd.findtext("Value").replace(",", ".")) / Decimal(usd.findtext("Nominal"))
        row = dict(ticker="RUAL", closing_date=record, year=int(record[:4]), period_type=period,
                   original_currency="USD", original_amount=amount, accepted_raw_amounts=sorted({old, amount}),
                   dividend_value=str(Decimal(amount) * rate), output_currency="RUB",
                   fx_policy="CBR_record_date", rate=str(rate), rate_date=datetime.strptime(tree.attrib["Date"], "%d.%m.%Y").date().isoformat(),
                   rate_url=url, rate_path=str(rate_path.relative_to(ROOT)).replace("\\", "/"),
                   rate_sha256=hashlib.sha256(rate_path.read_bytes()).hexdigest(),
                   amount_basis="original_per_share", reviewed_at="2026-12-02", sources=evidence)
        entries.append(row)
    registry = dict(schema_version=1, observed_at=datetime.now(timezone.utc).isoformat(), entries=entries)
    target = ROOT / "metadata/foreign_dividends.json"
    if target.exists():
        prior = json.loads(target.read_text(encoding="utf-8"))
        if prior["entries"] != entries:
            raise ValueError("Pinned evidence differs: create a separately reviewed revision")
    else:
        target.write_text(json.dumps(registry, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps([{k:r[k] for k in ("closing_date", "original_amount", "rate", "rate_date", "dividend_value")} for r in entries], indent=2))


if __name__ == "__main__":
    main()
