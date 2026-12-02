"""Verify historical rows survived the full refresh and projections rebuild exactly."""
import csv
import hashlib
import json
from collections import Counter
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from adjust_splits import adjust_all


def rows(path):
    with path.open(encoding="utf-8-sig", newline="") as handle:
        return Counter(tuple(r[k] for k in ("closing_date", "year", "period_type", "dividend_value")) for r in csv.DictReader(handle))


def main():
    out = ROOT / "artifacts/refresh-20261202"
    changes, removed = {}, {}
    for path in (ROOT / "data/raw").glob("*.csv"):
        old = out / "before-data/raw" / path.name
        before = rows(old) if old.exists() else Counter()
        after = rows(path)
        lost = before - after
        if lost:
            removed[path.stem] = list(lost.elements())
        if before != after:
            changes[path.stem] = dict(added=sum((after-before).values()), removed=sum(lost.values()))
    assert not removed, removed
    hashes = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in (ROOT / "data").glob("*.csv")}
    adjust_all()
    assert all(hashlib.sha256((ROOT / "data" / name).read_bytes()).hexdigest() == sha for name, sha in hashes.items())
    summary = json.loads((ROOT / "metadata/parsing_summary.json").read_text(encoding="utf-8"))
    assert summary["failed_count"] == 0
    report = dict(status="accepted", parsed_pages=summary["total_processed"], failures=summary["failed_count"],
                  projected_csv=len(hashes), raw_changes=changes, removed_historical_rows=removed,
                  identical_rebuild=True, output_sha256=hashes,
                  scope="Aggregator refresh and RUAL correction; not full public_as_of archive acceptance")
    (out / "acceptance.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k:v for k,v in report.items() if k != "output_sha256"}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
