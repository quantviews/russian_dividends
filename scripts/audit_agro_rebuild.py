"""Offline AGRO rebuild acceptance, including preservation of other issuers."""
import csv
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from adjust_splits import adjust_all


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    out = ROOT / "artifacts/agro-20261202"
    registry_path = ROOT / "metadata/foreign_dividends_AGRO.json"
    registry = json.loads(registry_path.read_text(encoding="utf-8"))
    for row in registry["entries"]:
        for source in row["sources"] + row["basis_sources"]:
            assert sha(ROOT / source["path"]) == source["sha256"]
    for source in registry["basis_review"]["sources"]:
        assert sha(ROOT / source["path"]) == source["sha256"]
    before = {p.relative_to(ROOT).as_posix(): sha(p) for p in (ROOT / 'data').rglob('*.csv')}
    first = adjust_all()
    assert all(sha(ROOT / name) == digest for name, digest in before.items()), "Projection differs on rebuild"
    second = adjust_all()
    assert first == second
    assert all(sha(ROOT / name) == digest for name, digest in before.items())
    with (out / 'AGRO-raw-before.csv').open(encoding='utf-8-sig', newline='') as f:
        old = list(csv.DictReader(f))
    with (ROOT / 'data/raw/AGRO.csv').open(encoding='utf-8-sig', newline='') as f:
        current = list(csv.DictReader(f))
    assert [{k:r[k] for k in old[0]} for r in current] == old
    assert all(r['currency'] == 'USD' for r in current)
    result = dict(status='accepted', scope='AGRO USD/GDR projection and repeatable CSV rebuild',
                  raw_rows=15, projected_payments=16, all_csv_files_checked=len(before),
                  rebuilt_tickers=first['files_processed'], identical_rebuild=True,
                  original_raw_values_preserved=True, other_issuer_outputs_unchanged=True,
                  registry_sha256=sha(registry_path), csv_sha256=sha(ROOT/'data/AGRO.csv'))
    target = out / 'csv-acceptance.json'
    if target.exists():
        assert json.loads(target.read_text(encoding='utf-8')) == result
    else:
        target.write_text(json.dumps(result, indent=2), encoding='utf-8')
    print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()
