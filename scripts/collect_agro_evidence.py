"""Pin official AGRO dividend and instrument evidence; TLS verification stays on."""
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import requests
from bs4 import BeautifulSoup

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "artifacts/agro-20261202/evidence"
BASE = "https://www.rusagrogroup.ru/"
SOURCES = {
    **{f"article-{i}.html": BASE + f"en/investors/news-events/press-releases/single-view/article/{i}/"
       for i in [172, 189, 283, 353, 501, 555, 657, 777, 891, 915, 977, 1027, 1071, 1187]},
    "dividends.html": BASE + "ru/investoram/dividendy/",
    "distribution.html": BASE + "ru/investoram/raspredelenie-akcii/",
    "governance.html": BASE + "ru/investoram/korporativnoe-upravlenie/",
    "2016.pdf": BASE + "fileadmin/files/reports/en/pdf/ROSAGRO_AR16_web_ENG.pdf",
    "2019.pdf": BASE + "fileadmin/files/reports/en/pdf/1_19AR_ENG_Rusagro.pdf",
    "2023.pdf": BASE + "fileadmin/files/reports/en/pdf/Rusagro-AR23-ENG.pdf",
    "2021-egm.pdf": BASE + "fileadmin/files/corporate_documents/shareholders_meeting/10.09.2021_RAP_EGM_Minutes.pdf",
    "2018-bod.pdf": BASE + "fileadmin/files/corporate_documents/directors_meeting/BoD_Minutes_09.08.2018.pdf",
    "2017-bod.pdf": BASE + "fileadmin/files/corporate_documents/directors_meeting/12082017_Minutes_of_Directors__Meeting.pdf",
    "moex-AGRO.json": "https://iss.moex.com/iss/securities/AGRO.json",
    "moex-RAGR.json": "https://iss.moex.com/iss/securities/RAGR.json",
    "distribution-octan.html": "https://octan.ru/deponews/2024/12/04/I04C9104/",
    "ragr-history.pdf": BASE + "fileadmin/files/reports/ru/pdf/Istorija_dividendnykh_vyplat_PAO_Gruppa_Rusagro_2026.pdf",
}


def main():
    # Windows system roots include the local trusted issuing chain.
    import truststore
    truststore.inject_into_ssl()
    OUT.mkdir(parents=True, exist_ok=True)
    receipts = []
    for name, url in SOURCES.items():
        path = OUT / name
        if not path.exists():
            response = requests.get(url, timeout=(15, 60))
            response.raise_for_status()
            path.write_bytes(response.content)
        content = path.read_bytes()
        if name.endswith(".pdf"):
            assert content.startswith(b"%PDF"), name
            from pypdf import PdfReader
            reader = PdfReader(path)
            pages = {"2016.pdf": [46], "2019.pdf": [99, 100], "2023.pdf": [128, 129]}.get(name, range(len(reader.pages)))
            text = "\n".join(reader.pages[i].extract_text() for i in pages)
        elif name.endswith(".html"):
            text = BeautifulSoup(content, "html.parser").get_text(" ", strip=True)
        else:
            text = content.decode("utf-8")
        path.with_suffix(".txt").write_text(text, encoding="utf-8")
        receipts.append(dict(path=path.relative_to(ROOT).as_posix(), url=url,
                             sha256=hashlib.sha256(content).hexdigest()))
        print(name, len(content), flush=True)
    target = OUT / "sources-v2.json"
    if target.exists():
        assert json.loads(target.read_text(encoding="utf-8"))["sources"] == receipts
    else:
        target.write_text(json.dumps(dict(observed_at=datetime.now(timezone.utc).isoformat(), sources=receipts),
                                    ensure_ascii=False, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
