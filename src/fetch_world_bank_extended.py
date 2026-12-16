import json
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen
ROOT = Path(__file__).resolve().parents[1]
BASE_URL = "https://api.worldbank.org/v2"
INDICATORS = (
    "NY.GDP.MKTP.CD",
    "NY.GDP.MKTP.KD.ZG",
    "SP.POP.TOTL",
    "FP.CPI.TOTL.ZG",
)
START_YEAR = 2000
END_YEAR = 2024
def fetch(endpoint, **params):
    records = []
    page = 1
    while True:
        query = urlencode({
            **params,
            "format": "json",
            "per_page": 10000,
            "page": page,
        })
        url = f"{BASE_URL}/{endpoint}?{query}"
        with urlopen(url, timeout=90) as response:
            result = json.load(response)
        if (
            not isinstance(result, list)
            or len(result) != 2
            or not isinstance(result[1], list)
        ):
            raise ValueError(f"Invalid API response: {endpoint}")
        metadata, rows = result
        records.extend(rows)
        if page >= int(metadata["pages"]):
            break
        page += 1

    if len(records) != int(metadata["total"]):
        raise ValueError(f"Incomplete response: {endpoint}")
    return metadata, records


def main():
    path = ROOT / "sample_data" / "batch_006.json"
    if path.exists():
        print(f"Batch already exists: {path.name}")
        return

    _, countries = fetch("country")
    country_codes = {country["id"] for country in countries if country["region"]["value"] != "Aggregates"}
    print(f"Available economies: {len(country_codes)}")
    records = []
    source_dates = set()
    for indicator in INDICATORS:
        metadata, rows = fetch(
            f"country/all/indicator/{indicator}",
            date=f"{START_YEAR}:{END_YEAR}",
            source=2,
        )

        filtered = [row for row in rows if row["countryiso3code"] in country_codes]
        if not filtered:
            raise ValueError(f"No records: {indicator}")

        records.extend(filtered)
        source_dates.add(metadata["lastupdated"])
        missing = sum(row["value"] is None for row in filtered)
        print(
            f"{indicator}: "
            f"records={len(filtered)}, "
            f"missing={missing}"
        )
    if len(source_dates) != 1:
        raise ValueError("Inconsistent source update dates")

    keys = {
        (
            row["countryiso3code"],
            row["indicator"]["id"],
            row["date"],
        )
        for row in records
    }
    if len(keys) != len(records):
        raise ValueError("Duplicate business keys")

    records.sort(
        key=lambda row: (
            row["countryiso3code"],
            row["indicator"]["id"],
            row["date"],
        )
    )
    batch = {
        "batch_id": "batch_006",
        "batch_order": 6,
        "source_updated_at": source_dates.pop(),
        "records": records,
    }
    path.write_text(json.dumps(batch, ensure_ascii=False),encoding="utf-8",)
    print(f"Saved batch: {path.name}")
    print(f"Total records: {len(records)}")
    print(f"Unique keys: {len(keys)}")
    print(f"File size: {path.stat().st_size / 1024**2:.2f} MB")
if __name__ == "__main__":
    main()
