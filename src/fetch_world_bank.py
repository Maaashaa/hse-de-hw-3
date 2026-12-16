import json
from pathlib import Path
from urllib.request import urlopen


URL = (
    "https://api.worldbank.org/v2/country/CAN;JPN/"
    "indicator/NY.GDP.MKTP.CD"
    "?date=2022:2023&format=json&per_page=100"
)

ROOT = Path(__file__).resolve().parents[1]


def main():
    path = ROOT / "sample_data" / "batch_005.json"

    if path.exists():
        print(f"Batch already exists: {path.name}")
        return

    with urlopen(URL, timeout=60) as response:
        metadata, records = json.load(response)

    if not records or int(metadata["pages"]) != 1:
        raise ValueError("Invalid API response")

    batch = {
        "batch_id": "batch_005",
        "batch_order": 5,
        "source_updated_at": metadata["lastupdated"],
        "records": records,
    }

    path.write_text(
        json.dumps(batch, indent=4, ensure_ascii=False),
        encoding="utf-8",
    )

    print(f"Saved batch: {path.name}")
    print(f"Records: {len(records)}")


if __name__ == "__main__":
    main()
