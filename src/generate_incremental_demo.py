import json
from copy import deepcopy
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "sample_data"
source = json.loads((DATA / "batch_006.json").read_text())
records = [
    row for row in source["records"]
    if row["countryiso3code"] == "USA"
    and row["indicator"]["id"] == "NY.GDP.MKTP.CD"
    and row["date"] == "2023"
]
if len(records) != 1 or records[0]["value"] is None:
    raise ValueError("Invalid source record")

original = records[0]
modified = deepcopy(original)
modified["value"] += 1_000_000_000
batches = (
    ("batch_007_incremental_test", 7, modified),
    ("batch_008_incremental_restore", 8, original),
)
for batch_id, batch_order, record in batches:
    batch = {
        "batch_id": batch_id,
        "batch_order": batch_order,
        "source_updated_at": source["source_updated_at"],
        "records": [record],
    }
    path = DATA / f"{batch_id}.json"
    content = json.dumps(batch, indent=4, ensure_ascii=False)
    if path.exists() and path.read_text() != content:
        raise ValueError(f"Existing batch has changed: {path.name}")

    path.write_text(content, encoding="utf-8")
    print(f"Saved batch: {path.name}")
    print(f"GDP: {record['value']}")

print("Incremental demo batches created")
