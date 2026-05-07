from __future__ import annotations

import csv
import re
from pathlib import Path


def stream_labels(json_path: Path, out_csv: Path) -> int:
    pattern = re.compile(r'"(\d+)"\s*:\s*"([^"]+)"')
    buffer = ""
    rows = 0

    with json_path.open("r", encoding="utf-8") as src, out_csv.open("w", newline="", encoding="utf-8") as dst:
        writer = csv.writer(dst)
        writer.writerow(["transaction_id", "fraud_label"])

        while True:
            chunk = src.read(2_000_000)
            if not chunk:
                break
            buffer += chunk
            for m in pattern.finditer(buffer):
                writer.writerow([m.group(1), m.group(2)])
                rows += 1
            buffer = buffer[-100:]
    return rows


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[2]
    source = root / "archive" / "train_fraud_labels.json"
    target = root / "archive" / "fraud_labels_view.csv"
    total = stream_labels(source, target)
    print(f"Created {target} with {total} rows")
