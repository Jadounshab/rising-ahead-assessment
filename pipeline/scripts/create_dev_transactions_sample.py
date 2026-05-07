from __future__ import annotations

import csv
from pathlib import Path


def create_sample(source: Path, target: Path, max_rows: int = 300_000) -> int:
    written = 0
    with source.open("r", encoding="utf-8", newline="") as src, target.open(
        "w", encoding="utf-8", newline=""
    ) as dst:
        reader = csv.reader(src)
        writer = csv.writer(dst)

        header = next(reader)
        writer.writerow(header)

        for row in reader:
            writer.writerow(row)
            written += 1
            if written >= max_rows:
                break

    return written


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[2]
    source = root / "archive" / "transactions_data.csv"
    target = root / "archive" / "transactions_data_dev.csv"
    rows = create_sample(source, target, max_rows=300_000)
    print(f"Created {target} with {rows} rows")
