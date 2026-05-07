from __future__ import annotations

import csv
from pathlib import Path


def create_quick_transactions(source: Path, target: Path, max_rows: int) -> set[str]:
    tx_ids: set[str] = set()
    written = 0
    with source.open("r", encoding="utf-8", newline="") as src, target.open(
        "w", encoding="utf-8", newline=""
    ) as dst:
        reader = csv.DictReader(src)
        writer = csv.DictWriter(dst, fieldnames=reader.fieldnames)
        writer.writeheader()
        for row in reader:
            writer.writerow(row)
            tx_ids.add(str(row["id"]))
            written += 1
            if written >= max_rows:
                break
    return tx_ids


def create_quick_fraud_labels(source: Path, target: Path, tx_ids: set[str]) -> int:
    written = 0
    with source.open("r", encoding="utf-8", newline="") as src, target.open(
        "w", encoding="utf-8", newline=""
    ) as dst:
        reader = csv.DictReader(src)
        writer = csv.DictWriter(dst, fieldnames=["transaction_id", "fraud_label"])
        writer.writeheader()
        for row in reader:
            if str(row["transaction_id"]) in tx_ids:
                writer.writerow(
                    {"transaction_id": row["transaction_id"], "fraud_label": row["fraud_label"]}
                )
                written += 1
    return written


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[2]
    # Build quick files from already reduced dev files for speed.
    tx_source = root / "archive" / "transactions_data_dev.csv"
    fraud_source = root / "archive" / "fraud_labels_dev.csv"
    tx_target = root / "archive" / "transactions_data_quick.csv"
    fraud_target = root / "archive" / "fraud_labels_quick.csv"

    tx_ids = create_quick_transactions(tx_source, tx_target, max_rows=10_000)
    fraud_rows = create_quick_fraud_labels(fraud_source, fraud_target, tx_ids)
    print(f"Created {tx_target} with {len(tx_ids)} rows")
    print(f"Created {fraud_target} with {fraud_rows} rows")
