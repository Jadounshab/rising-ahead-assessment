from __future__ import annotations

import csv
from pathlib import Path


def load_dev_transaction_ids(transactions_csv: Path) -> set[str]:
    ids: set[str] = set()
    with transactions_csv.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            ids.add(str(row["id"]))
    return ids


def filter_fraud_labels(source_csv: Path, target_csv: Path, keep_ids: set[str]) -> int:
    written = 0
    with source_csv.open("r", encoding="utf-8", newline="") as src, target_csv.open(
        "w", encoding="utf-8", newline=""
    ) as dst:
        reader = csv.DictReader(src)
        writer = csv.DictWriter(dst, fieldnames=["transaction_id", "fraud_label"])
        writer.writeheader()
        for row in reader:
            if str(row["transaction_id"]) in keep_ids:
                writer.writerow(
                    {"transaction_id": row["transaction_id"], "fraud_label": row["fraud_label"]}
                )
                written += 1
    return written


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[2]
    tx_dev = root / "archive" / "transactions_data_dev.csv"
    fraud_full = root / "archive" / "fraud_labels_view.csv"
    fraud_dev = root / "archive" / "fraud_labels_dev.csv"

    tx_ids = load_dev_transaction_ids(tx_dev)
    count = filter_fraud_labels(fraud_full, fraud_dev, tx_ids)
    print(f"Created {fraud_dev} with {count} rows")
