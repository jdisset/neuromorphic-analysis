"""Summarize previously computed errors by group. Python standard library only."""
import argparse
import csv
import math
from collections import defaultdict
from statistics import median


def summarize(path):
    groups = defaultdict(list)
    with open(path, newline="", encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)
        if not {"group", "grmse"}.issubset(reader.fieldnames or []):
            raise ValueError("CSV needs group and grmse columns")
        for i, row in enumerate(reader, 2):
            label = (row["group"] or "").strip()
            value = float(row["grmse"])
            if not label or not math.isfinite(value) or value < 0:
                raise ValueError(f"Check group and error on row {i}")
            groups[label].append(value)
    if not groups:
        raise ValueError("No observations")
    print("Group\tN\tMedian\tMin\tMax")
    for group, values in sorted(groups.items()):
        print(f"{group}\t{len(values)}\t{median(values):.3f}\t"
              f"{min(values):.3f}\t{max(values):.3f}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv_file")
    args = parser.parse_args()
    try:
        summarize(args.csv_file)
    except (OSError, ValueError, TypeError) as exc:
        parser.error(str(exc))
