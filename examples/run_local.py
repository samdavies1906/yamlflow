"""Generate a test CSV and run examples/local_pipeline.yaml with start_workflow.

No install or build: yamlflow is imported straight from src/ in this project. Spark
(and Java) come from the Docker image, so run it there:

    docker compose run --rm --no-deps app python examples/run_local.py
    docker compose run --rm --no-deps app python examples/run_local.py --rows 50000 --keep

The project folder is mounted into the container, so the input and outputs land in
.run_local/ in the project, visible on your machine too, with the logs (see _local.py).
"""

from __future__ import annotations

import argparse
import csv
import random
import shutil
import sys
from datetime import date, timedelta
from pathlib import Path

from _local import ROOT, RUN_DIR, add_log_args, print_files, run_example

WORKFLOW = ROOT / "examples" / "local_pipeline.yaml"
COUNTRIES = ["GB", "US", "DE", "FR", "JP"]
STATUSES = ["completed"] * 8 + ["cancelled", "refunded"]


def make_orders(path: Path, rows: int, seed: int = 7) -> None:
    """Orders over the last 14 days, with some duplicate rows and non-completed orders,
    so the pipeline's deduplicate and filter have something to do."""
    rng = random.Random(seed)
    start = date.today() - timedelta(days=13)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        out = csv.writer(f)
        out.writerow(["order_id", "customer", "country", "amount", "status", "order_date"])
        for i in range(1, rows + 1):
            row = [
                i,
                f"customer_{rng.randint(1, max(1, rows // 10)):05d}",
                rng.choice(COUNTRIES),
                round(rng.uniform(5, 250), 2),
                rng.choice(STATUSES),
                (start + timedelta(days=rng.randrange(14))).isoformat(),
            ]
            out.writerow(row)
            if rng.random() < 0.03:  # duplicates, removed by the deduplicate stage
                out.writerow(row)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rows", type=int, default=2000, help="orders to generate (default 2000)")
    parser.add_argument("--keep", action="store_true", help="keep earlier outputs in the run dir")
    add_log_args(parser)
    args = parser.parse_args()

    if not args.keep:  # fresh input and outputs; logs and event logs are kept
        for old in ("input", "output"):
            shutil.rmtree(RUN_DIR / old, ignore_errors=True)
    source = RUN_DIR / "input" / "orders.csv"
    make_orders(source, args.rows)
    print(f"generated {args.rows} orders in {source.relative_to(ROOT)}")

    def show(result) -> None:
        print("daily_revenue (job output):")
        result.output("daily_revenue").show(20, truncate=False)
        print("revenue_by_country (job output):")
        result.output("revenue_by_country").show(20, truncate=False)
        # Rows the parquet load wrote, counted as it wrote them.
        kept = next(r.rows for r in result.runs if r.job == "clean_orders" and r.rows is not None)
        print(f"orders after deduplicate + filter: {kept} of {args.rows}\n")
        print_files(RUN_DIR / "output")

    return run_example(WORKFLOW, args, show)


if __name__ == "__main__":
    sys.exit(main())
