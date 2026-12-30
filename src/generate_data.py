"""Create fake sales data. The fixed seed makes every run produce the same data."""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd

DATA_DIR = Path(__file__).resolve().parent.parent / "data"
ROWS_PER_FILE = 500_000  # several files let Spark read in parallel
PRODUCTS = 1_000
CUSTOMERS = 50_000


def generate(rows, data_dir=DATA_DIR):
    """Write `rows` sales plus a small product table; return their folder."""
    folder = Path(data_dir) / f"rows_{rows}"
    done = folder / "DONE"
    if done.exists():
        return folder
    sales = folder / "sales"
    sales.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(42)

    for part, start in enumerate(range(0, rows, ROWS_PER_FILE)):
        n = min(ROWS_PER_FILE, rows - start)
        pd.DataFrame({
            "sale_id": np.arange(start, start + n, dtype="int64"),
            "customer_id": rng.integers(0, CUSTOMERS, n, dtype="int32"),
            "product_id": rng.integers(0, PRODUCTS, n, dtype="int32"),
            "month": rng.integers(1, 13, n, dtype="int32"),
            "quantity": rng.integers(1, 11, n, dtype="int32"),
            "price": rng.uniform(1, 500, n).round(2),
        }).to_parquet(sales / f"part-{part:04d}.parquet", index=False)

    pd.DataFrame({
        "product_id": np.arange(PRODUCTS, dtype="int32"),
        "category": [f"category_{i % 20:02d}" for i in range(PRODUCTS)],
    }).to_parquet(folder / "products.parquet", index=False)
    done.touch()
    return folder


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("rows", type=int, nargs="+")
    for size in parser.parse_args().rows:
        print(generate(size))
