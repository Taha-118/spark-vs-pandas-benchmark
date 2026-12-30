"""Run the full benchmark and save results/results.csv.

Runs go one after another on purpose: at the same time they would compete for
the CPU and the timings would be wrong.
"""
import argparse
import json
import os
import platform
import statistics
import subprocess
import sys
import tempfile
from pathlib import Path

import pandas as pd
import psutil

from generate_data import generate

ROOT = Path(__file__).resolve().parent.parent


def measure(engine, rows, threads, repeats):
    print(f"{engine:>6} | {rows:>10,} rows | {threads:>2} thread(s)", flush=True)
    folder = generate(rows)
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / "out.json"
        run = subprocess.run(
            [sys.executable, str(ROOT / "src" / "run_one.py"), engine, str(folder),
             "--threads", str(threads), "--repeats", str(repeats), "--out", str(out)],
            capture_output=True, text=True, errors="replace")
        if run.returncode != 0 or not out.exists():
            raise RuntimeError(f"{engine} run failed:\n{run.stderr[-3000:]}")
        results = json.loads(out.read_text())
    return [{
        "engine": engine, "rows": rows, "threads": threads, "workload": r["workload"],
        "median_s": round(statistics.median(r["times_s"]), 4),
        "min_s": round(min(r["times_s"]), 4), "max_s": round(max(r["times_s"]), 4),
        "first_run_s": round(r["first_run_s"], 4), "startup_s": round(r["startup_s"], 2),
        "peak_mb": round(r["peak_mb"]),
    } for r in results]


def main():
    cores = os.cpu_count()
    parser = argparse.ArgumentParser()
    parser.add_argument("--sizes", type=int, nargs="+",
                        default=[100_000, 1_000_000, 5_000_000, 10_000_000])
    parser.add_argument("--threads", type=int, nargs="+", default=[1, 2, 4, 6, 12],
                        help="thread counts for the scaling test on the largest size")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--out", type=Path, default=ROOT / "results")
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    free = psutil.virtual_memory().available / 1024**3
    print(f"Free RAM: {free:.1f} GB")
    if free < 4:
        print("WARNING: low free RAM. Close Chrome and other apps for reliable results.")

    results = []
    for rows in args.sizes:
        results += measure("pandas", rows, 1, args.repeats)
        results += measure("spark", rows, cores, args.repeats)
    for threads in args.threads:
        if threads != cores:  # the all-cores run was already measured above
            results += measure("spark", max(args.sizes), threads, args.repeats)

    pd.DataFrame(results).to_csv(args.out / "results.csv", index=False)
    (args.out / "machine.json").write_text(json.dumps({
        "os": platform.platform(), "python": platform.python_version(),
        "physical_cores": psutil.cpu_count(logical=False), "logical_cores": cores,
        "ram_gb": round(psutil.virtual_memory().total / 1024**3, 1),
        "free_ram_gb_at_start": round(free, 1), "repeats": args.repeats,
    }, indent=2))
    print(f"Saved {args.out / 'results.csv'}")


if __name__ == "__main__":
    main()
