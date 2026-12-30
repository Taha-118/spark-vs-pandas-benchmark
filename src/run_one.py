"""Measure ONE engine on ONE data size. benchmark.py starts this as a new
process each time, so runs cannot affect each other's memory or caches."""
import argparse
import json
import threading
import time
from pathlib import Path

import psutil

from spark_env import create_spark
from workloads import WORKLOADS


class PeakMemory:
    """Sample the memory of this process and its children (Spark's Java)."""

    def __enter__(self):
        self.peak = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._watch, daemon=True)
        self._thread.start()
        return self

    def _watch(self):
        me = psutil.Process()
        while True:
            total = 0
            for proc in [me] + me.children(recursive=True):
                try:
                    total += proc.memory_info().rss
                except psutil.Error:
                    pass
            self.peak = max(self.peak, total)
            if self._stop.wait(0.1):
                return

    def __exit__(self, *_):
        self._stop.set()
        self._thread.join()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("engine", choices=["pandas", "spark"])
    parser.add_argument("folder", type=Path)
    parser.add_argument("--threads", type=int, default=1)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()

    spark, startup = None, 0.0
    if args.engine == "spark":
        start = time.perf_counter()
        spark = create_spark(args.threads)
        startup = time.perf_counter() - start

    rows = []
    for name, (pandas_fn, spark_fn, _) in WORKLOADS.items():
        times = []
        with PeakMemory() as memory:
            for _ in range(args.repeats + 1):  # the first run is a warm-up
                start = time.perf_counter()
                spark_fn(spark, args.folder) if spark else pandas_fn(args.folder)
                times.append(time.perf_counter() - start)
        rows.append({"workload": name, "first_run_s": times[0], "times_s": times[1:],
                     "peak_mb": memory.peak / 1024**2, "startup_s": startup})
    args.out.write_text(json.dumps(rows))
    if spark:
        spark.stop()


if __name__ == "__main__":
    main()
