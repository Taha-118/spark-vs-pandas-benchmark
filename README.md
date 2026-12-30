# Spark vs Pandas Benchmark

Benchmark comparing Pandas and Apache Spark (PySpark) on filtering, group-by, join and top-N tasks, measuring run time, memory use and multi-thread speedup. Parallel and Distributed Computing semester project.

**Question:** on one computer, when does Spark's parallel processing beat Pandas?

## Main results

Median time in seconds at 10 million rows (lower is better):

| Task | Pandas | Spark, 12 threads | Faster |
|---|---:|---:|---|
| Filter + sum | 0.21 | 0.75 | Pandas, 3.7x |
| Group by | 0.91 | 1.21 | Pandas, 1.3x |
| Join | 1.50 | 1.06 | Spark, 1.4x |
| Top 3 per customer | 7.60 | 4.51 | Spark, 1.7x |

- **Small data:** Pandas won every task at 100 thousand and 1 million rows. Spark has a fixed cost for planning and scheduling each query.
- **Large data:** Spark won the sort-heavy "top 3" task from 5 million rows. The join was about equal at 5 million rows, and Spark won at 10 million.
- **More threads help only up to a point:** the best speedup was 3.4x, for "top 3" with 6 threads. Going from 6 to 12 threads gave no meaningful gain on any task. The CPU has 6 physical cores.
- **Spark used more memory** in every test, partly because it runs a Java process as well as Python.
- **Spark also took 6 to 9 seconds to start.** This is not included in the times above.

![Run time by data size](results/time_by_size.png)
![Spark speedup by thread count](results/spark_scaling.png)
![Peak memory by data size](results/memory_by_size.png)

All numbers are in [results/results.csv](results/results.csv).

## The four tasks

| Task | What it does |
|---|---|
| Filter + sum | Keep large sales, then count them and add up the revenue |
| Group by | Revenue and average price per product and month |
| Join | Add product categories, then total revenue per category |
| Top 3 per customer | Sort sales and add up each customer's three highest prices |

## How it is measured

- The data is randomly generated sales data, stored as Parquet. A fixed seed makes it repeatable.
- Each engine and data size runs in a new process, one at a time.
- Each task runs once as a warm-up, then three times. The table shows the median.
- Each time includes reading the files and returning the answer to Python.
- Automated tests check that Pandas and Spark return the same answers.

**Test machine:** AMD Ryzen 5 PRO 4650U (6 cores, 12 threads), 15.2 GB RAM, Windows 11, Python 3.12.9, PySpark 4.1.4, Pandas 2.3.3, Java 17.

## Limitations

- Spark runs in local mode. This shows parallel computing on one machine, not a distributed cluster.
- Only about 2.4 GB of RAM was free at the start, and other apps were open, so times may vary between runs.
- Pandas calculations mostly use one thread, but its Parquet reader (PyArrow) can use several.
- Tasks for one data size share a process, so later tasks can include memory kept from earlier ones.
- The data fits in memory. Larger data that does not fit was not tested.

## Run it yourself

You need Python 3.12 and Java 17 ([Eclipse Temurin](https://adoptium.net/temurin/releases/?version=17)). Set `JAVA_HOME` to the Java folder, or unpack Java into a `.jdks` folder in your home directory. In Windows PowerShell:

```powershell
git clone https://github.com/Taha-118/spark-vs-pandas-benchmark.git
cd spark-vs-pandas-benchmark
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt

.\.venv\Scripts\python.exe -m pytest tests          # check the answers match
.\.venv\Scripts\python.exe src\benchmark.py         # full benchmark (several minutes)
.\.venv\Scripts\python.exe src\plot_results.py      # draw the charts
```

For a quick try that does not replace the saved results:

```powershell
.\.venv\Scripts\python.exe src\benchmark.py --sizes 100000 --threads 1 --repeats 1 --out quick_test
```

Spark prints `winutils` warnings on Windows. They can be ignored here.

## Project files

| File | Purpose |
|---|---|
| `src/generate_data.py` | Creates the sales data |
| `src/workloads.py` | The four tasks, in Pandas and in Spark |
| `src/spark_env.py` | Finds Java and starts Spark |
| `src/run_one.py` | Measures one engine at one data size |
| `src/benchmark.py` | Runs everything and saves the results |
| `src/plot_results.py` | Draws the charts |
| `tests/test_workloads.py` | Checks that both engines agree |
