"""Find Java and start Spark in local mode (one machine, N threads)."""
import os
import re
import subprocess
import sys
from pathlib import Path


def _java_version(home):
    """Return the major Java version in a folder, or 0 if there is none."""
    java = Path(home) / "bin" / ("java.exe" if os.name == "nt" else "java")
    if not java.exists():
        return 0
    text = subprocess.run([str(java), "-version"], capture_output=True, text=True).stderr
    match = re.search(r'version "(\d+)', text)
    return int(match.group(1)) if match else 0


def find_java():
    """Use JAVA_HOME if it is Java 17 or 21, otherwise look in common folders."""
    candidates = [os.environ["JAVA_HOME"]] if os.environ.get("JAVA_HOME") else []
    for folder in (Path.home() / ".jdks", Path("C:/Program Files/Eclipse Adoptium")):
        if folder.exists():
            candidates += sorted(folder.iterdir())
    for home in candidates:
        if _java_version(home) in (17, 21):
            return str(home)
    raise RuntimeError("Java 17 or 21 not found. Install it and set JAVA_HOME (see README).")


def create_spark(threads, memory="3g"):
    os.environ["JAVA_HOME"] = find_java()
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("SparkVsPandas")
        .master(f"local[{threads}]")  # local[4] means "use 4 threads"
        .config("spark.driver.memory", memory)
        .config("spark.sql.shuffle.partitions", "12")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
