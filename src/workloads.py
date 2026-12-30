"""The same four tasks written twice: once for Pandas, once for Spark.

Every task reads Parquet from disk and returns a small Pandas DataFrame, so
both engines do the same work from start to finish.
"""
import pandas as pd


# ---------- Pandas ----------

def _read(folder, columns):
    return pd.read_parquet(folder / "sales", columns=columns)


def pandas_filter(folder):
    df = _read(folder, ["quantity", "price"])
    df = df[(df["quantity"] >= 5) & (df["price"] > 250)]
    return pd.DataFrame({"sales": [len(df)], "revenue": [(df["quantity"] * df["price"]).sum()]})


def pandas_groupby(folder):
    df = _read(folder, ["product_id", "month", "quantity", "price"])
    df["revenue"] = df["quantity"] * df["price"]
    return df.groupby(["product_id", "month"], as_index=False).agg(
        revenue=("revenue", "sum"), avg_price=("price", "mean"))


def pandas_join(folder):
    df = _read(folder, ["product_id", "quantity", "price"])
    df = df.merge(pd.read_parquet(folder / "products.parquet"), on="product_id")
    df["revenue"] = df["quantity"] * df["price"]
    return df.groupby("category", as_index=False).agg(revenue=("revenue", "sum"))


def pandas_top3(folder):
    df = _read(folder, ["sale_id", "customer_id", "price"])
    df = df.sort_values(["customer_id", "price", "sale_id"], ascending=[True, False, True])
    top = df.groupby("customer_id").head(3)
    return top.groupby("customer_id", as_index=False).agg(top3_total=("price", "sum"))


# ---------- Spark ----------

def _sales(spark, folder):
    # Pass file names, not the folder: on Windows, Spark needs an extra program
    # (winutils/hadoop.dll) to list a folder, but not to read the files.
    files = sorted((folder / "sales").glob("*.parquet"))
    return spark.read.parquet(*[f.as_posix() for f in files])


def spark_filter(spark, folder):
    from pyspark.sql import functions as F
    return (_sales(spark, folder)
            .where((F.col("quantity") >= 5) & (F.col("price") > 250))
            .agg(F.count("*").alias("sales"),
                 F.sum(F.col("quantity") * F.col("price")).alias("revenue"))
            .toPandas())


def spark_groupby(spark, folder):
    from pyspark.sql import functions as F
    return (_sales(spark, folder)
            .groupBy("product_id", "month")
            .agg(F.sum(F.col("quantity") * F.col("price")).alias("revenue"),
                 F.avg("price").alias("avg_price"))
            .toPandas())


def spark_join(spark, folder):
    from pyspark.sql import functions as F
    products = spark.read.parquet((folder / "products.parquet").as_posix())
    return (_sales(spark, folder)
            .join(products, "product_id")
            .groupBy("category")
            .agg(F.sum(F.col("quantity") * F.col("price")).alias("revenue"))
            .toPandas())


def spark_top3(spark, folder):
    from pyspark.sql import Window, functions as F
    order = Window.partitionBy("customer_id").orderBy(F.desc("price"), "sale_id")
    return (_sales(spark, folder)
            .withColumn("rank", F.row_number().over(order))
            .where(F.col("rank") <= 3)
            .groupBy("customer_id")
            .agg(F.sum("price").alias("top3_total"))
            .toPandas())


# name: (pandas function, spark function, columns that identify a row)
WORKLOADS = {
    "filter": (pandas_filter, spark_filter, ["sales"]),
    "groupby": (pandas_groupby, spark_groupby, ["product_id", "month"]),
    "join": (pandas_join, spark_join, ["category"]),
    "top3": (pandas_top3, spark_top3, ["customer_id"]),
}
