"""Shared code: start Spark and load the datasets.

Run this file directly to check both datasets:
    python src/common.py
"""
import os
import sys
from pathlib import Path

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DATA_DIR = Path(__file__).resolve().parent.parent / "Data"

# Name -> (file, columns in the file)
DATASETS = {
    "wiki": ("wiki-talk-temporal.txt.gz", "src LONG, dst LONG, time LONG"),
    "higgs": ("higgs-activity_time.txt.gz", "src LONG, dst LONG, time LONG, type STRING"),
}


def get_spark(app_name="bd36", partitions=16):
    """Start Spark on this machine, using all CPU cores.

    partitions: how many pieces to split work into. Small tests run faster with 2.
    """
    spark = (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", str(partitions))
        .config("spark.default.parallelism", str(partitions))
        .config("spark.sql.session.timeZone", "UTC")
        # Move tables between Spark and Python in bulk instead of row by row.
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.jars.packages", "io.graphframes:graphframes-spark3_2.12:0.9.3")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def to_table(spark, **columns):
    """Make a small Spark table of whole numbers or decimals from Python lists.

    to_table(spark, id=[1, 2], parent=[None, 1])
    """
    kinds = {name: "Float64" if any(isinstance(v, float) for v in values) else "Int64"
             for name, values in columns.items()}
    frame = pd.DataFrame({name: pd.array(list(values), dtype=kinds[name]) for name, values in columns.items()})
    schema = ", ".join(f"{name} {'DOUBLE' if kind == 'Float64' else 'LONG'}" for name, kind in kinds.items())
    return spark.createDataFrame(frame, schema)


def pick(table, column, values):
    """The rows of table whose column is one of values."""
    values = list(values)
    if len(values) <= 500:
        # A plain filter: no need to build and send a second table.
        return table.where(F.col(column).isin(values))
    return table.join(F.broadcast(to_table(table.sparkSession, **{column: values})), column, "left_semi")


def fetch_rows(table):
    """Bring a table without empty values to Python as a list of tuples."""
    frame = table.toPandas()
    return list(zip(*(frame[c].tolist() for c in table.columns)))


def load_events(spark, name):
    """Return a dataset as a table of (src, dst, time), oldest event first.

    Events with the same time are ordered by src then dst, so the order is the
    same on every run.
    """
    file_name, schema = DATASETS[name]
    path = DATA_DIR / file_name
    if not path.exists():
        raise FileNotFoundError(f"{path} is missing. See the Data section of README.md.")

    # FAILFAST: stop with an error on a badly formatted row instead of hiding it.
    events = spark.read.csv(str(path), sep=" ", schema=schema, mode="FAILFAST")
    return events.select("src", "dst", "time").orderBy("time", "src", "dst")


def main():
    spark = get_spark("check_data")
    for name in DATASETS:
        events = load_events(spark, name).cache()
        stats = events.agg(
            F.count("*").alias("rows"),
            F.from_unixtime(F.min("time")).alias("first"),
            F.from_unixtime(F.max("time")).alias("last"),
            F.sum(F.col("src").isNull().cast("int")
                  + F.col("dst").isNull().cast("int")
                  + F.col("time").isNull().cast("int")).alias("missing"),
            F.sum((F.col("src") == F.col("dst")).cast("int")).alias("self_loops"),
        ).first()
        people = events.select("src").union(events.select("dst")).distinct().count()
        pairs = events.select("src", "dst").distinct().count()

        print(f"\n=== {name} ===")
        print(f"events:         {stats['rows']:,}")
        print(f"people:         {people:,}")
        print(f"distinct pairs: {pairs:,}")
        print(f"self-loops:     {stats['self_loops']:,}")
        print(f"missing values: {stats['missing']:,}")
        print(f"time range:     {stats['first']} to {stats['last']} (UTC)")
        events.show(5)
        events.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
