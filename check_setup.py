"""Small end-to-end check that Spark and GraphFrames work on this machine."""
import os
import sys

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.master("local[*]")
    .appName("check_setup")
    .config("spark.jars.packages", "io.graphframes:graphframes-spark3_2.12:0.9.3")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

from graphframes import GraphFrame

edges = spark.createDataFrame([(1, 2), (2, 3), (4, 5)], ["src", "dst"])
vertices = edges.selectExpr("src AS id").union(edges.selectExpr("dst AS id")).distinct()
graph = GraphFrame(vertices, edges)

ranks = graph.pageRank(resetProbability=0.15, maxIter=5)
print("PageRank rows:", ranks.vertices.count())

rows = spark.read.csv("Data/higgs-activity_time.txt.gz", sep=" ")
print("Higgs rows:", rows.count())

# Connected components needs a checkpoint folder, the step most likely to fail on Windows.
spark.sparkContext.setCheckpointDir("checkpoints")
components = graph.connectedComponents()
print("Components:", components.select("component").distinct().count(), "(expected 2)")

spark.stop()
