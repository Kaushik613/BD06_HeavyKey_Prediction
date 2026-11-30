from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = (
    SparkSession.builder
    .appName("BD06-Spark-Verification")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

data = [
    ("key_A",), ("key_A",), ("key_A",), ("key_B",),
    ("key_B",), ("key_C",), ("key_D",), ("key_A",),
]

df = spark.createDataFrame(data, ["key"])

print("\n===== INPUT DATA =====")
df.show()

print("\n===== DISTRIBUTED COUNTS =====")
df.groupBy("key").agg(count("*").alias("frequency")).orderBy(
    col("frequency").desc()
).show()

print("\n===== SPARK VERIFICATION =====")
print("Spark version:", spark.version)
print("Total records:", df.count())
print("Partitions:", df.rdd.getNumPartitions())
print("Spark test successful!")

spark.stop()
