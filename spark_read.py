from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json

spark = SparkSession.builder.appName("OdaDolulukTahmin").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

sema = """
    event_time STRING,
    temperature DOUBLE,
    humidity DOUBLE,
    light DOUBLE,
    co2 DOUBLE
"""

mesajlar = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "occupancy.readings")
    .option("startingOffsets", "earliest")
    .load()
)

olcumler = (
    mesajlar
    .select("offset", from_json(col("value").cast("string"), sema).alias("olcum"))
    .select("offset", "olcum.*")
)

model = PipelineModel.load("models/occupancy")

tahminler = model.transform(olcumler).select(
    "offset",
    "event_time",
    "temperature",
    "humidity",
    "light",
    "co2",
    col("prediction").cast("int").alias("occupancy_prediction"),
    vector_to_array(col("probability"))[1].alias("occupied_probability"),
)

akis = (
    tahminler.writeStream
    .format("csv")
    .outputMode("append")
    .option("header", "true")
    .option("path", "output/predictions")
    .option("checkpointLocation", "output/checkpoints/predictions")
    .trigger(processingTime="2 seconds")
    .start()
)

akis.awaitTermination()
spark.stop()