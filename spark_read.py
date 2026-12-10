import os

import psycopg2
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


def postgres_batch(batch_df, batch_id):
    """Write one micro-batch idempotently; Kafka offset is unique for one partition."""
    rows = batch_df.select(
        "offset",
        "event_time",
        "temperature",
        "humidity",
        "light",
        "co2",
        "occupancy_prediction",
        "occupied_probability",
    ).collect()
    if not rows:
        return

    connection = psycopg2.connect(
        host=os.environ["OCCUPANCY_DB_HOST"],
        port=os.environ["OCCUPANCY_DB_PORT"],
        dbname=os.environ["OCCUPANCY_DB_NAME"],
        user=os.environ["OCCUPANCY_DB_USER"],
        password=os.environ["OCCUPANCY_DB_PASSWORD"],
    )
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    CREATE TABLE IF NOT EXISTS occupancy_predictions (
                        kafka_offset BIGINT PRIMARY KEY,
                        event_time TEXT NOT NULL,
                        temperature DOUBLE PRECISION,
                        humidity DOUBLE PRECISION,
                        light DOUBLE PRECISION,
                        co2 DOUBLE PRECISION,
                        occupancy_prediction INTEGER NOT NULL,
                        occupied_probability DOUBLE PRECISION NOT NULL,
                        processed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
                    )
                    """
                )
                cursor.executemany(
                    """
                    INSERT INTO occupancy_predictions (
                        kafka_offset, event_time, temperature, humidity, light, co2,
                        occupancy_prediction, occupied_probability
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (kafka_offset) DO NOTHING
                    """,
                    [
                        (
                            row["offset"],
                            row["event_time"],
                            row["temperature"],
                            row["humidity"],
                            row["light"],
                            row["co2"],
                            row["occupancy_prediction"],
                            row["occupied_probability"],
                        )
                        for row in rows
                    ],
                )
    finally:
        connection.close()


postgres_akis = (
    tahminler.writeStream
    .foreachBatch(postgres_batch)
    .outputMode("append")
    .option("checkpointLocation", "output/checkpoints/postgres_predictions")
    .trigger(processingTime="2 seconds")
    .start()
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
postgres_akis.awaitTermination()
spark.stop()
