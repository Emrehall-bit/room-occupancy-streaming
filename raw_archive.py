import os

import psycopg2
from pyspark.sql import SparkSession


spark = SparkSession.builder.appName("OdaDolulukHamArsiv").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def postgres_connection():
    return psycopg2.connect(
        host=os.environ["OCCUPANCY_DB_HOST"],
        port=os.environ["OCCUPANCY_DB_PORT"],
        dbname=os.environ["OCCUPANCY_DB_NAME"],
        user=os.environ["OCCUPANCY_DB_USER"],
        password=os.environ["OCCUPANCY_DB_PASSWORD"],
    )


def ensure_table():
    connection = postgres_connection()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    CREATE TABLE IF NOT EXISTS public.occupancy_raw_events (
                        topic TEXT NOT NULL,
                        "partition" INTEGER NOT NULL,
                        kafka_offset BIGINT NOT NULL,
                        kafka_timestamp TIMESTAMPTZ NOT NULL,
                        raw_payload BYTEA NOT NULL,
                        processed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                        PRIMARY KEY (topic, "partition", kafka_offset)
                    )
                    """
                )
    finally:
        connection.close()


def archive_batch(batch_df, batch_id):
    rows = batch_df.select(
        "topic", "partition", "offset", "timestamp", "value"
    ).collect()
    if not rows:
        return

    connection = postgres_connection()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.executemany(
                    """
                    INSERT INTO public.occupancy_raw_events (
                        topic, "partition", kafka_offset, kafka_timestamp, raw_payload
                    ) VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (topic, "partition", kafka_offset) DO NOTHING
                    """,
                    [
                        (
                            row["topic"],
                            row["partition"],
                            row["offset"],
                            row["timestamp"],
                            psycopg2.Binary(bytes(row["value"])),
                        )
                        for row in rows
                    ],
                )
    finally:
        connection.close()


ensure_table()

mesajlar = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "occupancy.readings")
    .option("startingOffsets", "earliest")
    .load()
)

akis = (
    mesajlar.writeStream
    .foreachBatch(archive_batch)
    .outputMode("append")
    .option("checkpointLocation", "output/checkpoints/raw_archive")
    .trigger(processingTime="2 seconds")
    .start()
)

akis.awaitTermination()
