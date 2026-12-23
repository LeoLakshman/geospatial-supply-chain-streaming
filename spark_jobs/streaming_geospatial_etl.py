"""PySpark Structured Streaming job for Kafka geospatial telemetry."""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

TELEMETRY_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_timestamp", StringType(), False),
        StructField("shipment_id", StringType(), False),
        StructField("vehicle_id", StringType(), False),
        StructField("corridor_id", StringType(), False),
        StructField("region", StringType(), False),
        StructField("cargo_type", StringType(), False),
        StructField("latitude", DoubleType(), False),
        StructField("longitude", DoubleType(), False),
        StructField("speed_mph", DoubleType(), False),
        StructField("cargo_temp_f", DoubleType(), False),
        StructField("eta_delay_min", IntegerType(), False),
        StructField("geofence_deviation_miles", DoubleType(), False),
    ]
)


def main() -> None:
    spark = (
        SparkSession.builder.appName("GeospatialSupplyChainStreaming")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "supply_chain.gps.telemetry.v1")
        .load()
    )

    parsed = raw_stream.select(
        F.from_json(F.col("value").cast("string"), TELEMETRY_SCHEMA).alias("data")
    ).select("data.*")

    enriched = parsed.withColumn(
        "anomaly_type",
        F.when(
            F.col("cargo_type").contains("Cold-Chain") & (F.col("cargo_temp_f") > 42.0),
            F.lit("COLD_CHAIN_EXCURSION"),
        )
        .when(F.col("geofence_deviation_miles") > 10.0, F.lit("GEOFENCE_DEVIATION"))
        .when(F.col("eta_delay_min") >= 30, F.lit("SEVERE_DELAY"))
        .otherwise(F.lit("ON_TIME")),
    )

    query = (
        enriched.writeStream.outputMode("append")
        .format("parquet")
        .option("path", "data/warehouse/silver_telemetry")
        .option("checkpointLocation", "data/warehouse/checkpoints")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
