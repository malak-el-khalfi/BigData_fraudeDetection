from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
import argparse
import sys


# 1. Spark Session
def build_spark_session(app_name="FraudDetectionStreaming"):
    spark = (
        SparkSession.builder
        .appName(app_name)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# 2. Schema
def define_schema():
    return T.StructType([
        T.StructField("Time", T.DoubleType(), True),
        T.StructField("Amount", T.DoubleType(), True),
        T.StructField("Class", T.IntegerType(), True)
    ])


# 3. Main
def main(args):

    spark = build_spark_session()
    schema = define_schema()


    # Kafka source (Personne 3)

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", args.kafka_bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .load()
    )

    parsed_df = (
        kafka_df
        .select(F.col("value").cast("string").alias("json_str"))
        .select(F.from_json(F.col("json_str"), schema).alias("data"))
        .select("data.*")
    )

    df_scored = parsed_df.withColumn(
        "fraud_score",
        (F.when(F.col("Class") == 1, 3).otherwise(0)) +
        (F.when(F.col("Amount") > 5000, 1).otherwise(0))
    )

    df_fraudes = df_scored.filter(F.col("Class") == 1)

    # Alert level
    df_fraudes = df_fraudes.withColumn(
        "alert_level",
        F.when(F.col("fraud_score") >= 4, "HIGH")
         .when(F.col("fraud_score") == 3, "MEDIUM")
         .otherwise("LOW")
    )

    # Reason (explication fraude)
    df_fraudes = df_fraudes.withColumn(
        "reason",
        F.concat_ws(
            " | ",
            F.when(F.col("Class") == 1, "Kaggle label: fraud"),
            F.when(F.col("Amount") > 5000, "High amount")
        )
    )


    # 4. Monitoring console

    console_query = (
        df_fraudes.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", False)
        .option("numRows", 50)
        .start()
    )


    # 5. HDFS storage

    hdfs_query = (
        df_fraudes.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", args.hdfs_path)
        .option("checkpointLocation", args.checkpoint_path)
        .start()
    )

    # Keep running
    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        console_query.stop()
        hdfs_query.stop()
        spark.stop()
        sys.exit(0)


# ENTRY POINT
if __name__ == "__main__":

    import argparse

    parser = argparse.ArgumentParser()

    parser.add_argument("--kafka-bootstrap", default="kafka:9092")
    parser.add_argument("--topic", default="transactions-bancaires")
    parser.add_argument("--starting-offsets", default="earliest")

    parser.add_argument(
        "--hdfs-path",
        default="hdfs://namenode:9000/datawarehouse/fraudes_detectees/processed"
    )

    parser.add_argument(
        "--checkpoint-path",
        default="hdfs://namenode:9000/datawarehouse/fraudes_detectees/checkpoints"
    )

    args = parser.parse_args()

    main(args)
