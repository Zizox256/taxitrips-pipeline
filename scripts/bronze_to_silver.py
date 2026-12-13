import argparse
import os
from datetime import date

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F



# CONFIGURATION
HDFS_NAMENODE = "hdfs://namenode:9000"

BRONZE_DIR = f"{HDFS_NAMENODE}/data/bronze/taxi_trips"
SILVER_DIR = f"{HDFS_NAMENODE}/data/silver/taxi_trips"
REJECTED_DIR = f"{HDFS_NAMENODE}/quarantine/silver/taxi_trips"



MAX_REJECTED_RATIO = 0.05


STRING_COLUMNS = [
    "trip_id",
    "taxi_id",
    "payment_type",
    "company",
    "pickup_census_tract",
    "dropoff_census_tract",
]

NUMERIC_COLUMNS = {
    "trip_seconds": "long",
    "trip_miles": "double",
    "pickup_community_area": "int",
    "dropoff_community_area": "int",
    "fare": "decimal(10,2)",
    "tips": "decimal(10,2)",
    "tolls": "decimal(10,2)",
    "extras": "decimal(10,2)",
    "trip_total": "decimal(10,2)",
    "pickup_centroid_latitude": "double",
    "pickup_centroid_longitude": "double",
    "dropoff_centroid_latitude": "double",
    "dropoff_centroid_longitude": "double",
}

TIMESTAMP_COLUMNS = [
    "trip_start_timestamp",
    "trip_end_timestamp",
]

EXPECTED_COLUMNS = (
    STRING_COLUMNS
    + list(NUMERIC_COLUMNS)
    + TIMESTAMP_COLUMNS
)

NON_NEGATIVE_COLUMNS = [
    "trip_seconds",
    "trip_miles",
    "fare",
    "tips",
    "tolls",
    "extras",
    "trip_total",
]



# ARGUMENTS
def parse_arguments():
    parser = argparse.ArgumentParser(
        description="Taxi trips Bronze to Silver."
    )
    parser.add_argument(
        "--run_date",
        type=date.fromisoformat,
        default=date.today(),
        help="Bronze ingestion date (YYYY-MM-DD).",
    )

    return parser.parse_args()



# SPARK SESSION
def create_spark_session():

    os.environ.setdefault(
        "HADOOP_USER_NAME",
        os.getenv("HDFS_USER", "hadoop")
    )
    return (
        SparkSession.builder
        .appName("TaxiTrips_BronzeToSilver")
        .config("spark.sql.adaptive.enabled", "true")
        .config(
            "spark.sql.sources.partitionOverwriteMode",
            "dynamic"
        )
        .config(
            "spark.hadoop.dfs.client.use.datanode.hostname",
            "true"
        )
        .getOrCreate()
    )



# READ BRONZE
def read_bronze(spark, run_date):

    path = f"{BRONZE_DIR}/ingestion_date={run_date}/part-*.csv"
    print(f"Reading Bronze: {path}", flush=True)
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("escape", '"')
        .csv(path)
    )
    missing = sorted(set(EXPECTED_COLUMNS) - set(df.columns))

    if missing:
        raise RuntimeError(
            f"Missing columns in Bronze: {missing}"
        )
    return df.select(*EXPECTED_COLUMNS)



# TYPE CASTING
def cast_columns(df):

    raw = df.select(
        [
            F.when(
                F.trim(F.col(c)) != "",
                F.trim(F.col(c))
            ).otherwise(F.lit(None)).alias(c)
            for c in df.columns
        ]
    )
    typed = {
        c: F.col(c).try_cast(data_type)
        for c, data_type in NUMERIC_COLUMNS.items()
    }

    typed.update({
        c: F.try_to_timestamp(F.col(c))
        for c in TIMESTAMP_COLUMNS
    })

    parse_errors = F.array_compact(
        F.array(*[
            F.when(
                F.col(c).isNotNull() & expr.isNull(),
                F.lit(f"invalid_{c}")
            )
            for c, expr in typed.items()
        ])
    )

    return raw.select(
        *[
            typed[c].alias(c) if c in typed else F.col(c)
            for c in raw.columns
        ],
        parse_errors.alias("parse_errors")
    )



# DATA VALIDATION
def add_rejection_reasons(df):
    rules = [
        F.when(
            F.col("trip_id").isNull(),
            F.lit("missing_trip_id")
        ),

        F.when(
            F.col("trip_start_timestamp").isNull(),
            F.lit("missing_start_timestamp")
        ),

        F.when(
            F.col("trip_end_timestamp")
            < F.col("trip_start_timestamp"),
            F.lit("end_before_start")
        ),
    ]

    rules += [
        F.when(
            F.col(c) < 0,
            F.lit(f"negative_{c}")
        )
        for c in NON_NEGATIVE_COLUMNS
    ]

    return (
        df.withColumn(
            "rejection_reasons",
            F.concat(
                F.col("parse_errors"),
                F.array_compact(F.array(*rules))
            )
        )
        .drop("parse_errors")
    )



# DEDUPLICATION
def deduplicate(df):
    return df.dropDuplicates(["trip_id"])



# SILVER TRANSFORMATION
def transform_silver(df, run_date):

    return (
        df
        .withColumn(
            "trip_start_date",
            F.to_date("trip_start_timestamp")
        )
        .withColumn(
            "trip_start_hour",
            F.hour("trip_start_timestamp")
        )
        .withColumn(
            "day_of_week",
            F.dayofweek("trip_start_timestamp")
        )
        .withColumn(
            "ingestion_date",
            F.lit(run_date.isoformat()).cast("date")
        )
    )



# MAIN
def main():

    args = parse_arguments()
    
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:

        # 1. Read Bronze and apply data types
        checked = (
            add_rejection_reasons(
                cast_columns(
                    read_bronze(spark, args.run_date)
                )
            )
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        # 2. Separate valid and rejected records
        is_rejected = F.size("rejection_reasons") > 0

        rejected = checked.filter(is_rejected)

        total = checked.count()

        if total == 0:
            raise RuntimeError(
                "Bronze ingestion contains no records."
            )

        rejected_count = rejected.count()

        # 3. Save rejected records for investigation
        rejected.write.mode("overwrite").parquet(
            f"{REJECTED_DIR}/ingestion_date={args.run_date}"
        )

        # 4. Report rejection reasons
        if rejected_count:

            print("Rejections by reason:", flush=True)

            (
                rejected
                .select(
                    F.explode("rejection_reasons").alias("reason")
                )
                .groupBy("reason")
                .count()
                .show(truncate=False)
            )

        # 5. Apply data quality threshold
        if rejected_count / total > MAX_REJECTED_RATIO:

            raise RuntimeError(
                f"Too many rejected rows: "
                f"{rejected_count:,} of {total:,}"
            )

        # 6. Keep valid records and remove duplicates
        valid = (
            checked
            .filter(~is_rejected)
            .drop("rejection_reasons")
        )

        silver = (
            transform_silver(
                deduplicate(valid),
                args.run_date
            )
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        # 7. Calculate basic processing statistics
        silver_count = silver.count()

        # 8. Write Silver data as partitioned Parquet
        (
            silver
            .repartition("trip_start_date")
            .write
            .mode("overwrite")
            .partitionBy("trip_start_date")
            .parquet(SILVER_DIR)
        )

        # 9. Display processing summary
        print("=" * 55)

        print(f"Bronze rows        : {total:,}")
        print(f"Rejected rows      : {rejected_count:,}")

        print(
            f"Duplicates removed : "
            f"{total - rejected_count - silver_count:,}"
        )

        print(f"Silver rows        : {silver_count:,}")

        print("=" * 55, flush=True)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
