import os

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


HDFS_NAMENODE = "hdfs://namenode:9000"

SILVER_DIR = f"{HDFS_NAMENODE}/data/silver/taxi_trips"
GOLD_DIR = f"{HDFS_NAMENODE}/data/gold/taxi_trips"


def create_spark_session():

    os.environ.setdefault(
        "HADOOP_USER_NAME",
        os.getenv("HDFS_USER", "hadoop")
    )

    return (
        SparkSession.builder
        .appName("TaxiTrips_Gold")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.hadoop.fs.defaultFS", HDFS_NAMENODE)
        .config(
            "spark.hadoop.dfs.client.use.datanode.hostname",
            "true"
        )
        .getOrCreate()
    )


def total(column):
    return F.round(F.sum(column), 2)


def common_metrics():

    return [
        F.count("*").alias("trip_count"),

        total("trip_total").alias("total_revenue"),

        F.round(
            F.avg("trip_total"), 2
        ).alias("avg_revenue_per_trip"),

        F.round(
            F.avg("trip_seconds") / 60, 2
        ).alias("avg_trip_duration_minutes"),
    ]


def build_datasets(trips):

    tip_metrics = [
        total("tips").alias("total_tips"),

        F.round(
            F.when(
                F.sum("fare") != 0,
                F.sum("tips") / F.sum("fare") * 100
            ),
            2
        ).alias("tip_rate_pct"),
    ]

    return {

        # Daily operational and financial overview
        "daily_trips":
            trips.groupBy("trip_start_date").agg(
                *common_metrics(),

                total("fare").alias("total_fare"),
                total("tips").alias("total_tips"),
                total("tolls").alias("total_tolls"),
                total("extras").alias("total_extras"),
            ),

        # Company performance
        "daily_by_company":
            trips.groupBy(
                "trip_start_date",
                "company"
            ).agg(*common_metrics()),

        # Geographic demand
        "daily_by_pickup_area":
            trips.groupBy(
                "trip_start_date",
                "pickup_community_area"
            ).agg(
                F.count("*").alias("trip_count"),
                total("trip_total").alias("total_revenue"),
            ),

        # Payment analysis
        "daily_by_payment_type":
            trips.groupBy(
                "trip_start_date",
                "payment_type"
            ).agg(
                *common_metrics(),
                *tip_metrics
            ),

        # Recurring demand patterns
        "demand_by_weekday_hour":
            trips.groupBy(
                "day_of_week",
                "trip_start_hour"
            ).agg(
                F.count("*").alias("trip_count"),
                total("trip_total").alias("total_revenue"),
            ),
    }


def main():

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    trips = None

    try:

        print("Reading Silver data...", flush=True)

        trips = (
            spark.read.parquet(SILVER_DIR)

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

            .select(
                "trip_start_date",
                "trip_start_hour",
                "day_of_week",
                "company",
                "payment_type",
                "pickup_community_area",
                "trip_seconds",
                "fare",
                "tips",
                "tolls",
                "extras",
                "trip_total",
            )

            .fillna(
                "Unknown",
                subset=["company", "payment_type"]
            )

            .fillna(
                -1,
                subset=["pickup_community_area"]
            )

            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        expected = trips.count()

        if expected == 0:
            raise RuntimeError("Silver contains no records.")

        datasets = build_datasets(trips)

        for name, df in datasets.items():

            df = df.persist(StorageLevel.MEMORY_AND_DISK)

            # Check that every Silver trip is represented
            found = df.agg(
                F.sum("trip_count")
            ).first()[0]

            if found != expected:
                raise RuntimeError(
                    f"{name}: {found} trips instead of {expected}"
                )

            path = f"{GOLD_DIR}/{name}"

            df.write.mode("overwrite").parquet(path)

            df.unpersist()

            print(f"Saved: {path}", flush=True)

        print(
            f"Gold completed: {len(datasets)} datasets "
            f"from {expected:,} trips",
            flush=True
        )

    finally:

        if trips is not None:
            trips.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()
