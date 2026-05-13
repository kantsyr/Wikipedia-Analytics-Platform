import sys
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, count, when, countDistinct, lit, sum as F_sum,
    row_number, struct, collect_list, create_map, expr,
)
from pyspark.sql.types import StructType, StructField, StringType

from common import CASSANDRA_HOST, CASSANDRA_KEYSPACE

PARQUET_PATH = "/data/lake/raw_events"
TOP_AUTHORS_PER_DOMAIN = 5


def determine_hour_to_process():
    """Returns (year, month, day, hour) for the previous full hour in UTC."""
    now = datetime.now(timezone.utc)
    previous = now - timedelta(hours=1)
    return previous.year, previous.month, previous.day, previous.hour


def main():
    if len(sys.argv) >= 3 and sys.argv[1] == "--hour":
        parts = sys.argv[2].split("-")
        year, month, day, hour = (int(parts[0]), int(parts[1]),
                                  int(parts[2]), int(parts[3]))
    else:
        year, month, day, hour = determine_hour_to_process()

    print(f"=== hourly_report processing {year}-{month:02d}-{day:02d} hour={hour} UTC ===")

    spark = (SparkSession.builder
             .appName("hourly_report")
             .config("spark.cassandra.connection.host", CASSANDRA_HOST)
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")


    df = (spark.read
          .parquet(PARQUET_PATH)
          .filter((col("event_year") == year) &
                  (col("event_month") == month) &
                  (col("event_day") == day) &
                  (col("event_hour") == hour)))

    total_rows = df.count()
    print(f"    -> {total_rows} events in this partition")
    if total_rows == 0:
        print("    -> nothing to aggregate, exiting")
        spark.stop()
        return

    hour_start_lit = lit(datetime(year, month, day, hour, tzinfo=timezone.utc))


    domain_metrics = (df.groupBy("domain")
                      .agg(
                          count("*").cast("int").alias("pages_created"),
                          F_sum(when(col("is_bot") == True, 1).otherwise(0))
                              .cast("int").alias("bot_pages"),
                          F_sum(when(col("is_bot") == False, 1).otherwise(0))
                              .cast("int").alias("human_pages"),
                          countDistinct("user_text")
                              .cast("int").alias("unique_authors"),
                      )
                      .withColumn("bot_percent",
                                  when(col("pages_created") > 0,
                                       col("bot_pages") * 100.0 / col("pages_created"))
                                  .otherwise(0.0)))


    author_counts = (df.filter(col("user_text").isNotNull())
                     .groupBy("domain", "user_text")
                     .agg(count("*").alias("pages_count")))

    window_spec = (Window.partitionBy("domain")
                         .orderBy(col("pages_count").desc()))

    top_authors_per_domain = (author_counts
                              .withColumn("rank", row_number().over(window_spec))
                              .filter(col("rank") <= TOP_AUTHORS_PER_DOMAIN)
                              .withColumn("entry",
                                          create_map(
                                              lit("user_text"), col("user_text"),
                                              lit("pages_count"),
                                              col("pages_count").cast("string"),
                                          ))
                              .groupBy("domain")
                              .agg(collect_list("entry").alias("top_authors")))


    report = (domain_metrics
              .join(top_authors_per_domain, on="domain", how="left")
              .withColumn("hour_start", hour_start_lit)
              .select(
                  "domain",
                  "hour_start",
                  "pages_created",
                  "bot_pages",
                  "human_pages",
                  "bot_percent",
                  "unique_authors",
                  "top_authors",
              ))

    n_rows = report.count()
    print(f"    -> {n_rows} domains in report")

    print("    Top 5 domains by pages_created:")
    (report.select("domain", "pages_created", "bot_percent", "unique_authors")
           .orderBy(col("pages_created").desc())
           .show(5, truncate=False))


    (report.write
     .format("org.apache.spark.sql.cassandra")
     .mode("append")
     .options(table="hourly_reports", keyspace=CASSANDRA_KEYSPACE)
     .save())

    print(f"=== hourly_report done: wrote {n_rows} rows ===")
    spark.stop()


if __name__ == "__main__":
    main()
