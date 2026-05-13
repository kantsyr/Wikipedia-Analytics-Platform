import sys
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, count, when, countDistinct, lit, sum as F_sum,
    avg, min as F_min, max as F_max, hour, collect_set,
    sort_array, first, struct, row_number, expr,
    unix_timestamp,
)

from common import CASSANDRA_HOST, CASSANDRA_KEYSPACE

PARQUET_PATH = "/data/lake/raw_events"
MIN_PAGES_THRESHOLD = 3 


def parse_args():
    """
    --since YYYY-MM-DD       process events on/after this date (UTC)
    --days N                 process last N full days (default: today so far)
    No args                  process today (UTC) so far.
    """
    if len(sys.argv) >= 3 and sys.argv[1] == "--since":
        since_date = datetime.strptime(sys.argv[2], "%Y-%m-%d").replace(tzinfo=timezone.utc)
        return since_date
    if len(sys.argv) >= 3 and sys.argv[1] == "--days":
        days = int(sys.argv[2])
        now = datetime.now(timezone.utc)
        since_date = (now - timedelta(days=days)).replace(
            hour=0, minute=0, second=0, microsecond=0)
        return since_date

    now = datetime.now(timezone.utc)
    return now.replace(hour=0, minute=0, second=0, microsecond=0)


def main():
    since = parse_args()
    print(f"=== editor_patterns processing events since {since.isoformat()} ===")

    spark = (SparkSession.builder
             .appName("editor_patterns")
             .config("spark.cassandra.connection.host", CASSANDRA_HOST)
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")


    df = (spark.read
          .parquet(PARQUET_PATH)
          .filter(col("event_time") >= lit(since))
          .filter(col("user_id").isNotNull())
          .filter(col("user_text").isNotNull()))

    total_rows = df.count()
    print(f"    -> {total_rows} events in window")
    if total_rows == 0:
        print("    -> nothing to aggregate, exiting")
        spark.stop()
        return


    user_metrics = (df.groupBy("user_id")
                    .agg(
                        first("user_text").alias("user_text"),
                        first("is_bot").alias("is_bot"),
                        count("*").cast("int").alias("total_pages"),
                        countDistinct("domain").cast("int").alias("domains_count"),
                        F_min("event_time").alias("first_event"),
                        F_max("event_time").alias("last_event"),
                    )
                    .filter(col("total_pages") >= MIN_PAGES_THRESHOLD))


    user_metrics_with_pace = (user_metrics
                              .withColumn("span_seconds",
                                          unix_timestamp("last_event") - unix_timestamp("first_event"))
                              .withColumn("avg_seconds_between_pages",
                                          when(col("total_pages") > 1,
                                               col("span_seconds").cast("double") /
                                               (col("total_pages") - 1))
                                          .otherwise(0.0))
                              .select(
                                  "user_id", "user_text", "is_bot",
                                  "total_pages", "domains_count",
                                  "avg_seconds_between_pages",
                              ))


    user_domain_counts = (df.groupBy("user_id", "domain")
                          .agg(count("*").alias("pages_in_domain")))

    window_user = Window.partitionBy("user_id").orderBy(col("pages_in_domain").desc())
    primary_domain = (user_domain_counts
                      .withColumn("rank", row_number().over(window_user))
                      .filter(col("rank") == 1)
                      .select("user_id",
                              col("domain").alias("primary_domain"),
                              col("pages_in_domain").alias("primary_domain_pages")))


    user_with_primary = (user_metrics_with_pace
                         .join(primary_domain, on="user_id", how="left")
                         .withColumn("primary_domain_share",
                                     when(col("total_pages") > 0,
                                          col("primary_domain_pages").cast("double") /
                                          col("total_pages"))
                                     .otherwise(0.0))
                         .drop("primary_domain_pages"))


    user_active_hours = (df.withColumn("event_hour_utc", hour(col("event_time")))
                         .groupBy("user_id")
                         .agg(sort_array(collect_set("event_hour_utc"))
                              .alias("active_hours_utc")))


    final = (user_with_primary
             .join(user_active_hours, on="user_id", how="left")
             .withColumn("last_calculated", lit(datetime.now(timezone.utc)))
             .select(
                 "user_id",
                 "user_text",
                 "is_bot",
                 "total_pages",
                 "domains_count",
                 "primary_domain",
                 "primary_domain_share",
                 "avg_seconds_between_pages",
                 "active_hours_utc",
                 "last_calculated",
             ))

    n_rows = final.count()
    print(f"    -> {n_rows} editor profiles to write")

    print("    Top 10 most active editors:")
    (final.select("user_text", "is_bot", "total_pages",
                  "domains_count", "primary_domain", "primary_domain_share")
          .orderBy(col("total_pages").desc())
          .show(10, truncate=False))

    print("    Top 10 fastest pace (avg_seconds_between_pages, exclude one-shots):")
    (final.filter(col("total_pages") >= 5)
          .select("user_text", "is_bot", "total_pages",
                  "avg_seconds_between_pages")
          .orderBy(col("avg_seconds_between_pages").asc())
          .show(10, truncate=False))


    (final.write
     .format("org.apache.spark.sql.cassandra")
     .mode("append")
     .options(table="editor_patterns", keyspace=CASSANDRA_KEYSPACE)
     .save())

    print(f"=== editor_patterns done: wrote {n_rows} rows ===")
    spark.stop()


if __name__ == "__main__":
    main()
