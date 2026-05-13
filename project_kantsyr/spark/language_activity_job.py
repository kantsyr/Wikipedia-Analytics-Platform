from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, window, count, avg, length,
    approx_count_distinct,
    year, month, dayofmonth, hour,
    date_trunc,
)
from common import (
    CASSANDRA_HOST, CASSANDRA_KEYSPACE,
    read_kafka_stream
)


def main():
    spark = (SparkSession.builder
             .appName("language_activity")
             .config("spark.cassandra.connection.host", CASSANDRA_HOST)
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())

    spark.sparkContext.setLogLevel("WARN")

    parsed = read_kafka_stream(spark)


    aggregated = (parsed
                  .withWatermark("event_time", "2 minutes")
                  .groupBy(
                      window(col("event_time"), "1 minute"),
                      col("domain")
                  )
                  .agg(
                      count("*").alias("pages_created"),
                      approx_count_distinct("user_text").alias("unique_authors"),
                      avg(length(col("page_title"))).alias("avg_title_length"),
                  )
                  .select(
                      col("domain"),
                      col("window.start").alias("minute_bucket"),
                      col("pages_created"),
                      col("unique_authors"),
                      col("avg_title_length"),
                  ))

    def write_to_cassandra(batch_df, batch_id):
        print(f"=== language_activity batch {batch_id}: writing {batch_df.count()} rows ===")
        (batch_df.write
         .format("org.apache.spark.sql.cassandra")
         .mode("append")
         .options(table="language_activity", keyspace=CASSANDRA_KEYSPACE)
         .save())

    language_query = (aggregated.writeStream
                      .outputMode("update")
                      .foreachBatch(write_to_cassandra)
                      .option("checkpointLocation", "/tmp/checkpoints/language_activity")
                      .trigger(processingTime="30 seconds")
                      .start())


    pages_enriched = (parsed
                      .select(
                          col("event_id"),
                          col("page_id"),
                          col("page_title"),
                          col("domain"),
                          col("user_id"),
                          col("user_text"),
                          col("is_bot"),
                          col("rev_len"),
                          col("event_time").alias("created_at"),
                          date_trunc("hour", col("event_time")).alias("hour_bucket"),
                      ))

    def fanout_pages(batch_df, batch_id):
        if batch_df.rdd.isEmpty():
            return
        n = batch_df.count()
        print(f"=== pages fanout batch {batch_id}: {n} events ===")
        batch_df.cache() 
        try:

            (batch_df.select(
                "page_id", "created_at", "domain", "is_bot",
                "page_title", "rev_len", "user_id", "user_text",
             )
             .write
             .format("org.apache.spark.sql.cassandra")
             .mode("append")
             .options(table="pages_by_id", keyspace=CASSANDRA_KEYSPACE)
             .save())


            (batch_df.filter(col("user_id").isNotNull())
                     .select(
                         "user_id", "created_at", "page_id",
                         "domain", "is_bot", "page_title",
                     )
             .write
             .format("org.apache.spark.sql.cassandra")
             .mode("append")
             .options(table="pages_by_user", keyspace=CASSANDRA_KEYSPACE)
             .save())


            (batch_df.select(
                "domain", "hour_bucket", "created_at", "page_id",
                "is_bot", "page_title", "user_id", "user_text",
             )
             .write
             .format("org.apache.spark.sql.cassandra")
             .mode("append")
             .options(table="pages_by_domain_time", keyspace=CASSANDRA_KEYSPACE)
             .save())
        finally:
            batch_df.unpersist()

    fanout_query = (pages_enriched.writeStream
                    .outputMode("append")
                    .foreachBatch(fanout_pages)
                    .option("checkpointLocation", "/tmp/checkpoints/pages_fanout")
                    .trigger(processingTime="30 seconds")
                    .start())


    parquet_dump = (parsed
                    .withColumn("event_year", year("event_time"))
                    .withColumn("event_month", month("event_time"))
                    .withColumn("event_day", dayofmonth("event_time"))
                    .withColumn("event_hour", hour("event_time")))

    parquet_query = (parquet_dump.writeStream
                     .format("parquet")
                     .option("path", "/data/lake/raw_events")
                     .option("checkpointLocation", "/tmp/checkpoints/parquet_dump")
                     .partitionBy("event_year", "event_month", "event_day", "event_hour")
                     .outputMode("append")
                     .trigger(processingTime="60 seconds")
                     .start())

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
