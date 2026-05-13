import json
import uuid
from collections import Counter
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, window, count, when, sum as _sum, lit, to_json, struct,
    current_timestamp, expr, collect_list,
)
from common import (
    CASSANDRA_HOST, CASSANDRA_KEYSPACE,
    read_kafka_stream,
    write_to_kafka_alerts, write_to_alerts_table,
)


def main():
    spark = (SparkSession.builder
             .appName("bot_activity")
             .config("spark.cassandra.connection.host", CASSANDRA_HOST)
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())

    spark.sparkContext.setLogLevel("WARN")

    parsed = read_kafka_stream(spark)

    domain_metrics = (parsed
                      .withWatermark("event_time", "2 minutes")
                      .groupBy(
                          window(col("event_time"), "1 minute"),
                          col("domain")
                      )
                      .agg(
                          _sum(when(col("is_bot") == True, 1).otherwise(0)).alias("bot_pages"),
                          _sum(when(col("is_bot") == False, 1).otherwise(0)).alias("human_pages"),
                          count("*").alias("total_pages"),
                          collect_list(struct(
                              col("user_text"),
                              col("is_bot"),
                          )).alias("contributors"),
                      )
                      .withColumn(
                          "bot_percent",
                          (col("bot_pages") * 100.0 / col("total_pages"))
                      )
                      .select(
                          col("domain"),
                          col("window.start").alias("minute_bucket"),
                          col("bot_pages"),
                          col("human_pages"),
                          col("total_pages"),
                          col("bot_percent"),
                          col("contributors"),
                      ))

    def write_domain_metrics(batch_df, batch_id):
        if batch_df.rdd.isEmpty():
            return

        count_total = batch_df.count()
        print(f"=== bot_activity domain batch {batch_id}: {count_total} rows ===")


        rows = batch_df.collect()
        enriched = []
        for r in rows:
            contributors = r["contributors"] or []
            bot_counter = Counter()
            human_counter = Counter()
            for c in contributors:
                user_text = c["user_text"]
                if not user_text:
                    continue
                if c["is_bot"]:
                    bot_counter[user_text] += 1
                else:
                    human_counter[user_text] += 1
            top_bots = [name for name, _ in bot_counter.most_common(5)]
            top_humans = [name for name, _ in human_counter.most_common(5)]
            enriched.append({
                "domain": r["domain"],
                "minute_bucket": r["minute_bucket"],
                "bot_pages": int(r["bot_pages"]),
                "human_pages": int(r["human_pages"]),
                "total_pages": int(r["total_pages"]),
                "bot_percent": float(r["bot_percent"]),
                "top_bots": top_bots,
                "top_humans": top_humans,
            })

        if not enriched:
            return


        metrics_df = spark.createDataFrame(enriched)

        (metrics_df.write
         .format("org.apache.spark.sql.cassandra")
         .mode("append")
         .options(table="bot_activity_metrics", keyspace=CASSANDRA_KEYSPACE)
         .save())


        alerts_df = metrics_df.filter(
            (col("bot_percent") > 80) & (col("total_pages") >= 5)
        )

        if alerts_df.rdd.isEmpty():
            return

        alerts_count = alerts_df.count()
        print(f"    -> generating {alerts_count} bot dominance alerts")

        alerts_for_kafka = alerts_df.select(
            col("domain").alias("key"),
            to_json(struct(
                lit("bot_dominance").alias("alert_type"),
                col("domain"),
                col("minute_bucket").alias("alert_time"),
                col("bot_pages"),
                col("total_pages"),
                col("bot_percent"),
                col("top_bots"),
                col("top_humans"),
            )).alias("value"),
        )
        write_to_kafka_alerts(alerts_for_kafka, "bot-alerts")

        alerts_for_table = alerts_df.select(
            col("minute_bucket").cast("date").alias("alert_date"),
            col("minute_bucket").alias("alert_time"),
            expr("uuid()").alias("alert_id"),
            lit("bot_dominance").alias("alert_type"),
            lit("medium").alias("severity"),
            col("domain"),
            to_json(struct(
                col("bot_pages"),
                col("total_pages"),
                col("bot_percent"),
                col("top_bots"),
                col("top_humans"),
            )).alias("payload"),
        )
        write_to_alerts_table(alerts_for_table)

    domain_query = (domain_metrics.writeStream
                    .outputMode("update")
                    .foreachBatch(write_domain_metrics)
                    .option("checkpointLocation", "/tmp/checkpoints/bot_activity_domain")
                    .trigger(processingTime="30 seconds")
                    .start())


    bot_pages_per_user = (parsed
                          .filter(col("is_bot") == True)
                          .withWatermark("event_time", "2 minutes")
                          .groupBy(
                              window(col("event_time"), "10 minutes"),
                              col("user_text"),
                              col("user_id"),
                          )
                          .agg(count("*").alias("pages_count"))
                          .filter(col("pages_count") > 50)
                          .select(
                              col("user_text"),
                              col("user_id"),
                              col("window.start").alias("window_start"),
                              col("window.end").alias("window_end"),
                              col("pages_count"),
                          ))

    def write_bot_abuse_alerts(batch_df, batch_id):
        if batch_df.rdd.isEmpty():
            return

        alerts_count = batch_df.count()
        print(f"=== bot_activity abuse batch {batch_id}: {alerts_count} alerts ===")


        alerts_for_kafka = batch_df.select(
            col("user_text").alias("key"),
            to_json(struct(
                lit("bot_abuse").alias("alert_type"),
                col("user_text"),
                col("user_id"),
                col("window_start"),
                col("window_end"),
                col("pages_count"),
            )).alias("value"),
        )
        write_to_kafka_alerts(alerts_for_kafka, "bot-alerts")


        alerts_for_table = batch_df.select(
            col("window_end").cast("date").alias("alert_date"),
            col("window_end").alias("alert_time"),
            expr("uuid()").alias("alert_id"),
            lit("bot_abuse").alias("alert_type"),
            lit("high").alias("severity"),
            lit(None).cast("string").alias("domain"),
            to_json(struct(
                col("user_text"),
                col("user_id"),
                col("pages_count"),
                col("window_start"),
                col("window_end"),
            )).alias("payload"),
        )
        write_to_alerts_table(alerts_for_table)

    abuse_query = (bot_pages_per_user.writeStream
                   .outputMode("update")
                   .foreachBatch(write_bot_abuse_alerts)
                   .option("checkpointLocation", "/tmp/checkpoints/bot_activity_abuse")
                   .trigger(processingTime="30 seconds")
                   .start())


    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
