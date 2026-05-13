from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, window, count, when, lit, to_json, struct, expr,
    length, size, collect_set, current_timestamp,
    regexp_extract, regexp_replace,
)
from common import (
    CASSANDRA_HOST, CASSANDRA_KEYSPACE,
    read_kafka_stream,
    write_to_kafka_alerts, write_to_alerts_table,
)


PHONE_REGEX = r"\+?\d{1,3}[-\s]?\(?\d{2,4}\)?[-\s]?\d{3,4}[-\s]?\d{3,4}"
URL_REGEX = r"(https?://|www\.)[^\s]+"


def main():
    spark = (SparkSession.builder
             .appName("spam_detector")
             .config("spark.cassandra.connection.host", CASSANDRA_HOST)
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())

    spark.sparkContext.setLogLevel("WARN")

    parsed = read_kafka_stream(spark)


    rule1_aggressive_user = (parsed
                             .filter(col("is_bot") == False)
                             .filter(col("user_id").isNotNull())
                             .withWatermark("event_time", "2 minutes")
                             .groupBy(
                                 window(col("event_time"), "5 minutes"),
                                 col("user_id"),
                                 col("user_text"),
                             )
                             .agg(
                                 count("*").alias("pages_count"),
                                 collect_set("domain").alias("domains"),
                             )
                             .filter(col("pages_count") > 10))

    def write_rule1(batch_df, batch_id):
        if batch_df.rdd.isEmpty():
            return
        n = batch_df.count()
        print(f"=== spam rule1 (aggressive user) batch {batch_id}: {n} alerts ===")

        for_kafka = batch_df.select(
            col("user_text").alias("key"),
            to_json(struct(
                lit("aggressive_user").alias("alert_type"),
                lit("medium").alias("severity"),
                col("user_id"),
                col("user_text"),
                col("pages_count"),
                col("domains"),
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
            )).alias("value"),
        )
        write_to_kafka_alerts(for_kafka, "spam-alerts")

        for_table = batch_df.select(
            col("window.end").cast("date").alias("alert_date"),
            col("window.end").alias("alert_time"),
            expr("uuid()").alias("alert_id"),
            lit("aggressive_user").alias("alert_type"),
            lit("medium").alias("severity"),
            lit(None).cast("string").alias("domain"),
            to_json(struct(
                col("user_id"),
                col("user_text"),
                col("pages_count"),
                col("domains"),
            )).alias("payload"),
        )
        write_to_alerts_table(for_table)

    q1 = (rule1_aggressive_user.writeStream
          .outputMode("update")
          .foreachBatch(write_rule1)
          .option("checkpointLocation", "/tmp/checkpoints/spam_rule1")
          .trigger(processingTime="30 seconds")
          .start())


    suspicious_titles = (parsed
                            .withColumn("title_len", length(col("page_title")))
                            .withColumn("digit_count",
                                        length(regexp_replace(col("page_title"), "[^0-9]", "")))
                            .withColumn("digit_ratio",
                                        when(col("title_len") > 0,
                                            col("digit_count").cast("double") / col("title_len"))
                                        .otherwise(0.0))
                            .withColumn("phone_match",
                                        regexp_extract(col("page_title"), PHONE_REGEX, 0))
                            .withColumn("url_match",
                                        regexp_extract(col("page_title"), URL_REGEX, 0))
                            .withColumn("has_phone", col("phone_match") != "")
                            .withColumn("has_url", col("url_match") != "")
                            .filter(
                                col("has_phone") |
                                col("has_url") |
                                ((col("digit_ratio") > 0.6) & (col("title_len") > 5))
                            ))
    def write_rule2(batch_df, batch_id):
        if batch_df.rdd.isEmpty():
            return
        n = batch_df.count()
        print(f"=== spam rule2 (suspicious title) batch {batch_id}: {n} alerts ===")


        with_severity = batch_df.withColumn(
            "severity",
            when(col("has_phone") | col("has_url"), "high").otherwise("low")
        ).withColumn(
            "reason",
            when(col("has_phone"), "phone_in_title")
            .when(col("has_url"), "url_in_title")
            .otherwise("high_digit_ratio")
        )

        for_kafka = with_severity.select(
            col("page_title").alias("key"),
            to_json(struct(
                lit("suspicious_title").alias("alert_type"),
                col("severity"),
                col("reason"),
                col("domain"),
                col("page_id"),
                col("page_title"),
                col("user_text"),
                col("digit_ratio"),
            )).alias("value"),
        )
        write_to_kafka_alerts(for_kafka, "spam-alerts")

        for_table = with_severity.select(
            current_timestamp().cast("date").alias("alert_date"),
            current_timestamp().alias("alert_time"),
            expr("uuid()").alias("alert_id"),
            lit("suspicious_title").alias("alert_type"),
            col("severity"),
            col("domain"),
            to_json(struct(
                col("reason"),
                col("page_id"),
                col("page_title"),
                col("user_text"),
                col("digit_ratio"),
            )).alias("payload"),
        )
        write_to_alerts_table(for_table)

    q2 = (suspicious_titles.writeStream
          .outputMode("append")
          .foreachBatch(write_rule2)
          .option("checkpointLocation", "/tmp/checkpoints/spam_rule2")
          .trigger(processingTime="30 seconds")
          .start())


    rule3_cross_wiki = (parsed
                        .filter(col("user_id").isNotNull())
                        .filter(col("user_edit_count").isNotNull())
                        .filter(col("user_edit_count") < 10)
                        .withWatermark("event_time", "5 minutes")
                        .groupBy(
                            window(col("event_time"), "30 minutes"),
                            col("user_id"),
                            col("user_text"),
                        )
                        .agg(
                            count("*").alias("pages_count"),
                            collect_set("domain").alias("domains"),
                        )
                        .filter(size(col("domains")) >= 3))

    def write_rule3(batch_df, batch_id):
        if batch_df.rdd.isEmpty():
            return
        n = batch_df.count()
        print(f"=== spam rule3 (cross-wiki new user) batch {batch_id}: {n} alerts ===")

        for_kafka = batch_df.select(
            col("user_text").alias("key"),
            to_json(struct(
                lit("cross_wiki_new_user").alias("alert_type"),
                lit("high").alias("severity"),
                col("user_id"),
                col("user_text"),
                col("pages_count"),
                col("domains"),
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
            )).alias("value"),
        )
        write_to_kafka_alerts(for_kafka, "spam-alerts")

        for_table = batch_df.select(
            col("window.end").cast("date").alias("alert_date"),
            col("window.end").alias("alert_time"),
            expr("uuid()").alias("alert_id"),
            lit("cross_wiki_new_user").alias("alert_type"),
            lit("high").alias("severity"),
            lit(None).cast("string").alias("domain"),
            to_json(struct(
                col("user_id"),
                col("user_text"),
                col("pages_count"),
                col("domains"),
            )).alias("payload"),
        )
        write_to_alerts_table(for_table)

    q3 = (rule3_cross_wiki.writeStream
          .outputMode("update")
          .foreachBatch(write_rule3)
          .option("checkpointLocation", "/tmp/checkpoints/spam_rule3")
          .trigger(processingTime="30 seconds")
          .start())


    title_anomaly = (parsed
                     .withColumn("title_len", length(col("page_title")))
                     .filter((col("title_len") < 3) | (col("title_len") > 200)))

    def write_rule4(batch_df, batch_id):
        if batch_df.rdd.isEmpty():
            return
        n = batch_df.count()
        print(f"=== spam rule4 (title length anomaly) batch {batch_id}: {n} alerts ===")

        with_kind = batch_df.withColumn(
            "anomaly_kind",
            when(col("title_len") < 3, "too_short").otherwise("too_long")
        )

        for_kafka = with_kind.select(
            col("page_title").alias("key"),
            to_json(struct(
                lit("title_length_anomaly").alias("alert_type"),
                lit("low").alias("severity"),
                col("anomaly_kind"),
                col("domain"),
                col("page_id"),
                col("page_title"),
                col("title_len"),
                col("user_text"),
            )).alias("value"),
        )
        write_to_kafka_alerts(for_kafka, "spam-alerts")

        for_table = with_kind.select(
            current_timestamp().cast("date").alias("alert_date"),
            current_timestamp().alias("alert_time"),
            expr("uuid()").alias("alert_id"),
            lit("title_length_anomaly").alias("alert_type"),
            lit("low").alias("severity"),
            col("domain"),
            to_json(struct(
                col("anomaly_kind"),
                col("page_id"),
                col("page_title"),
                col("title_len"),
                col("user_text"),
            )).alias("payload"),
        )
        write_to_alerts_table(for_table)

    q4 = (title_anomaly.writeStream
          .outputMode("append")
          .foreachBatch(write_rule4)
          .option("checkpointLocation", "/tmp/checkpoints/spam_rule4")
          .trigger(processingTime="30 seconds")
          .start())

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
