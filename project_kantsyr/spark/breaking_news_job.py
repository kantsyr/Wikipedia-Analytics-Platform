import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, window, count, lit, to_json, struct, expr,
    explode, split, lower, length, current_timestamp,
    collect_set, approx_count_distinct,
)
from common import (
    CASSANDRA_HOST, CASSANDRA_KEYSPACE,
    read_kafka_stream,
    write_to_kafka_alerts, write_to_alerts_table,
    STOPWORDS,
)


def main():
    spark = (SparkSession.builder
             .appName("breaking_news")
             .config("spark.cassandra.connection.host", CASSANDRA_HOST)
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())

    spark.sparkContext.setLogLevel("WARN")

    parsed = read_kafka_stream(spark)

    five_min_counts = (parsed
                       .withWatermark("event_time", "2 minutes")
                       .groupBy(
                           window(col("event_time"), "5 minutes"),
                           col("domain"),
                       )
                       .agg(
                           count("*").alias("pages_count"),
                           collect_set("page_title").alias("sample_titles"),
                       )
                       .select(
                           col("domain"),
                           col("window.start").alias("window_start"),
                           col("window.end").alias("window_end"),
                           col("pages_count"),
                           col("sample_titles"),
                       ))

    def spike_detection_batch(batch_df, batch_id):
        if batch_df.rdd.isEmpty():
            return
        
        n = batch_df.count()
        print(f"=== spike detection batch {batch_id}: processing {n} domain windows ===")

        rows = batch_df.collect()
        
        if not rows:
            return

        from cassandra.cluster import Cluster
        cluster = Cluster([CASSANDRA_HOST])
        session = cluster.connect(CASSANDRA_KEYSPACE)
        
        alerts = []
        for row in rows:
            domain = row.domain
            current = row.pages_count
            window_start = row.window_start
            sample_titles = list(row.sample_titles)[:5]
            

            query = f"""
                SELECT pages_count FROM five_min_window_counts
                WHERE domain = '{domain}' 
                  AND window_start < '{window_start}'
                ORDER BY window_start DESC
                LIMIT 12
            """
            history = list(session.execute(query))
            

            insert_q = f"""
                INSERT INTO five_min_window_counts (domain, window_start, pages_count)
                VALUES ('{domain}', '{window_start}', {current})
            """
            session.execute(insert_q)
            

            if len(history) < 3:
                continue
            
            avg = sum(h.pages_count for h in history) / len(history)
            

            if avg > 0 and current > 3 * avg and current >= 5:
                spike_ratio = current / avg
                alerts.append({
                    "domain": domain,
                    "window_start": str(window_start),
                    "current": current,
                    "avg": round(avg, 2),
                    "spike_ratio": round(spike_ratio, 2),
                    "sample_titles": sample_titles,
                })
        
        session.shutdown()
        cluster.shutdown()
        
        if not alerts:
            return
        
        print(f"    -> generating {len(alerts)} spike alerts")
        

        alerts_df = spark.createDataFrame(alerts)
        
        for_kafka = alerts_df.select(
            col("domain").alias("key"),
            to_json(struct(
                lit("activity_spike").alias("alert_type"),
                lit("high").alias("severity"),
                col("domain"),
                col("current").alias("pages_last_5min"),
                col("avg").alias("avg_pages_per_5min"),
                col("spike_ratio"),
                col("sample_titles").alias("sample_pages"),
            )).alias("value"),
        )
        write_to_kafka_alerts(for_kafka, "breaking-news-alerts")
        
        for_table = alerts_df.select(
            current_timestamp().cast("date").alias("alert_date"),
            current_timestamp().alias("alert_time"),
            expr("uuid()").alias("alert_id"),
            lit("activity_spike").alias("alert_type"),
            lit("high").alias("severity"),
            col("domain"),
            to_json(struct(
                col("current").alias("pages_last_5min"),
                col("avg").alias("avg_pages_per_5min"),
                col("spike_ratio"),
                col("sample_titles").alias("sample_pages"),
            )).alias("payload"),
        )
        from pyspark.sql.functions import to_json as _to_json 

        (for_table.write
         .format("org.apache.spark.sql.cassandra")
         .mode("append")
         .options(table="alerts", keyspace=CASSANDRA_KEYSPACE)
         .save())

    spike_query = (five_min_counts.writeStream
                   .outputMode("update")
                   .foreachBatch(spike_detection_batch)
                   .option("checkpointLocation", "/tmp/checkpoints/spike_detection")
                   .trigger(processingTime="60 seconds")
                   .start())


    stopwords_bc = spark.sparkContext.broadcast(STOPWORDS)
    

    from pyspark.sql.functions import udf
    from pyspark.sql.types import BooleanType
    
    @udf(returnType=BooleanType())
    def is_meaningful_word(word):
        if word is None:
            return False
        w = word.lower()
        if len(w) < 4:
            return False
        if w in stopwords_bc.value:
            return False
        if w.isdigit():
            return False
        return True


    tokens = (parsed
              .withColumn("word",
                          explode(split(lower(col("page_title")),
                                        r"[^\p{L}]+")))
              .filter(is_meaningful_word(col("word"))))

    keyword_counts = (tokens
                        .withWatermark("event_time", "2 minutes")
                        .groupBy(
                            window(col("event_time"), "10 minutes"),
                            col("word"),
                        )
                        .agg(
                            approx_count_distinct("page_id").alias("page_count"),
                            collect_set("domain").alias("domains"),
                            collect_set("page_title").alias("sample_pages"),
                        )
                        .filter(col("page_count") >= 5))

    def keyword_burst_batch(batch_df, batch_id):
        if batch_df.rdd.isEmpty():
            return
        
        n = batch_df.count()
        print(f"=== keyword burst batch {batch_id}: {n} trending words ===")
        

        from pyspark.sql.functions import slice as F_slice
        trimmed = batch_df.withColumn("sample_pages", F_slice(col("sample_pages"), 1, 5))
        
        for_kafka = trimmed.select(
            col("word").alias("key"),
            to_json(struct(
                lit("keyword_burst").alias("alert_type"),
                lit("medium").alias("severity"),
                col("word").alias("keyword"),
                col("page_count").alias("occurrences"),
                col("domains"),
                col("sample_pages"),
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
            )).alias("value"),
        )
        write_to_kafka_alerts(for_kafka, "breaking-news-alerts")
        
        for_table = trimmed.select(
            col("window.end").cast("date").alias("alert_date"),
            col("window.end").alias("alert_time"),
            expr("uuid()").alias("alert_id"),
            lit("keyword_burst").alias("alert_type"),
            lit("medium").alias("severity"),
            lit(None).cast("string").alias("domain"),
            to_json(struct(
                col("word").alias("keyword"),
                col("page_count").alias("occurrences"),
                col("domains"),
                col("sample_pages"),
            )).alias("payload"),
        )
        (for_table.write
         .format("org.apache.spark.sql.cassandra")
         .mode("append")
         .options(table="alerts", keyspace=CASSANDRA_KEYSPACE)
         .save())

    keyword_query = (keyword_counts.writeStream
                     .outputMode("update")
                     .foreachBatch(keyword_burst_batch)
                     .option("checkpointLocation", "/tmp/checkpoints/keyword_burst")
                     .trigger(processingTime="60 seconds")
                     .start())

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
