import os
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, BooleanType, IntegerType
)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_RAW", "wiki-events-raw")
CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "cassandra")
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "wiki")

EVENT_SCHEMA = StructType([
    StructField("page_title", StringType()),
    StructField("page_id", LongType()),
    StructField("rev_timestamp", StringType()),
    StructField("rev_len", IntegerType()),
    StructField("meta", StructType([
        StructField("domain", StringType()),
        StructField("dt", StringType()),
        StructField("id", StringType()),
    ])),
    StructField("performer", StructType([
        StructField("user_id", LongType()),
        StructField("user_text", StringType()),
        StructField("user_is_bot", BooleanType()),
        StructField("user_edit_count", LongType()),
        StructField("user_registration_dt", StringType()),
    ])),
])


def read_kafka_stream(spark):
    from pyspark.sql.functions import from_json, col, to_timestamp
    
    raw = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribe", KAFKA_TOPIC)
           .option("startingOffsets", "latest")
           .load())
    
    return (raw
            .select(from_json(col("value").cast("string"), EVENT_SCHEMA).alias("e"))
            .select(
                col("e.meta.domain").alias("domain"),
                col("e.meta.id").alias("event_id"),
                col("e.page_title").alias("page_title"),
                col("e.page_id").alias("page_id"),
                col("e.rev_len").alias("rev_len"),
                col("e.performer.user_id").alias("user_id"),
                col("e.performer.user_text").alias("user_text"),
                col("e.performer.user_is_bot").alias("is_bot"),
                col("e.performer.user_edit_count").alias("user_edit_count"),
                col("e.performer.user_registration_dt").alias("user_registration_dt"),
                to_timestamp(col("e.meta.dt")).alias("event_time"),
            )
            .filter(col("domain").isNotNull())
            .filter(col("event_time").isNotNull()))


def write_to_kafka_alerts(batch_df, topic):
    (batch_df
     .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
     .write
     .format("kafka")
     .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
     .option("topic", topic)
     .save())


def write_to_alerts_table(batch_df):
    (batch_df.write
     .format("org.apache.spark.sql.cassandra")
     .mode("append")
     .options(table="alerts", keyspace=CASSANDRA_KEYSPACE)
     .save())
    

def build_alert_for_table(alert_type, severity, domain_col=None, payload_struct=None):
    from pyspark.sql.functions import (
        col, lit, expr, to_json, current_timestamp
    )
    
    domain_expr = col(domain_col) if domain_col else lit(None).cast("string")
    
    return [
        current_timestamp().cast("date").alias("alert_date"),
        current_timestamp().alias("alert_time"),
        expr("uuid()").alias("alert_id"),
        lit(alert_type).alias("alert_type"),
        lit(severity).alias("severity"),
        domain_expr.alias("domain"),
        to_json(payload_struct).alias("payload"),
    ]


STOPWORDS = {
    # Англійська
    "the", "a", "an", "and", "or", "of", "to", "in", "on", "at", "for",
    "is", "are", "was", "were", "be", "been", "being", "by", "with",
    "from", "as", "it", "its", "this", "that", "these", "those",
    # Німецька
    "der", "die", "das", "den", "dem", "des", "und", "oder", "von",
    "zu", "mit", "auf", "in", "an", "ist", "sind", "war", "ein", "eine",
    # Французька
    "le", "la", "les", "un", "une", "et", "ou", "de", "du", "des",
    "à", "au", "aux", "en", "sur", "pour", "avec", "sans",
    # Іспанська/португальська
    "el", "los", "las", "y", "o", "u", "de", "del", "en", "por",
    "para", "con", "sin", "es", "son", "fue", "era",
    # Італійська
    "il", "lo", "gli", "i", "le", "e", "o", "di", "del", "della",
    "che", "non", "un", "una",
    # Українська
    "і", "та", "або", "у", "в", "на", "з", "до", "від", "по",
    "не", "це", "що", "як",
    # Польська
    "i", "lub", "w", "na", "z", "do", "od", "po", "nie", "to",
    # Numbers and short tokens
    "1", "2", "3", "4", "5", "6", "7", "8", "9", "0",
}
