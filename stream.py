from pyspark.sql import SparkSession
from pyspark.sql.functions import col, window, explode, split, lower, regexp_replace, length

spark = SparkSession.builder.appName("NewsPulse").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = "source STRING, title STRING, link STRING, published STRING, timestamp TIMESTAMP"

df = spark.readStream \
    .schema(schema) \
    .option("maxFilesPerTrigger", 1) \
    .json("data/stream")

stopwords = [
    "the", "a", "an", "of", "to", "in", "on", "for", "and", "or", "is", "at",
    "by", "with", "from", "as", "that", "this", "it", "be", "are", "was",
    "were", "says", "say", "new", "after", "over", "its", "has", "have",
    "will", "not", "but", "more", "what", "when", "how", "who", "why"
]

by_source = df.groupBy("source").count()

words_df = df.select(
    col("source"),
    col("timestamp"),
    explode(split(lower(regexp_replace(col("title"), "[^a-zA-Z ]", " ")), " +")).alias("word")
).filter((length("word") >= 4) & (~col("word").isin(stopwords)))

top_keywords = words_df.groupBy("word").count().orderBy(col("count").desc())

windowed = df.withWatermark("timestamp", "5 minutes") \
    .groupBy(window(col("timestamp"), "1 minute"), col("source")) \
    .count() \
    .orderBy(col("window").desc())

q1 = by_source.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .queryName("by_source") \
    .start()

q2 = top_keywords.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .option("numRows", 15) \
    .queryName("top_keywords") \
    .start()

q3 = windowed.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .queryName("windowed") \
    .start()

spark.streams.awaitAnyTermination()
