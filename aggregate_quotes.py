"""Spark job for the r13 JSONL artifact; no network access."""
import argparse

def aggregate(spark, source, output):
    from pyspark.sql.functions import count, sum
    from pyspark.sql.types import IntegerType, StringType, StructField, StructType
    schema = StructType([
        StructField("sku", StringType(), False), StructField("quantity", IntegerType(), False),
        StructField("unitPriceCents", IntegerType(), False), StructField("totalCents", IntegerType(), False),
        StructField("currency", StringType(), False),
    ])
    rows = spark.read.schema(schema).option("mode", "FAILFAST").json(source)
    totals = rows.groupBy("currency").agg(
        count("sku").alias("quotes"), sum("quantity").alias("units"), sum("totalCents").alias("totalCents"),
    )
    totals.write.mode("errorifexists").json(output)

if __name__ == "__main__":
    from pyspark.sql import SparkSession
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    spark = SparkSession.builder.appName("ShopLiteQuoteTotals").getOrCreate()
    try:
        aggregate(spark, args.input, args.output)
    finally:
        spark.stop()
