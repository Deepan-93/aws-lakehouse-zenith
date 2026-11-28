import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "S3_BUCKET"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

s3_bucket = args["S3_BUCKET"]
silver_table = "glue_catalog.zenith_silver.orders"
gold_table = "glue_catalog.zenith_gold.gold_daily_revenue"

# 1. Read Completed Orders from Silver Iceberg Table
silver_df = spark.table(silver_table).filter(F.col("order_status") == "COMPLETED")

# 2. Aggregate Daily Business KPIs by Date & Region
gold_df = (
    silver_df.groupBy("order_date", "region")
    .agg(
        F.count("order_id").alias("total_orders"),
        F.countDistinct("customer_id").alias("unique_customers"),
        F.round(F.sum("order_amount"), 2).alias("gross_revenue_usd"),
        F.round(F.avg("order_amount"), 2).alias("avg_order_value_usd"),
    )
    .withColumn("refreshed_at", F.current_timestamp())
)

gold_df.createOrReplaceTempView("daily_revenue_stage")

# 3. Create Gold Apache Iceberg Table if Not Exists
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {gold_table} (
        order_date DATE,
        region STRING,
        total_orders BIGINT,
        unique_customers BIGINT,
        gross_revenue_usd DECIMAL(14,2),
        avg_order_value_usd DECIMAL(12,2),
        refreshed_at TIMESTAMP
    )
    USING iceberg
    PARTITIONED BY (region, months(order_date))
    LOCATION 's3://{s3_bucket}/gold/daily_revenue/'
""")

# 4. Perform ACID MERGE (Upsert) into Gold Layer
spark.sql(f"""
    MERGE INTO {gold_table} AS target
    USING daily_revenue_stage AS source
    ON target.order_date = source.order_date AND target.region = source.region
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

job.commit()
