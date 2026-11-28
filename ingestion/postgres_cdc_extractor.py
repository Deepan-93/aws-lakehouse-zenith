import os
import io
import csv
import datetime
import boto3
import psycopg2
from psycopg2.extras import RealDictCursor

S3_BUCKET = os.getenv("S3_BUCKET", "aws-lakehouse-zenith-dev")
SSM_WATERMARK_PARAM = os.getenv("SSM_WATERMARK_PARAM", "/zenith/cdc/orders_last_updated")
AWS_REGION = os.getenv("AWS_REGION", "me-central-1")

s3 = boto3.client("s3", region_name=AWS_REGION)
ssm = boto3.client("ssm", region_name=AWS_REGION)


def get_last_watermark() -> str:
    """Retrieve the last processed updated_at timestamp from AWS SSM Parameter Store."""
    try:
        resp = ssm.get_parameter(Name=SSM_WATERMARK_PARAM)
        return resp["Parameter"]["Value"]
    except ssm.exceptions.ParameterNotFound:
        return "1970-01-01T00:00:00Z"


def update_watermark(new_ts: str) -> None:
    """Persist the new high-watermark timestamp in AWS SSM Parameter Store."""
    ssm.put_parameter(
        Name=SSM_WATERMARK_PARAM,
        Value=new_ts,
        Type="String",
        Overwrite=True,
    )


def extract_incremental_orders() -> None:
    """Extract incremental rows from PostgreSQL and upload as Hive-partitioned CSV to S3 Bronze."""
    last_watermark = get_last_watermark()

    conn = psycopg2.connect(
        host=os.environ["PG_HOST"],
        dbname=os.environ["PG_DB"],
        user=os.environ["PG_USER"],
        password=os.environ["PG_PASSWORD"],
        port=os.getenv("PG_PORT", "5432"),
    )

    query = """
        SELECT order_id, customer_id, region, order_status, order_amount, updated_at
        FROM orders
        WHERE updated_at > %s
        ORDER BY updated_at ASC
        LIMIT 50000;
    """

    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(query, (last_watermark,))
            rows = cur.fetchall()
    finally:
        conn.close()

    if not rows:
        print(f"No new records found since {last_watermark}")
        return

    # Buffer CSV in memory (avoids local disk limits in Lambda/containers)
    csv_buffer = io.StringIO()
    writer = csv.DictWriter(csv_buffer, fieldnames=rows[0].keys())
    writer.writeheader()
    writer.writerows(rows)

    now_utc = datetime.datetime.now(datetime.timezone.utc)
    ingest_date = now_utc.strftime("%Y-%m-%d")
    batch_ts = now_utc.strftime("%Y%m%dT%H%M%SZ")
    s3_key = f"bronze/orders/ingest_date={ingest_date}/orders_{batch_ts}.csv"

    s3.put_object(
        Bucket=S3_BUCKET,
        Key=s3_key,
        Body=csv_buffer.getvalue(),
        ServerSideEncryption="AES256",
    )

    max_updated_at = str(rows[-1]["updated_at"])
    update_watermark(max_updated_at)
    print(f"Uploaded {len(rows)} records to s3://{S3_BUCKET}/{s3_key}. New watermark: {max_updated_at}")


if __name__ == "__main__":
    extract_incremental_orders()
