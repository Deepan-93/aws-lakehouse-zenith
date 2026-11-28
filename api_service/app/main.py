import os
import time
from typing import List
import boto3
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

app = FastAPI(
    title="AWS Lakehouse Zenith - Analytics API",
    description="REST API serving curated Gold metrics from Amazon Athena & Apache Iceberg.",
    version="1.0.0",
)

ATHENA_DB = os.getenv("ATHENA_DB", "zenith_gold")
ATHENA_OUTPUT = os.getenv("ATHENA_OUTPUT", "s3://aws-lakehouse-zenith-datalake-prod/athena-results/")
AWS_REGION = os.getenv("AWS_REGION", "me-central-1")

athena_client = boto3.client("athena", region_name=AWS_REGION)


class DailyRevenueMetric(BaseModel):
    order_date: str
    region: str
    total_orders: int
    unique_customers: int
    gross_revenue_usd: float
    avg_order_value_usd: float


class AnalyticsResponse(BaseModel):
    query_engine: str = "Amazon Athena"
    data_scanned_kb: float
    execution_time_ms: int
    results: List[DailyRevenueMetric]


def run_athena_query(sql: str) -> dict:
    start = athena_client.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": ATHENA_DB},
        ResultConfiguration={"OutputLocation": ATHENA_OUTPUT},
    )
    query_id = start["QueryExecutionId"]

    while True:
        status_resp = athena_client.get_query_execution(QueryExecutionId=query_id)
        state = status_resp["QueryExecution"]["Status"]["State"]
        if state in ["SUCCEEDED", "FAILED", "CANCELLED"]:
            break
        time.sleep(0.5)

    if state != "SUCCEEDED":
        reason = status_resp["QueryExecution"]["Status"].get("StateChangeReason", "Unknown error")
        raise HTTPException(status_code=500, detail=f"Athena query failed: {reason}")

    stats = status_resp["QueryExecution"]["Statistics"]
    results = athena_client.get_query_results(QueryExecutionId=query_id)
    return {"stats": stats, "rows": results["ResultSet"]["Rows"]}


@app.get("/health")
def health_check():
    return {"status": "healthy", "service": "aws-lakehouse-zenith-api", "region": AWS_REGION}


@app.get("/api/v1/metrics/daily-revenue", response_model=AnalyticsResponse)
def get_daily_revenue(
    start_date: str = Query(..., example="2026-11-01"),
    region: str = Query("GCC", example="GCC"),
):
    # Partition pruning on region and order_date minimizes Athena scan cost
    query = f"""
        SELECT
            CAST(order_date AS VARCHAR) AS order_date,
            region,
            total_orders,
            unique_customers,
            gross_revenue_usd,
            avg_order_value_usd
        FROM gold_daily_revenue
        WHERE region = '{region.upper()}'
          AND order_date >= DATE '{start_date}'
        ORDER BY order_date DESC
        LIMIT 30
    """
    output = run_athena_query(query)
    rows = output["rows"][1:]  # Skip header row

    metrics = [
        DailyRevenueMetric(
            order_date=r["Data"][0]["VarCharValue"],
            region=r["Data"][1]["VarCharValue"],
            total_orders=int(r["Data"][2]["VarCharValue"]),
            unique_customers=int(r["Data"][3]["VarCharValue"]),
            gross_revenue_usd=float(r["Data"][4]["VarCharValue"]),
            avg_order_value_usd=float(r["Data"][5]["VarCharValue"]),
        )
        for r in rows
    ]

    return AnalyticsResponse(
        data_scanned_kb=round(output["stats"].get("DataScannedInBytes", 0) / 1024, 2),
        execution_time_ms=output["stats"].get("EngineExecutionTimeInMillis", 0),
        results=metrics,
    )
