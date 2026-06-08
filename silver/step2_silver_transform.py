import os
import json
import logging
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime, timezone
from io import BytesIO
from minio import Minio
from minio.error import S3Error
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)


def get_minio_client():
    return Minio(
        endpoint=os.getenv("MINIO_ENDPOINT", "localhost:9000"),
        access_key=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
        secret_key=os.getenv("MINIO_SECRET_KEY", "minioadmin123"),
        secure=os.getenv("MINIO_SECURE", "false").lower() == "true"
    )


def get_latest_bronze_object(client: Minio, bucket: str) -> str:
    now = datetime.now(timezone.utc)
    prefix = f"{now.strftime('%Y/%m/%d')}/"
    objects = list(client.list_objects(bucket, prefix=prefix, recursive=True))

    if not objects:
        # fallback: list all
        objects = list(client.list_objects(bucket, recursive=True))

    if not objects:
        raise FileNotFoundError("No bronze files found in MinIO")

    latest = sorted(objects, key=lambda o: o.last_modified, reverse=True)[0]
    logger.info(f"Latest bronze file: {latest.object_name}")
    return latest.object_name


def read_bronze_json(client: Minio, bucket: str, object_name: str) -> list:
    response = client.get_object(bucket, object_name)
    raw_bytes = response.read()
    payload = json.loads(raw_bytes.decode("utf-8"))
    return payload["data"]


def clean_and_normalize(data: list) -> pd.DataFrame:
    df = pd.DataFrame(data)

    # Columns we care about
    columns_map = {
        "id": "coin_id",
        "symbol": "symbol",
        "name": "name",
        "current_price": "current_price_usd",
        "market_cap": "market_cap",
        "market_cap_rank": "market_cap_rank",
        "total_volume": "total_volume_24h",
        "high_24h": "price_high_24h",
        "low_24h": "price_low_24h",
        "price_change_24h": "price_change_24h",
        "price_change_percentage_24h": "price_change_pct_24h",
        "last_updated": "last_updated_at",
        "image": "image_url"
    }

    # Keep only available columns
    available = {k: v for k, v in columns_map.items() if k in df.columns}
    df = df[list(available.keys())].rename(columns=available)

    # Type coercion
    numeric_cols = [
        "current_price_usd", "market_cap", "total_volume_24h",
        "price_high_24h", "price_low_24h",
        "price_change_24h", "price_change_pct_24h"
    ]
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    if "market_cap_rank" in df.columns:
        df["market_cap_rank"] = pd.to_numeric(df["market_cap_rank"], errors="coerce").astype("Int64")

    if "last_updated_at" in df.columns:
        df["last_updated_at"] = pd.to_datetime(df["last_updated_at"], utc=True, errors="coerce")

    # snake_case string columns
    if "coin_id" in df.columns:
        df["coin_id"] = df["coin_id"].str.lower().str.strip()
    if "symbol" in df.columns:
        df["symbol"] = df["symbol"].str.upper().str.strip()
    if "name" in df.columns:
        df["name"] = df["name"].str.strip()

    # Drop rows where core metrics are null
    df = df.dropna(subset=["coin_id", "current_price_usd"])

    # Add ingestion timestamp
    df["ingestion_timestamp"] = datetime.now(timezone.utc)

    # Deduplicate
    df = df.drop_duplicates(subset=["coin_id"])

    df = df.reset_index(drop=True)
    logger.info(f"Silver DataFrame: {len(df)} rows, {len(df.columns)} columns")
    return df


def store_silver(df: pd.DataFrame, client: Minio, bucket: str) -> str:
    now = datetime.now(timezone.utc)
    timestamp = now.strftime("%Y%m%d_%H%M%S")
    object_name = f"{now.strftime('%Y/%m/%d')}/silver_{timestamp}.parquet"

    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)

    table = pa.Table.from_pandas(df)
    buffer = BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    buffer.seek(0)
    parquet_bytes = buffer.getvalue()

    client.put_object(
        bucket_name=bucket,
        object_name=object_name,
        data=BytesIO(parquet_bytes),
        length=len(parquet_bytes),
        content_type="application/octet-stream"
    )
    logger.info(f"✅ Silver stored: {bucket}/{object_name}")
    return f"{bucket}/{object_name}"


def run_silver_transform(bronze_object_name: str = None):
    logger.info("=== SILVER TRANSFORM STARTED ===")
    client = get_minio_client()

    bronze_bucket = os.getenv("BRONZE_BUCKET", "crypto-bronze")
    silver_bucket = os.getenv("SILVER_BUCKET", "crypto-silver")

    if not bronze_object_name:
        bronze_object_name = get_latest_bronze_object(client, bronze_bucket)

    data = read_bronze_json(client, bronze_bucket, bronze_object_name)
    df = clean_and_normalize(data)
    path = store_silver(df, client, silver_bucket)

    logger.info(f"=== SILVER TRANSFORM COMPLETE: {len(df)} records at {path} ===")
    return path, df


if __name__ == "__main__":
    run_silver_transform()