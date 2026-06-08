import os
import logging
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import hashlib
from datetime import datetime, timezone
from io import BytesIO
from minio import Minio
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


def get_latest_silver(client: Minio, bucket: str) -> pd.DataFrame:
    objects = list(client.list_objects(bucket, recursive=True))
    if not objects:
        raise FileNotFoundError("No silver files found")

    latest = sorted(objects, key=lambda o: o.last_modified, reverse=True)[0]
    logger.info(f"Reading silver: {latest.object_name}")

    response = client.get_object(bucket, latest.object_name)
    buffer = BytesIO(response.read())
    return pd.read_parquet(buffer)


def build_dim_date(df: pd.DataFrame) -> pd.DataFrame:
    timestamps = pd.concat([
        df["ingestion_timestamp"],
        df["last_updated_at"] if "last_updated_at" in df.columns else pd.Series(dtype="datetime64[ns, UTC]")
    ]).dropna().unique()

    dates = pd.to_datetime(timestamps).normalize().unique()

    records = []
    for d in sorted(dates):
        date_key = int(d.strftime("%Y%m%d"))
        records.append({
            "date_key": date_key,
            "full_date": d.date(),
            "year": d.year,
            "month": d.month,
            "day": d.day,
            "week_of_year": d.isocalendar()[1],
            "day_of_week": d.weekday(),
            "quarter": (d.month - 1) // 3 + 1,
            "month_name": d.strftime("%B"),
            "day_name": d.strftime("%A")
        })

    dim_date = pd.DataFrame(records).drop_duplicates(subset=["date_key"])
    logger.info(f"dim_date: {len(dim_date)} rows")
    return dim_date


def build_dim_time(df: pd.DataFrame) -> pd.DataFrame:
    timestamps = df["ingestion_timestamp"].dropna().unique()
    times = pd.to_datetime(timestamps)

    records = []
    for t in times:
        time_key = int(t.strftime("%H%M%S"))
        hour = t.hour
        if 5 <= hour < 12:
            tod = "Morning"
        elif 12 <= hour < 17:
            tod = "Afternoon"
        elif 17 <= hour < 21:
            tod = "Evening"
        else:
            tod = "Night"

        records.append({
            "time_key": time_key,
            "hour": hour,
            "minute": t.minute,
            "second": t.second,
            "time_of_day": tod
        })

    dim_time = pd.DataFrame(records).drop_duplicates(subset=["time_key"])
    logger.info(f"dim_time: {len(dim_time)} rows")
    return dim_time


def build_dim_cryptocurrency(df: pd.DataFrame) -> pd.DataFrame:
    cols = ["coin_id", "name", "symbol"]
    if "market_cap_rank" in df.columns:
        cols.append("market_cap_rank")
    if "image_url" in df.columns:
        cols.append("image_url")

    dim_crypto = df[cols].drop_duplicates(subset=["coin_id"]).copy()

    # Generate a stable surrogate key
    dim_crypto["crypto_key"] = dim_crypto["coin_id"].apply(
        lambda x: hashlib.md5(x.encode()).hexdigest()[:12].upper()
    )

    dim_crypto = dim_crypto.reset_index(drop=True)
    logger.info(f"dim_cryptocurrency: {len(dim_crypto)} rows")
    return dim_crypto


def build_fact_market_snapshot(df: pd.DataFrame, dim_crypto: pd.DataFrame, dim_date: pd.DataFrame, dim_time: pd.DataFrame) -> pd.DataFrame:
    fact = df.copy()

    # Merge crypto_key
    fact = fact.merge(
        dim_crypto[["coin_id", "crypto_key"]],
        on="coin_id",
        how="left"
    )

    # Build date_key and time_key from ingestion_timestamp
    fact["ingestion_timestamp"] = pd.to_datetime(fact["ingestion_timestamp"], utc=True)
    fact["date_key"] = fact["ingestion_timestamp"].dt.strftime("%Y%m%d").astype(int)
    fact["time_key"] = fact["ingestion_timestamp"].dt.strftime("%H%M%S").astype(int)

    # Select fact columns
    metric_cols = [
        "current_price_usd", "price_high_24h", "price_low_24h",
        "price_change_24h", "price_change_pct_24h",
        "total_volume_24h", "market_cap"
    ]
    available_metrics = [c for c in metric_cols if c in fact.columns]

    fact_final = fact[["crypto_key", "date_key", "time_key", "ingestion_timestamp"] + available_metrics].copy()

    # Referential integrity check
    valid_crypto_keys = set(dim_crypto["crypto_key"])
    valid_date_keys = set(dim_date["date_key"])
    valid_time_keys = set(dim_time["time_key"])

    before = len(fact_final)
    fact_final = fact_final[
        fact_final["crypto_key"].isin(valid_crypto_keys) &
        fact_final["date_key"].isin(valid_date_keys) &
        fact_final["time_key"].isin(valid_time_keys)
    ]
    after = len(fact_final)

    if before != after:
        logger.warning(f"⚠️  Referential integrity: dropped {before - after} unresolved FK rows")

    # Surrogate PK
    fact_final = fact_final.reset_index(drop=True)
    fact_final.insert(0, "snapshot_id", fact_final.index + 1)

    logger.info(f"fact_market_snapshot: {len(fact_final)} rows")
    return fact_final


def store_gold_table(df: pd.DataFrame, client: Minio, bucket: str, table_name: str) -> str:
    now = datetime.now(timezone.utc)
    object_name = f"{now.strftime('%Y/%m/%d')}/{table_name}.parquet"

    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)

    table = pa.Table.from_pandas(df)
    buffer = BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    buffer.seek(0)
    data = buffer.getvalue()

    client.put_object(
        bucket_name=bucket,
        object_name=object_name,
        data=BytesIO(data),
        length=len(data),
        content_type="application/octet-stream"
    )
    logger.info(f"✅ Gold stored: {bucket}/{object_name}")
    return f"{bucket}/{object_name}"


def run_gold_dimensional(silver_df: pd.DataFrame = None):
    logger.info("=== GOLD DIMENSIONAL MODEL STARTED ===")
    client = get_minio_client()

    silver_bucket = os.getenv("SILVER_BUCKET", "crypto-silver")
    gold_bucket = os.getenv("GOLD_BUCKET", "crypto-gold")

    if silver_df is None:
        silver_df = get_latest_silver(client, silver_bucket)

    dim_date = build_dim_date(silver_df)
    dim_time = build_dim_time(silver_df)
    dim_crypto = build_dim_cryptocurrency(silver_df)
    fact = build_fact_market_snapshot(silver_df, dim_crypto, dim_date, dim_time)

    store_gold_table(dim_date, client, gold_bucket, "dim_date")
    store_gold_table(dim_time, client, gold_bucket, "dim_time")
    store_gold_table(dim_crypto, client, gold_bucket, "dim_cryptocurrency")
    store_gold_table(fact, client, gold_bucket, "fact_market_snapshot")

    logger.info("=== GOLD DIMENSIONAL MODEL COMPLETE ===")
    return {
        "dim_date": dim_date,
        "dim_time": dim_time,
        "dim_cryptocurrency": dim_crypto,
        "fact_market_snapshot": fact
    }


if __name__ == "__main__":
    run_gold_dimensional()