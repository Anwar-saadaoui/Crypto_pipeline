import os
import logging
import pandas as pd
import pyarrow.parquet as pq
from io import BytesIO
from datetime import datetime, timezone
from minio import Minio
from dotenv import load_dotenv
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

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


def get_snowflake_connection():
    return snowflake.connector.connect(
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        database=os.getenv("SNOWFLAKE_DATABASE", "CRYPTO_DW"),
        schema=os.getenv("SNOWFLAKE_SCHEMA", "CRYPTO_SCHEMA"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        role=os.getenv("SNOWFLAKE_ROLE", "SYSADMIN")
    )


def read_gold_table(client: Minio, bucket: str, table_name: str) -> pd.DataFrame:
    now = datetime.now(timezone.utc)
    prefix = f"{now.strftime('%Y/%m/%d')}/{table_name}.parquet"
    objects = list(client.list_objects(bucket, prefix=prefix, recursive=True))

    if not objects:
        # fallback to any date
        all_objects = list(client.list_objects(bucket, recursive=True))
        objects = [o for o in all_objects if table_name in o.object_name]

    if not objects:
        raise FileNotFoundError(f"Gold table not found: {table_name}")

    latest = sorted(objects, key=lambda o: o.last_modified, reverse=True)[0]
    logger.info(f"Reading gold: {latest.object_name}")

    response = client.get_object(bucket, latest.object_name)
    buffer = BytesIO(response.read())
    return pd.read_parquet(buffer)


def prepare_df_for_snowflake(df: pd.DataFrame) -> pd.DataFrame:
    """Uppercase columns and convert timezone-aware timestamps."""
    df = df.copy()
    df.columns = [c.upper() for c in df.columns]

    for col in df.select_dtypes(include=["datetimetz"]).columns:
        df[col] = df[col].dt.tz_convert("UTC").dt.tz_localize(None)

    for col in df.select_dtypes(include=["datetime64[ns]"]).columns:
        df[col] = df[col].astype(str)

    # Handle pandas Int64 (nullable) -> regular int
    for col in df.columns:
        if str(df[col].dtype) == "Int64":
            df[col] = df[col].astype(float).astype("Int64").astype(float)

    return df


def load_table_to_snowflake(conn, df: pd.DataFrame, table_name: str, overwrite: bool = False):
    df_sf = prepare_df_for_snowflake(df)

    if overwrite:
        cur = conn.cursor()
        cur.execute(f"TRUNCATE TABLE IF EXISTS {table_name}")
        cur.close()
        logger.info(f"Truncated {table_name}")

    success, nchunks, nrows, _ = write_pandas(
        conn=conn,
        df=df_sf,
        table_name=table_name,
        database=os.getenv("SNOWFLAKE_DATABASE", "CRYPTO_DW"),
        schema=os.getenv("SNOWFLAKE_SCHEMA", "CRYPTO_SCHEMA"),
        overwrite=False,
        auto_create_table=False,
        quote_identifiers=False
    )

    if success:
        logger.info(f"✅ Loaded {nrows} rows into {table_name} ({nchunks} chunks)")
    else:
        raise RuntimeError(f"Failed to load {table_name}")


def validate_counts(conn):
    tables = [
        "DIM_DATE", "DIM_TIME", "DIM_CRYPTOCURRENCY", "FACT_MARKET_SNAPSHOT"
    ]
    cur = conn.cursor()
    logger.info("=== SNOWFLAKE VALIDATION ===")
    for t in tables:
        cur.execute(f"SELECT COUNT(*) FROM {t}")
        count = cur.fetchone()[0]
        logger.info(f"  {t}: {count} rows")
    cur.close()


def run_snowflake_load(gold_tables: dict = None):
    logger.info("=== SNOWFLAKE LOAD STARTED ===")
    client = get_minio_client()
    gold_bucket = os.getenv("GOLD_BUCKET", "crypto-gold")

    if gold_tables is None:
        gold_tables = {
            "dim_date": read_gold_table(client, gold_bucket, "dim_date"),
            "dim_time": read_gold_table(client, gold_bucket, "dim_time"),
            "dim_cryptocurrency": read_gold_table(client, gold_bucket, "dim_cryptocurrency"),
            "fact_market_snapshot": read_gold_table(client, gold_bucket, "fact_market_snapshot"),
        }

    conn = get_snowflake_connection()
    try:
        # Load dims first, then fact (FK dependency order)
        load_table_to_snowflake(conn, gold_tables["dim_date"], "DIM_DATE", overwrite=True)
        load_table_to_snowflake(conn, gold_tables["dim_time"], "DIM_TIME", overwrite=True)
        load_table_to_snowflake(conn, gold_tables["dim_cryptocurrency"], "DIM_CRYPTOCURRENCY", overwrite=True)
        load_table_to_snowflake(conn, gold_tables["fact_market_snapshot"], "FACT_MARKET_SNAPSHOT", overwrite=True)

        validate_counts(conn)
    finally:
        conn.close()

    logger.info("=== SNOWFLAKE LOAD COMPLETE ===")


if __name__ == "__main__":
    run_snowflake_load()