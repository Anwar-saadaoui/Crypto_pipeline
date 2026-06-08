import os
import time
from dotenv import load_dotenv
import snowflake.connector

load_dotenv()

SQL_STATEMENTS = [
    "USE ROLE SYSADMIN",

    """CREATE WAREHOUSE IF NOT EXISTS COMPUTE_WH
        WITH WAREHOUSE_SIZE = 'X-SMALL'
        AUTO_SUSPEND = 60
        AUTO_RESUME = TRUE
        INITIALLY_SUSPENDED = FALSE""",

    "USE WAREHOUSE COMPUTE_WH",
    "CREATE DATABASE IF NOT EXISTS CRYPTO_DW",
    "USE DATABASE CRYPTO_DW",
    "CREATE SCHEMA IF NOT EXISTS CRYPTO_SCHEMA",
    "USE SCHEMA CRYPTO_SCHEMA",

    """CREATE TABLE IF NOT EXISTS DIM_DATE (
        DATE_KEY        INTEGER         NOT NULL PRIMARY KEY,
        FULL_DATE       DATE,
        YEAR            INTEGER,
        MONTH           INTEGER,
        DAY             INTEGER,
        WEEK_OF_YEAR    INTEGER,
        DAY_OF_WEEK     INTEGER,
        QUARTER         INTEGER,
        MONTH_NAME      VARCHAR(20),
        DAY_NAME        VARCHAR(20)
    )""",

    """CREATE TABLE IF NOT EXISTS DIM_TIME (
        TIME_KEY        INTEGER         NOT NULL PRIMARY KEY,
        HOUR            INTEGER,
        MINUTE          INTEGER,
        SECOND          INTEGER,
        TIME_OF_DAY     VARCHAR(20)
    )""",

    """CREATE TABLE IF NOT EXISTS DIM_CRYPTOCURRENCY (
        CRYPTO_KEY      VARCHAR(12)     NOT NULL PRIMARY KEY,
        COIN_ID         VARCHAR(100),
        NAME            VARCHAR(200),
        SYMBOL          VARCHAR(20),
        MARKET_CAP_RANK INTEGER,
        IMAGE_URL       VARCHAR(500)
    )""",

    """CREATE TABLE IF NOT EXISTS FACT_MARKET_SNAPSHOT (
        SNAPSHOT_ID             BIGINT          NOT NULL PRIMARY KEY,
        CRYPTO_KEY              VARCHAR(12)     NOT NULL REFERENCES DIM_CRYPTOCURRENCY(CRYPTO_KEY),
        DATE_KEY                INTEGER         NOT NULL REFERENCES DIM_DATE(DATE_KEY),
        TIME_KEY                INTEGER         NOT NULL REFERENCES DIM_TIME(TIME_KEY),
        INGESTION_TIMESTAMP     TIMESTAMP_TZ,
        CURRENT_PRICE_USD       FLOAT,
        PRICE_HIGH_24H          FLOAT,
        PRICE_LOW_24H           FLOAT,
        PRICE_CHANGE_24H        FLOAT,
        PRICE_CHANGE_PCT_24H    FLOAT,
        TOTAL_VOLUME_24H        FLOAT,
        MARKET_CAP              FLOAT
    )"""
]


def run_snowflake_setup():
    print("=== SNOWFLAKE SETUP STARTED ===")

    # Retry loop in case of transient network issues
    conn = None
    for attempt in range(5):
        try:
            conn = snowflake.connector.connect(
                account=os.getenv("SNOWFLAKE_ACCOUNT"),
                user=os.getenv("SNOWFLAKE_USER"),
                password=os.getenv("SNOWFLAKE_PASSWORD"),
                role=os.getenv("SNOWFLAKE_ROLE", "SYSADMIN")
            )
            print("✅ Connected to Snowflake!")
            break
        except Exception as e:
            print(f"⏳ Snowflake connection attempt {attempt+1}/5 failed: {e}")
            time.sleep(10)

    if not conn:
        raise ConnectionError("❌ Could not connect to Snowflake after 5 attempts")

    cur = conn.cursor()

    for sql in SQL_STATEMENTS:
        sql_clean = sql.strip()
        if not sql_clean:
            continue
        try:
            cur.execute(sql_clean)
            short = sql_clean[:70].replace("\n", " ")
            print(f"✅ {short}...")
        except Exception as e:
            print(f"❌ Failed on: {sql_clean[:70]}")
            print(f"   Error: {e}")
            raise

    print("\n=== VERIFYING TABLES ===")
    cur.execute("SHOW TABLES IN SCHEMA CRYPTO_DW.CRYPTO_SCHEMA")
    tables = cur.fetchall()
    for t in tables:
        print(f"  ✅ {t[1]}")

    cur.close()
    conn.close()
    print("\n🎉 Snowflake setup complete!")


if __name__ == "__main__":
    run_snowflake_setup()