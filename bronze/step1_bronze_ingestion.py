import os
import json
import requests
import logging
from datetime import datetime, timezone
from minio import Minio
from minio.error import S3Error
from io import BytesIO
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


def fetch_coingecko_data(api_key: str, vs_currency: str = "usd", per_page: int = 250) -> list:
    base_url = os.getenv("COINGECKO_BASE_URL", "https://api.coingecko.com/api/v3")
    url = f"{base_url}/coins/markets"

    headers = {
        "accept": "application/json",
        "x-cg-demo-api-key": api_key
    }

    params = {
        "vs_currency": vs_currency,
        "order": "market_cap_desc",
        "per_page": per_page,
        "page": 1,
        "sparkline": False,
        "price_change_percentage": "24h"
    }

    all_data = []
    page = 1
    max_pages = 4  # 250 * 4 = 1000 cryptos max

    while page <= max_pages:
        params["page"] = page
        try:
            logger.info(f"Fetching CoinGecko page {page}...")
            response = requests.get(url, headers=headers, params=params, timeout=30)
            response.raise_for_status()
            data = response.json()

            if not data:
                logger.info(f"No more data at page {page}. Stopping.")
                break

            all_data.extend(data)
            logger.info(f"Page {page}: fetched {len(data)} coins (total: {len(all_data)})")
            page += 1

        except requests.exceptions.Timeout:
            logger.error(f"Timeout on page {page}. Retrying once...")
            try:
                response = requests.get(url, headers=headers, params=params, timeout=60)
                response.raise_for_status()
                data = response.json()
                if data:
                    all_data.extend(data)
                page += 1
            except Exception as retry_err:
                logger.error(f"Retry failed: {retry_err}")
                break

        except requests.exceptions.HTTPError as http_err:
            if response.status_code == 429:
                logger.warning("Rate limit hit. Waiting 60s...")
                import time
                time.sleep(60)
                continue
            logger.error(f"HTTP error: {http_err}")
            break

        except requests.exceptions.RequestException as req_err:
            logger.error(f"Request error: {req_err}")
            break

    return all_data


def store_bronze(data: list, client: Minio, bucket: str) -> str:
    now = datetime.now(timezone.utc)
    year = now.strftime("%Y")
    month = now.strftime("%m")
    day = now.strftime("%d")
    timestamp = now.strftime("%Y%m%d_%H%M%S")

    payload = {
        "ingestion_timestamp": now.isoformat(),
        "source": "coingecko_markets",
        "record_count": len(data),
        "data": data
    }

    json_bytes = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
    object_name = f"{year}/{month}/{day}/raw_{timestamp}.json"

    try:
        client.put_object(
            bucket_name=bucket,
            object_name=object_name,
            data=BytesIO(json_bytes),
            length=len(json_bytes),
            content_type="application/json"
        )
        logger.info(f"✅ Bronze stored: {bucket}/{object_name} ({len(json_bytes)} bytes)")
        return f"{bucket}/{object_name}"
    except S3Error as e:
        logger.error(f"❌ MinIO upload error: {e}")
        raise


def run_bronze_ingestion():
    api_key = os.getenv("COINGECKO_API_KEY")
    if not api_key:
        raise ValueError("COINGECKO_API_KEY not set in environment")

    bucket = os.getenv("BRONZE_BUCKET", "crypto-bronze")

    logger.info("=== BRONZE INGESTION STARTED ===")
    client = get_minio_client()

    # Ensure bucket exists
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
        logger.info(f"Created bucket: {bucket}")

    data = fetch_coingecko_data(api_key)

    if not data:
        raise ValueError("No data fetched from CoinGecko API")

    path = store_bronze(data, client, bucket)
    logger.info(f"=== BRONZE INGESTION COMPLETE: {len(data)} records at {path} ===")
    return path


if __name__ == "__main__":
    run_bronze_ingestion()