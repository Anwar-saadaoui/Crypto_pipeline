import os
import time
from minio import Minio
from minio.error import S3Error
from dotenv import load_dotenv

load_dotenv()

def wait_for_minio(client: Minio, retries: int = 15, delay: int = 5):
    for i in range(retries):
        try:
            client.list_buckets()
            print("✅ MinIO is ready!")
            return True
        except Exception as e:
            print(f"⏳ Waiting for MinIO... attempt {i+1}/{retries} ({e})")
            time.sleep(delay)
    raise ConnectionError("❌ MinIO not reachable after retries")


def setup_minio():
    client = Minio(
        endpoint=os.getenv("MINIO_ENDPOINT", "localhost:9000"),
        access_key=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
        secret_key=os.getenv("MINIO_SECRET_KEY", "minioadmin123"),
        secure=os.getenv("MINIO_SECURE", "false").lower() == "true"
    )

    wait_for_minio(client)

    buckets = [
        os.getenv("BRONZE_BUCKET", "crypto-bronze"),
        os.getenv("SILVER_BUCKET", "crypto-silver"),
        os.getenv("GOLD_BUCKET",   "crypto-gold"),
    ]

    for bucket in buckets:
        try:
            if not client.bucket_exists(bucket):
                client.make_bucket(bucket)
                print(f"✅ Bucket created: {bucket}")
            else:
                print(f"ℹ️  Bucket already exists: {bucket}")
        except S3Error as e:
            print(f"❌ Error with bucket {bucket}: {e}")
            raise

    print("\n🎉 MinIO setup complete!")
    print("   Buckets : crypto-bronze | crypto-silver | crypto-gold")
    print("   Console : http://localhost:9001")
    print("   Login   : minioadmin / minioadmin123")


if __name__ == "__main__":
    setup_minio()