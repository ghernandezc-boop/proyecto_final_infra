import io
import json
from datetime import datetime, timezone
import boto3
import pandas as pd
from confluent_kafka import Consumer

BUCKET_NAME = "datalake-historico"
BATCH_SIZE = 500

def get_s3_client():
    s3 = boto3.client(
        "s3",
        endpoint_url="http://localhost:4566",
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="us-east-1"
    )
    existing = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    if BUCKET_NAME not in existing:
        s3.create_bucket(Bucket=BUCKET_NAME)
    return s3

def flush_to_parquet(s3, buffer: list):
    if not buffer:
        return
    df = pd.DataFrame(buffer)
    parquet_buf = io.BytesIO()
    df.to_parquet(parquet_buf, engine="pyarrow", compression="snappy", index=False)
    parquet_buf.seek(0)

    now = datetime.now(timezone.utc)
    key = f"year={now.year}/month={now.month:02d}/day={now.day:02d}/batch_{now.strftime('%H%M%S_%f')}.parquet"
    s3.put_object(Bucket=BUCKET_NAME, Key=key, Body=parquet_buf.getvalue())
    print(f"[DATALAKE S3] Guardado lote de {len(buffer)} registros -> s3://{BUCKET_NAME}/{key}")

def main():
    s3 = get_s3_client()
    consumer = Consumer({
        "bootstrap.servers": "localhost:9092",
        "group.id": "grupo-datalake-parquet",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False
    })
    consumer.subscribe(["telemetria-raw"])
    buffer = []

    print("[DATALAKE WRITER] Archivando micro-lotes Parquet en S3...")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                if buffer:
                    flush_to_parquet(s3, buffer)
                    buffer.clear()
                    consumer.commit(asynchronous=False)
                continue
            if msg.error():
                continue

            try:
                buffer.append(json.loads(msg.value().decode("utf-8")))
            except Exception:
                continue

            if len(buffer) >= BATCH_SIZE:
                flush_to_parquet(s3, buffer)
                buffer.clear()
                consumer.commit(asynchronous=False)
    except KeyboardInterrupt:
        if buffer:
            flush_to_parquet(s3, buffer)
            consumer.commit(asynchronous=False)
        print("\n[DATALAKE WRITER] Detenido.")
    finally:
        consumer.close()

if __name__ == "__main__":
    main()