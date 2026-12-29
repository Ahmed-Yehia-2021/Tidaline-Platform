import hashlib
import os
import sys
from pathlib import Path

import psycopg2
from hdfs import InsecureClient

DATASET = "ports"
run_date = sys.argv[1]
client = InsecureClient("http://itvdelab:9870", user="itversity")
conn = psycopg2.connect(
    host="postgres", dbname="ingestion_metadata",
    user="postgres", password=os.environ["META_DB_PASSWORD"],
)

def set_status(cur, digest, status):
    cur.execute(
        "UPDATE ingestion_log SET status=%s, updated_at=now() "
        "WHERE dataset=%s AND sha256=%s",
        (status, DATASET, digest),
    )

source = Path("/home/batch/data") / sys.argv[2]
if not source.is_file():
    sys.exit(f"File not found: {source}")
files = [source]

for f in files:
    digest = hashlib.sha256(f.read_bytes()).hexdigest()
    target = f"/data/bronze/{DATASET}/ingest_date={run_date}/{f.name}"

    with conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO ingestion_log (dataset, sha256, file_name, hdfs_path, status) "
            "VALUES (%s, %s, %s, %s, 'STARTED') ON CONFLICT DO NOTHING",
            (DATASET, digest, f.name, target),
        )

    try:
        with conn, conn.cursor() as cur:
            cur.execute(
                "SELECT status, hdfs_path FROM ingestion_log "
                "WHERE dataset=%s AND sha256=%s FOR UPDATE",
                (DATASET, digest),
            )
            status, path = cur.fetchone()
            if status == "SUCCESS":
                print(f"Skipped {f.name}: already uploaded to {path}")
                continue
            client.upload(path, str(f), overwrite=True)
            set_status(cur, digest, "SUCCESS")
            print(f"Uploaded {f.name} to {path}")
    except Exception:
        with conn, conn.cursor() as cur:
            set_status(cur, digest, "FAILED")
        raise