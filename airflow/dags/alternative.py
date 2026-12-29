# import hashlib
# import re
# from datetime import timedelta
# from pathlib import Path
# from tempfile import TemporaryDirectory

# import pendulum
# from airflow.providers.apache.hdfs.hooks.webhdfs import WebHDFSHook
# from airflow.providers.docker.operators.docker import DockerOperator
# from airflow.providers.postgres.hooks.postgres import PostgresHook
# from airflow.providers.sftp.hooks.sftp import SFTPHook
# from airflow.sdk import dag, get_current_context, task
# from docker.types import Mount


# @dag(
#     dag_id="tidaline_ports_ingestion",
#     description="Monthly ingestion of the NGA World Port Index",
#     schedule="@monthly",
#     start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
#     catchup=False,
#     max_active_runs=1, 
#     tags=["tidaline", "batch", "ports"],
# )
# def tidaline_ports_ingestion():

#     ingest_ports = DockerOperator(
#         task_id="download_ports",
#         image="tidaline-batch:latest",
#         command="python /app/ports.py --output-directory /app/data/ports",
#         docker_url="unix:///var/run/docker.sock",
#         network_mode="tidaline-case-study-network",
#         dns=["8.8.8.8", "1.1.1.1"],
#         mounts=[Mount(source="tidaline-batch-data", target="/app/data",
#                       type="volume", no_copy=True)],
#         mount_tmp_dir=False,
#         auto_remove="success",
#         do_xcom_push=True,
#         execution_timeout=timedelta(hours=1),
#         retries=3,
#         retry_delay=timedelta(minutes=5),
#     )

#     @task(retries=3, retry_delay=timedelta(minutes=5))
#     def sftp_to_hdfs(last_line: str):
#         match = re.search(r"ports/[^\s/]+\.csv", last_line)
#         if not match:
#             raise ValueError(f"No CSV path in XCom: {last_line!r}")

#         name = Path(match.group()).name
#         run_date = get_current_context()["dag_run"].run_after.strftime("%Y-%m-%d")
#         db = PostgresHook(postgres_conn_id="ingestion_db")

#         with TemporaryDirectory() as tmp:
#             local = Path(tmp) / name
#             SFTPHook(ssh_conn_id="sftp_batch").retrieve_file(
#                 f"data/{match.group()}", str(local)
#             )
#             digest = hashlib.sha256(local.read_bytes()).hexdigest()
#             key = ("ports", digest)

#             db.run(
#                 "INSERT INTO ingestion_log (dataset, sha256, file_name, hdfs_path, status) "
#                 "VALUES (%s, %s, %s, %s, 'STARTED') ON CONFLICT DO NOTHING",
#                 parameters=(*key, name, f"/data/bronze/ports/ingest_date={run_date}/{name}"),
#             )
#             status, path = db.get_first(
#                 "SELECT status, hdfs_path FROM ingestion_log "
#                 "WHERE dataset=%s AND sha256=%s",
#                 parameters=key,
#             )
#             if status == "SUCCESS":
#                 print(f"Skipped {name}: already uploaded to {path}")
#                 return

#             update = ("UPDATE ingestion_log SET status=%s, updated_at=now() "
#                       "WHERE dataset=%s AND sha256=%s")
#             try:
#                 WebHDFSHook(webhdfs_conn_id="webhdfs_default").load_file(
#                     str(local), path, overwrite=True
#                 )
#             except Exception:
#                 db.run(update, parameters=("FAILED", *key))
#                 raise
#             db.run(update, parameters=("SUCCESS", *key))
#             print(f"Uploaded {name} to {path}")

#     sftp_to_hdfs(ingest_ports.output)


# tidaline_ports_ingestion()