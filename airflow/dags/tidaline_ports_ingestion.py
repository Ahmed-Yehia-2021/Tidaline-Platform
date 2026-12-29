import re
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import dag, task
from docker.types import Mount
from hdfs import InsecureClient
import docker
from airflow.sdk import get_current_context

@dag(
    dag_id="tidaline_ports_ingestion",
    description="Monthly ingestion of the NGA World Port Index",
    schedule="@monthly",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["tidaline", "batch", "ports"],
)
def tidaline_ports_ingestion():

    ingest_ports = DockerOperator(
        task_id="download_ports",
        image="tidaline-batch:latest",
        command="python /app/ports.py --output-directory /app/data/ports",
        docker_url="unix:///var/run/docker.sock",
        network_mode="tidaline-case-study-network",
        dns=["8.8.8.8", "1.1.1.1"],
        mounts=[
            Mount(
                source="tidaline-batch-data",
                target="/app/data",
                type="volume",
                no_copy=True,
            )
        ],
        mount_tmp_dir=False,
        auto_remove="success",
        do_xcom_push=True,
        execution_timeout=timedelta(hours=1),
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    @task(retries=3)
    def sftp_to_hdfs(last_line: str):
        match = re.search(r"ports/[^\s/]+\.csv", last_line)
        if not match:
            raise ValueError(f"No CSV path in XCom: {last_line!r}")

        run_date = get_current_context()["dag_run"].run_after.strftime("%Y-%m-%d")
        code, output = docker.from_env().containers.get("sftp").exec_run(
            ["/opt/venv/bin/python", "/scripts/upload_hdfs.py", run_date, match.group()]
        )
        print(output.decode())
        if code != 0:
            raise RuntimeError("Upload to HDFS failed")

    sftp_to_hdfs(ingest_ports.output)


tidaline_ports_ingestion()