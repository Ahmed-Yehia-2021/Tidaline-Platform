from datetime import timedelta

import pendulum
from airflow.sdk import dag
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount


@dag(
    dag_id="tidaline_ports_ingestion",
    description="Monthly ingestion of the NGA World Port Index",
    schedule="@monthly",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["tidaline", "batch", "ports"],
)
def tidaline_ports_ingestion():

    # 1st Task
    ingest_ports = DockerOperator(
        task_id="download_ports",
        image="tidaline-batch:latest",
        command="python /app/ports.py --output-directory /app/data/ports",
        docker_url="unix:///var/run/docker.sock",
        network_mode="tidaline-case-study-network",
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
        do_xcom_push=False,
        execution_timeout=timedelta(hours=1),
        # retries=3,
        # retry_delay=timedelta(minutes=5),
    )

    # 2nd Task (Move Data from SFTP to HDFS)


tidaline_ports_ingestion()