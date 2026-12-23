from datetime import timedelta

import pendulum
from airflow.sdk import dag
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount


@dag(
    dag_id="tidaline_vessels_ingestion",
    description="Daily scraping of Egyptian vessels",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["tidaline", "batch", "vessels"],
)
def tidaline_vessels_ingestion():

    ingest_vessels = DockerOperator(
        task_id="scrape_vessels",
        image="tidaline-batch:latest",
        command="python /app/vessels.py",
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
        environment={
            "VESSEL_REQUEST_DELAY": "2",
        },
        mount_tmp_dir=False,
        auto_remove="success",
        do_xcom_push=False,
        execution_timeout=timedelta(hours=6),
    )


tidaline_vessels_ingestion()