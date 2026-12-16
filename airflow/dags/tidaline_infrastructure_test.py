
from datetime import datetime, timezone, timedelta
import socket
from urllib.request import urlopen

from airflow.sdk import dag, task


# ==========================================
# Configuration
# ==========================================

SERVICES = {
    "postgres": {
        "host": "postgres",
        "port": 5432,
    },
    "kafka": {
        "host": "kafka",
        "port": 29092,
    },
    "sftp": {
        "host": "sftp",
        "port": 22,
    },
}

HDFS_URL = "http://itvdelab:9870/"


def check_tcp_connection(host: str, port: int) -> None:
    """Check whether a TCP service is reachable."""

    try:
        with socket.create_connection(
            (host, port),
            timeout=5,
        ):
            print(f"SUCCESS: {host}:{port} is reachable.")

    except OSError as error:
        raise ConnectionError(
            f"FAILED: Cannot connect to {host}:{port}. "
            f"Reason: {error}"
        ) from error


# ==========================================
# DAG Definition
# ==========================================

@dag(
    dag_id="tidaline_infrastructure_test",
    description="Check connectivity to Tidaline infrastructure services",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["tidaline", "infrastructure", "monitoring"],
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=15),
    },
)
def tidaline_infrastructure_test():

    # --------------------------------------
    # PostgreSQL Connectivity
    # --------------------------------------

    @task
    def check_postgres():
        config = SERVICES["postgres"]

        check_tcp_connection(
            config["host"],
            config["port"],
        )

    # --------------------------------------
    # Kafka Connectivity
    # --------------------------------------

    @task
    def check_kafka():
        config = SERVICES["kafka"]

        check_tcp_connection(
            config["host"],
            config["port"],
        )

    # --------------------------------------
    # HDFS Connectivity
    # --------------------------------------

    @task
    def check_hdfs():

        try:
            with urlopen(HDFS_URL, timeout=10) as response:

                if not 200 <= response.status < 400:
                    raise ConnectionError(
                        f"HDFS returned HTTP {response.status}"
                    )

                print(
                    f"SUCCESS: HDFS NameNode is reachable. "
                    f"HTTP Status: {response.status}"
                )

        except Exception as error:
            raise ConnectionError(
                f"FAILED: Cannot access HDFS at {HDFS_URL}. "
                f"Reason: {error}"
            ) from error

    # --------------------------------------
    # SFTP Connectivity
    # --------------------------------------

    @task
    def check_sftp():
        config = SERVICES["sftp"]

        check_tcp_connection(
            config["host"],
            config["port"],
        )

    # --------------------------------------
    # Task Dependencies
    # --------------------------------------

    postgres = check_postgres()
    kafka = check_kafka()
    hdfs = check_hdfs()
    sftp = check_sftp()

    # All checks are independent.
    # Airflow can execute them in parallel.


tidaline_infrastructure_test()
