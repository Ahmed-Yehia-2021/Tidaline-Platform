FROM apache/airflow:3.4.1-python3.11

# Install Docker provider and its dependencies
# while keeping Airflow at version 3.4.1.
USER airflow

COPY requirements.txt /tmp/requirements.txt

RUN pip install --no-cache-dir \
    "apache-airflow[docker]==3.4.1" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.11.txt" \
    -r /tmp/requirements.txt

# Keep your existing entrypoint
COPY --chown=airflow:root entrypoint.sh /usr/local/bin/tidaline-airflow-entrypoint.sh
CMD ["bash", "/usr/local/bin/tidaline-airflow-entrypoint.sh"]