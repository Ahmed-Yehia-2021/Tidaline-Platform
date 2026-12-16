FROM apache/airflow:3.4.1-python3.11

COPY --chown=airflow:root entrypoint.sh /usr/local/bin/tidaline-airflow-entrypoint.sh

USER airflow

CMD ["bash", "/usr/local/bin/tidaline-airflow-entrypoint.sh"]