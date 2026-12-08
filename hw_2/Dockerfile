FROM apache/airflow:2.10.5-python3.11

USER root
RUN install -d -o airflow -g 0 /opt/dbt
USER airflow
COPY requirements.txt /tmp/dbt-requirements.txt
RUN python -m venv /opt/dbt \
    && /opt/dbt/bin/python -m pip install --no-cache-dir -r /tmp/dbt-requirements.txt \
    && /opt/dbt/bin/dbt --version \
    && python -c "import psycopg2"
