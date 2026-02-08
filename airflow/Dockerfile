FROM apache/airflow:3.1.6

USER root
COPY --chown=airflow:0 requirements-dev.txt /tmp/requirements-dev.txt
USER airflow
RUN pip install --no-cache-dir --user -r /tmp/requirements-dev.txt
