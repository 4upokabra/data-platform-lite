FROM apache/airflow:2.10.4-python3.12

# Airflow's constraints pin every shared dependency to versions tested with it.
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.4/constraints-3.12.txt"

COPY --chown=airflow:root platform_lite /opt/airflow/platform_lite
COPY --chown=airflow:root ops /opt/airflow/ops
COPY --chown=airflow:root scripts /opt/airflow/scripts
COPY --chown=airflow:root bench /opt/airflow/bench
COPY --chown=airflow:root tests /opt/airflow/tests
COPY --chown=airflow:root dags /opt/airflow/dags
COPY --chown=airflow:root pyproject.toml /opt/airflow/
# owned by airflow, so the named volume mounted here is writable
RUN mkdir -p /opt/airflow/data
ENV PYTHONPATH=/opt/airflow
