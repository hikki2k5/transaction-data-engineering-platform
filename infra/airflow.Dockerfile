FROM apache/airflow:2.9.3
USER root
RUN mkdir -p /data-lake /opt/airflow/metadata && chown -R 50000:0 /data-lake /opt/airflow/metadata
USER airflow
RUN pip install --no-cache-dir "apache-airflow==2.9.3" "numpy<2" "pyarrow==16.1.0" "psycopg2-binary==2.9.9" "confluent-kafka==2.6.1"
