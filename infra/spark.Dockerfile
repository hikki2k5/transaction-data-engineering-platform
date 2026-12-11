FROM apache/spark:4.0.3
USER root
RUN useradd --uid 50000 --gid 0 --no-create-home --home-dir /home/spark de_stream \
    && mkdir -p /data-lake /home/spark/.ivy2 \
    && chown -R 50000:0 /data-lake /home/spark/.ivy2 /opt/spark/work-dir
USER 50000:0
