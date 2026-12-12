FROM python:3.11.14-slim-bookworm AS jars
COPY infra/spark_jars.py /tmp/
RUN python /tmp/spark_jars.py

FROM apache/spark:3.5.5-scala2.12-java17-python3-ubuntu
USER root
COPY --from=jars /jars/ /opt/spark/jars/
RUN mkdir -p /data /checkpoints && chown 185:0 /data /checkpoints
COPY infra/spark_probe.py /opt/fraudshield/
USER 185
ENTRYPOINT ["/opt/spark/bin/spark-submit"]
