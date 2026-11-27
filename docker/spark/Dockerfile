FROM apache/spark:3.5.7-python3

USER root

ENV SPARK_HOME=/opt/spark \
    PATH="/opt/spark/bin:/opt/spark/sbin:${PATH}" \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

COPY requirements.txt /tmp/requirements.txt
RUN python3 -m pip install --no-cache-dir --upgrade "pip<25" && \
    python3 -m pip install --no-cache-dir -r /tmp/requirements.txt

ARG SPARK_PACKAGES=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7,org.postgresql:postgresql:42.7.4
RUN mkdir -p /opt/ivy && echo "print('ivy cache ready')" > /tmp/noop.py && \
    ( /opt/spark/bin/spark-submit --conf spark.jars.ivy=/opt/ivy \
        --packages "${SPARK_PACKAGES}" /tmp/noop.py \
      || echo "AVERTISSEMENT : pré-téléchargement impossible, les dépendances seront résolues au premier job" ) && \
    rm -f /tmp/noop.py

WORKDIR /opt/project
