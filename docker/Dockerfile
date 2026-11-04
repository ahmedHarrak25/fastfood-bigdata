# =============================================================================
# Images du projet FastFood.ma — une seule definition multi-stage :
#   target "spark-base" : Spark 3.5 + PySpark + tous les JARs (Master, Workers)
#   target "jupyter"    : spark-base + JupyterLab (Driver PySpark)
#   target "producer"   : producteur Kafka leger (Python 3.11)
# =============================================================================
ARG SPARK_VERSION=3.5.9

# ------------------------------------------------------------------ spark-base
FROM apache/spark:${SPARK_VERSION}-python3 AS spark-base
# Une ARG déclarée avant le premier FROM n'alimente que la clause FROM elle-même :
# elle doit être re-déclarée ICI pour être utilisée dans les RUN de ce stage.
ARG SPARK_VERSION=3.5.9
USER root

ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_VERSION=1.12.262
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG COMMONS_POOL2_VERSION=2.11.1
ARG DELTA_VERSION=3.2.0
ARG GRAPHFRAMES_VERSION=0.8.3-spark3.5-s_2.12

RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

# JARs pre-installes dans /opt/spark/jars : aucun telechargement (--packages)
# n'est necessaire au lancement des jobs (fiabilite + reproductibilite).
# Versions alignees sur le POM parent de Spark 3.5.9 (kafka-clients 3.4.1,
# commons-pool2 2.11.1) et sur Hadoop 3.3.4 (hadoop-aws + sdk bundle).
# Les Executors standalone les ont deja dans leur classpath (-cp jars/*) ; le
# Driver PySpark les recoit via PYSPARK_SUBMIT_ARGS (stage jupyter ci-dessous).
RUN set -eux; cd /opt/spark/jars; \
    curl -fsSLO "https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar"; \
    curl -fsSLO "https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar"; \
    curl -fsSLO "https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar"; \
    curl -fsSLO "https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar"; \
    curl -fsSLO "https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar"; \
    curl -fsSLO "https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar"; \
    curl -fsSLO "https://repo1.maven.org/maven2/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar"; \
    curl -fsSLO "https://repos.spark-packages.org/graphframes/graphframes/${GRAPHFRAMES_VERSION}/graphframes-${GRAPHFRAMES_VERSION}.jar"; \
    if ! ls /opt/spark/jars/commons-pool2-*.jar >/dev/null 2>&1; then \
      curl -fsSLO "https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar"; \
    fi

# --------------------------------------------------------------------- jupyter
FROM spark-base AS jupyter
ARG SPARK_VERSION=3.5.9
USER root

RUN apt-get update && apt-get install -y --no-install-recommends python3-pip python3-venv \
    && rm -rf /var/lib/apt/lists/*

# Virtualenv : contournement robuste de PEP 668 (EXTERNALLY-MANAGED) quelle que
# soit la base Ubuntu. Version PySpark STRICTEMENT identique a la JVM (3.5.9).
# numpy : requis par pyspark.ml, importe par le module Python de GraphFrames.
RUN python3 -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir \
        "pyspark==${SPARK_VERSION}" \
        "delta-spark==3.2.0" \
        "jupyterlab==4.2.5" \
        "numpy==1.26.4"
ENV PATH="/opt/venv/bin:${PATH}"

# Module Python GraphFrames 0.8.3 vendored (PyPI ne propose que la v0.6 de 2018)
COPY libs/graphframes-python /home/jovyan/libs/graphframes-python
ENV PYTHONPATH=/home/jovyan/libs/graphframes-python

# En client mode PySpark, SparkSubmit ne peuple le classloader applicatif du
# Driver qu'avec les jars passes sur la LIGNE DE COMMANDE (--jars), pas avec
# la conf spark.jars (reservee aux Executors). PYSPARK_SUBMIT_ARGS est lu par
# pyspark au lancement de la JVM : la liste doit rester identique a celle du
# spark-defaults.conf (spark.jars) genere plus haut dans ce Dockerfile.
ENV PYSPARK_SUBMIT_ARGS="--jars /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.9.jar,/opt/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.9.jar,/opt/spark/jars/kafka-clients-3.4.1.jar,/opt/spark/jars/commons-pool2-2.11.1.jar,/opt/spark/jars/hadoop-aws-3.3.4.jar,/opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar,/opt/spark/jars/delta-spark_2.12-3.2.0.jar,/opt/spark/jars/delta-storage-3.2.0.jar,/opt/spark/jars/graphframes-0.8.3-spark3.5-s_2.12.jar pyspark-shell"

WORKDIR /home/jovyan
EXPOSE 8888 4040

# -------------------------------------------------------------------- producer
FROM python:3.11-slim AS producer
WORKDIR /app

RUN pip install --no-cache-dir "kafka-python==2.0.2"
COPY producer/producer.py /app/
