# Imagem única para todos os serviços do cluster (HDFS, YARN, Spark e Jupyter).
# Usar a mesma imagem em todos os nós garante que os executores do Spark no YARN
# tenham exatamente o mesmo Python, as mesmas bibliotecas e o mesmo Java do driver.
FROM eclipse-temurin:11-jdk-noble

ARG HADOOP_VERSION=3.4.1
ARG HADOOP_URL=https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz

ENV DEBIAN_FRONTEND=noninteractive \
    HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    YARN_CONF_DIR=/opt/hadoop/etc/hadoop \
    VIRTUAL_ENV=/opt/venv \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/venv/bin/python \
    PYTHONUNBUFFERED=1 \
    TZ=America/Sao_Paulo

RUN apt-get update && apt-get install -y --no-install-recommends \
        python3 python3-venv python3-dev build-essential curl ca-certificates procps \
        tini unzip zip netcat-openbsd tzdata \
    && rm -rf /var/lib/apt/lists/*

# Hadoop (HDFS + YARN)
RUN curl -fsSL "$HADOOP_URL" -o /tmp/hadoop.tgz \
    && tar -xzf /tmp/hadoop.tgz -C /opt \
    && mv /opt/hadoop-${HADOOP_VERSION} ${HADOOP_HOME} \
    && rm -rf /tmp/hadoop.tgz ${HADOOP_HOME}/share/doc

# Python + PySpark (o pacote pip traz o Spark completo: jars, spark-submit, history server)
COPY docker/requirements-cluster.txt /tmp/requirements-cluster.txt
RUN python3 -m venv $VIRTUAL_ENV \
    && $VIRTUAL_ENV/bin/pip install --no-cache-dir --upgrade pip \
    && $VIRTUAL_ENV/bin/pip install --no-cache-dir -r /tmp/requirements-cluster.txt

ENV SPARK_HOME=/opt/venv/lib/python3.12/site-packages/pyspark
ENV PATH=$VIRTUAL_ENV/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin:$PATH

COPY docker/hadoop/ ${HADOOP_CONF_DIR}/
COPY docker/spark/spark-defaults.conf ${SPARK_HOME}/conf/spark-defaults.conf
COPY docker/spark/log4j2.properties ${SPARK_HOME}/conf/log4j2.properties
COPY docker/entrypoint.sh docker/inicializar_hdfs.sh /usr/local/bin/
RUN chmod +x /usr/local/bin/entrypoint.sh /usr/local/bin/inicializar_hdfs.sh \
    && mkdir -p /data /workspace /tmp/spark-events

WORKDIR /workspace
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/entrypoint.sh"]
