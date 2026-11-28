#!/usr/bin/env bash
# Prepara o HDFS (idempotente): pastas do data lake, logs do Spark e os jars do Spark
# publicados uma única vez no HDFS (spark.yarn.archive), para que cada job no YARN
# não precise reenviar ~300 MB de jars.
set -euo pipefail

until hdfs dfsadmin -safemode get 2>/dev/null | grep -q "OFF"; do
  echo "aguardando o HDFS sair do safe mode..."; sleep 3
done

hdfs dfs -mkdir -p /datalake/bronze /datalake/silver /datalake/gold /datalake/bench /spark-logs /spark
hdfs dfs -chmod -R 777 /spark-logs

if ! hdfs dfs -test -e /spark/spark-libs.jar; then
  echo "Publicando os jars do Spark no HDFS"
  tmp=$(mktemp -d)
  (cd "$SPARK_HOME/jars" && zip -q -0 -r "$tmp/spark-libs.jar" .)
  hdfs dfs -put -f "$tmp/spark-libs.jar" /spark/spark-libs.jar
  rm -rf "$tmp"
fi
echo "HDFS pronto"
