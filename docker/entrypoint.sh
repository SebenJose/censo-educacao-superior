#!/usr/bin/env bash
# Inicia o papel do contêiner conforme o primeiro argumento (definido no docker-compose.yml).
set -euo pipefail

esperar() {  # esperar host porta
  until nc -z "$1" "$2" 2>/dev/null; do echo "aguardando $1:$2..."; sleep 3; done
}

papel="${1:-jupyter}"
case "$papel" in
  namenode)
    if [ ! -d /data/namenode/current ]; then
      echo "Formatando o NameNode (primeira execução)"
      hdfs namenode -format -nonInteractive -force -clusterId censo-cluster
    fi
    exec hdfs namenode
    ;;
  datanode)
    esperar namenode 8020
    exec hdfs datanode
    ;;
  resourcemanager)
    esperar namenode 8020
    exec yarn resourcemanager
    ;;
  nodemanager)
    esperar resourcemanager 8031
    exec yarn nodemanager
    ;;
  historyserver)
    esperar namenode 8020
    inicializar_hdfs.sh
    exec spark-class org.apache.spark.deploy.history.HistoryServer
    ;;
  jupyter)
    esperar namenode 8020
    inicializar_hdfs.sh
    exec jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root \
         --ServerApp.token="${JUPYTER_TOKEN:-censo}" --ServerApp.root_dir=/workspace
    ;;
  *)
    exec "$@"
    ;;
esac
