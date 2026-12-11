#!/usr/bin/env bash
# Lance le pipeline Spark : driver dans le pod VSCode (client mode), executeur(s) crees comme pods
# Kubernetes dans le namespace Onyxia (spark-defaults Onyxia : /usr/local/lib/spark/conf/spark-defaults.conf).
# Le quota du namespace (onyxia-quota : requests.memory 1Gi, limits.cpu 4) impose des executeurs
# tres petits : 1 executeur, 1 coeur, 480 Mo de heap + 144 Mo d'overhead (= 624 Mi, tout le reste du quota) + options JVM pour borner la memoire hors-heap.
# Trace : log Spark + instantanes 'kubectl get pods' des executeurs pendant l'execution.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p logs
TS=$(date -u +%Y%m%dT%H%M%SZ)
LOG=logs/spark_run_$TS.log; PODLOG=logs/k8s_pods_$TS.log
echo "namespace=$KUBERNETES_NAMESPACE  start=$(date -u +%FT%TZ)" | tee "$LOG"
( while true; do echo "--- $(date -u +%T)Z"; kubectl get pods -l spark-role=executor -o wide 2>&1; sleep 2; done ) > "$PODLOG" &
WATCH=$!
trap 'kill $WATCH 2>/dev/null || true' EXIT
spark-submit --properties-file ${SPARK_DEFAULTS:-${SPARK_HOME:-/usr/local/lib/spark}/conf/spark-defaults.conf} \
  --conf spark.dynamicAllocation.enabled=false \
  --conf spark.executor.instances=${EXECUTORS:-1} \
  --conf spark.executor.cores=${EXECUTOR_CORES:-1} \
  --conf spark.kubernetes.executor.request.cores=${EXECUTOR_REQUEST_CPU:-500m} \
  --conf spark.kubernetes.executor.limit.cores=${EXECUTOR_CORES:-1} \
  --conf spark.executor.memory=${EXECUTOR_MEMORY:-480m} \
  --conf "spark.executor.extraJavaOptions=-XX:MaxMetaspaceSize=160m -XX:TieredStopAtLevel=1 -XX:MaxDirectMemorySize=64m -Xss512k -XX:ParallelGCThreads=1 -XX:ConcGCThreads=1 -XX:+UnlockExperimentalVMOptions -XX:G1NewSizePercent=5 -XX:G1MaxNewSizePercent=20 -Dcom.amazonaws.sdk.disableCertChecking=false" \
  --conf spark.executor.memoryOverhead=${EXECUTOR_OVERHEAD:-144m} \
  --conf spark.network.maxRemoteBlockSizeFetchToMem=32m \
  --conf spark.executorEnv.MALLOC_ARENA_MAX=2 \
  --conf spark.sql.shuffle.partitions=${SHUFFLE_PARTITIONS:-4} \
  --conf spark.kubernetes.executor.deleteOnTermination=${DELETE_EXECUTORS:-true} \
  src/02_spark_pipeline.py "$@" 2>&1 | grep -vE ' INFO |WARN (Utils|NativeCodeLoader|MetricsConfig)' | tee -a "$LOG"
echo "end=$(date -u +%FT%TZ)" | tee -a "$LOG"
