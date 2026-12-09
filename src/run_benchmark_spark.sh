#!/usr/bin/env bash
# Benchmark : meme pipeline Spark en mode local (driver seul, N coeurs du pod) -> sorties dans un prefixe a part.
# NB : --driver-memory 2g fait depasser la limite memoire du conteneur VSCode (2000 Mi) -> conteneur redemarre (vecu le 09/12).
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p logs
for n in ${CORES_LIST:-1 4}; do
  TS=$(date -u +%Y%m%dT%H%M%SZ); t0=$(date +%s.%N)
  spark-submit --master "local[$n]" --driver-memory 1g \
     src/02_spark_pipeline.py --out-prefix bigdata_project_bench/local$n 2>&1 \
     | grep -E '^\{|^\[' | tee logs/bench_spark_local${n}_$TS.log
  echo "local[$n] wall_s=$(python3 -c "import time;print(round(time.time()-$t0,1))")" | tee -a logs/bench_spark_local${n}_$TS.log
done
