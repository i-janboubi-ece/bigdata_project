#!/usr/bin/env bash
# =============================================================================
# 01_ingest.sh - Ingestion des donnees brutes vers la zone RAW du stockage S3
# Source : DVF geolocalisees (Etalab / DGFiP), commune de La Rochelle (17300)
# Idempotent : relancer le script ecrase simplement les memes objets S3.
# =============================================================================
set -euo pipefail

BUCKET="${BUCKET:-${KUBERNETES_NAMESPACE:-user-i-janboubi-ece}}"
PREFIX="${PREFIX:-bigdata_project}"
COMMUNE="${COMMUNE:-17300}"            # code INSEE La Rochelle
DEPT="${COMMUNE:0:2}"
YEARS="${YEARS:-2021 2022 2023 2024 2025}"
BASE_URL="https://files.data.gouv.fr/geo-dvf/latest/csv"
LOCAL_DIR="${LOCAL_DIR:-/tmp/bigdata_project/raw}"
S3_RAW="s3://${BUCKET}/${PREFIX}/raw/dvf_${COMMUNE}"

log() { echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] $*"; }

rm -rf "$LOCAL_DIR" && mkdir -p "$LOCAL_DIR"
MANIFEST="$LOCAL_DIR/_MANIFEST.txt"   # prefixe "_" => ignore par Spark
echo "# sha256  bytes  rows(without header)  file  (downloaded $(date -u +%Y-%m-%dT%H:%M:%SZ))" > "$MANIFEST"

for y in $YEARS; do
  f="$LOCAL_DIR/annee=$y/dvf_${COMMUNE}_$y.csv"
  mkdir -p "$(dirname "$f")"
  log "GET $BASE_URL/$y/communes/$DEPT/$COMMUNE.csv"
  curl -fsSL --retry 3 -o "$f" "$BASE_URL/$y/communes/$DEPT/$COMMUNE.csv"
  echo "$(sha256sum "$f" | cut -d' ' -f1)  $(stat -c %s "$f")  $(($(wc -l < "$f") - 1))  annee=$y/$(basename "$f")" >> "$MANIFEST"
done

total=$(cat "$LOCAL_DIR"/annee=*/*.csv | wc -c)
log "Taille totale des donnees brutes : $total octets"
if (( total < 1000000 || total > 5000000 )); then
  log "ERREUR : taille hors de l'intervalle [1 Mo ; 5 Mo]" >&2; exit 1
fi

log "Upload vers $S3_RAW/"
aws s3 cp --recursive --only-show-errors "$LOCAL_DIR" "$S3_RAW/"
aws s3 ls --recursive --human-readable --summarize "$S3_RAW/"
cat "$MANIFEST"
