#!/usr/bin/env bash
# Runs the whole pipeline end to end. Evidence is written to outputs/.
set -euo pipefail
cd "$(dirname "$0")"
export JAVA_HOME="${JAVA_HOME:-/Library/Java/JavaVirtualMachines/amazon-corretto-11.jdk/Contents/Home}"
PY=.venv/bin/python
if [ ! -f data/raw/food_inspections.csv ]; then
  mkdir -p data/raw
  curl -L -o data/raw/food_inspections.csv \
    "https://data.cityofchicago.org/api/v3/views/4ijn-s7e5/export.csv?accessType=DOWNLOAD"
fi
for s in s1_csv_to_parquet s2_lakehouse s3_analysis s4_incremental_optimization s5_perf_charts; do
  echo ">>> $s"; (cd src && ../$PY $s.py)
done
