# Chicago Food Inspections: Spark Lakehouse Pipeline

**Hassan Ahmed Rashwan (202202121)**. Big Data Engineering with Apache Spark.

The report is `Hassan_Ahmed_Rashwan_202202121_Spark_Report.pdf`.

## Layout

| Path | Contents |
|---|---|
| `config/config.json` | Paths, Spark settings, download date, batch ranges |
| `src/common.py` | Spark + Delta session, explicit CSV schema, evidence logger, timing helper |
| `src/transforms.py` | Silver cleaning, data-quality rules, de-duplication, violation parser |
| `src/s1_csv_to_parquet.py` | Section 2: CSV to Parquet, CSV vs Parquet queries, compression codecs |
| `src/s2_lakehouse.py` | Section 3: Bronze, Silver, Gold Delta tables, DQ, quarantine, constraints, APPEND/MERGE/time travel/schema evolution |
| `src/s3_analysis.py` | Section 4: KPIs, outcome and violation analysis, charts |
| `src/s4_incremental_optimization.py` | Section 5: 3 incremental batches with idempotent MERGE; pruning, caching and broadcast experiments |
| `outputs/*.txt`, `outputs/*.json` | Evidence from the last run: schemas, query output, plans, timings, history |
| `outputs/figures/*.png` | Charts |
| `run_all.sh` | Runs everything end to end |

The dataset and the generated Parquet and Delta files live under `data/`. Git ignores that folder.

## Requirements

* Java 11 or 17 (tested with Amazon Corretto 11)
* Python 3.10+ (tested with 3.12)
* Internet access on the first run, so the Delta jars can download from Maven

## Run

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
export JAVA_HOME=/path/to/jdk-11     # run_all.sh defaults to Corretto 11 on macOS
./run_all.sh
```

If `data/raw/food_inspections.csv` is missing, `run_all.sh` downloads it from the City of Chicago portal. Each stage writes its evidence to `outputs/<stage>.txt` and `outputs/<stage>.json`.

On an 8-core laptop with 16 GB of RAM, a full run takes about 6 minutes.
