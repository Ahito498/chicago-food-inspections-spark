"""Shared helpers: config, Spark session, explicit schema, evidence logging, timing."""
import contextlib
import io
import json
import os
import statistics
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType, DateType)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

with open(os.path.join(ROOT, "config", "config.json")) as f:
    CFG = json.load(f)


def path(key_or_rel, *parts):
    base = CFG.get(key_or_rel, key_or_rel)
    return os.path.join(ROOT, base, *parts)


# Explicit schema for the raw CSV (column names normalised to snake_case).
RAW_SCHEMA = StructType([
    StructField("inspection_id", IntegerType(), True),
    StructField("dba_name", StringType(), True),
    StructField("aka_name", StringType(), True),
    StructField("license_no", StringType(), True),
    StructField("facility_type", StringType(), True),
    StructField("risk", StringType(), True),
    StructField("address", StringType(), True),
    StructField("city", StringType(), True),
    StructField("state", StringType(), True),
    StructField("zip", StringType(), True),
    StructField("inspection_date", DateType(), True),
    StructField("inspection_type", StringType(), True),
    StructField("results", StringType(), True),
    StructField("violations", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("location", StringType(), True),
])


def get_spark(app="chicago-food-inspections"):
    from delta import configure_spark_with_delta_pip
    s = CFG["spark"]
    b = (SparkSession.builder.master(s["master"]).appName(app)
         .config("spark.driver.memory", s["driver_memory"])
         .config("spark.sql.shuffle.partitions", s["shuffle_partitions"])
         .config("spark.sql.adaptive.enabled", "true")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog",
                 "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.databricks.delta.schema.autoMerge.enabled", "false"))
    spark = configure_spark_with_delta_pip(b).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read_raw_csv(spark):
    return (spark.read.format("csv")
            .option("header", "true")
            .option("multiLine", "false")     # 320,101 lines = header + 320,100 records: no embedded newlines, file stays splittable
            .option("escape", '"')
            .option("dateFormat", "MM/dd/yyyy")
            .option("mode", "PERMISSIVE")
            .schema(RAW_SCHEMA)
            .load(path("raw_csv")))


def dir_size(p):
    if os.path.isfile(p):
        return os.path.getsize(p)
    total = 0
    for root, _, files in os.walk(p):
        for f in files:
            if not f.endswith(".crc"):
                total += os.path.getsize(os.path.join(root, f))
    return total


def mb(n):
    return round(n / 1024 / 1024, 2)


class Evidence:
    """Writes everything printed (show/explain/text) to outputs/<name>.txt and stdout."""

    def __init__(self, name):
        os.makedirs(path("outputs_dir"), exist_ok=True)
        self.file = path("outputs_dir", f"{name}.txt")
        self.fh = open(self.file, "w")
        self.results = {}
        self.name = name

    def log(self, *msg):
        line = " ".join(str(m) for m in msg)
        print(line)
        self.fh.write(line + "\n")
        self.fh.flush()

    def section(self, title):
        self.log("\n" + "=" * 90 + f"\n{title}\n" + "=" * 90)

    @contextlib.contextmanager
    def capture(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            yield
        self.log(buf.getvalue().rstrip())

    def show(self, df, n=20, truncate=60):
        with self.capture():
            df.show(n, truncate=truncate)

    def explain(self, df, mode="formatted"):
        with self.capture():
            df.explain(mode)

    def save_json(self):
        with open(path("outputs_dir", f"{self.name}.json"), "w") as f:
            json.dump(self.results, f, indent=2, default=str)

    def close(self):
        self.save_json()
        self.fh.close()


def time_it(fn, runs=None, warmup=False):
    """Median wall-clock seconds of fn() over `runs` runs."""
    runs = runs or CFG["timing_runs"]
    if warmup:
        fn()
    ts = []
    for _ in range(runs):
        t0 = time.perf_counter()
        fn()
        ts.append(time.perf_counter() - t0)
    return round(statistics.median(ts), 3)


def err_line(e):
    """Most informative line of a (Py4J) exception message."""
    lines = [l.strip() for l in str(e).splitlines() if l.strip()]
    for key in ("DELTA_VIOLATE", "CHECK constraint", "DELTA_", "schema mismatch", "Exception:"):
        for l in lines:
            if key in l:
                return l[:260]
    return lines[0][:260] if lines else repr(e)
