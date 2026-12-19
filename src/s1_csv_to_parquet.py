"""Section 2: CSV -> Parquet, query comparison, storage and compression comparison."""
import time

from pyspark.sql import functions as F

from common import Evidence, dir_size, get_spark, mb, path, read_raw_csv, time_it

spark = get_spark("s1-csv-to-parquet")
ev = Evidence("s1_csv_vs_parquet")

# ---------------------------------------------------------------- 1. load CSV
ev.section("1. Raw CSV loaded with an explicit schema")
csv_df = read_raw_csv(spark)
with ev.capture():
    csv_df.printSchema()
n_rows = csv_df.count()
rng = csv_df.agg(F.min("inspection_date").alias("min_date"),
                 F.max("inspection_date").alias("max_date")).first()
nulls = csv_df.select(
    F.sum(F.col("inspection_id").isNull().cast("int")).alias("null_id"),
    F.sum(F.col("inspection_date").isNull().cast("int")).alias("null_date")).first()
ev.log(f"rows={n_rows}  date range={rng.min_date} .. {rng.max_date}  "
       f"null ids={nulls.null_id}  null dates={nulls.null_date}")
ev.results["dataset"] = {"rows": n_rows, "min_date": rng.min_date, "max_date": rng.max_date,
                         "csv_mb": mb(dir_size(path("raw_csv")))}
ev.show(csv_df.select("inspection_id", "dba_name", "facility_type", "risk",
                      "inspection_date", "results"), 5)

# ---------------------------------------------- 2. write Parquet (partitioned)
ev.section("2. Convert to Parquet partitioned by inspection_year")
with_year = csv_df.withColumn("inspection_year", F.year("inspection_date"))
storage = {"csv (raw)": {"mb": mb(dir_size(path("raw_csv"))), "write_s": None}}

for codec in ["snappy", "gzip", "zstd", "none"]:
    out = path("parquet_dir", f"inspections_{codec}")
    t0 = time.perf_counter()
    (with_year.repartition("inspection_year")
     .write.mode("overwrite").option("compression", codec)
     .partitionBy("inspection_year").parquet(out))
    storage[f"parquet {codec} (by year)"] = {"mb": mb(dir_size(out)),
                                             "write_s": round(time.perf_counter() - t0, 2)}
# unpartitioned copy, used later to show partition pruning
out = path("parquet_dir", "inspections_snappy_flat")
t0 = time.perf_counter()
with_year.coalesce(8).write.mode("overwrite").parquet(out)
storage["parquet snappy (no partitions)"] = {"mb": mb(dir_size(out)),
                                             "write_s": round(time.perf_counter() - t0, 2)}
ev.log(f"{'format':35s} {'size MB':>10s} {'write s':>9s}")
for k, v in storage.items():
    ev.log(f"{k:35s} {v['mb']:>10} {str(v['write_s']):>9s}")
ev.results["storage"] = storage
ev.log("partition folders:", sorted(p for p in __import__('os').listdir(
    path("parquet_dir", "inspections_snappy")) if p.startswith("inspection_year")))

pq_df = spark.read.parquet(path("parquet_dir", "inspections_snappy"))
with ev.capture():
    pq_df.printSchema()


# ------------------------------------------------- 3. equivalent queries
def q1_results(df):
    """Outcome distribution (full scan, one column)."""
    return df.groupBy("results").count().orderBy(F.desc("count"))


def q2_fail_rate(df, year_col):
    """Fail rate of high-risk inspections per year, 2022-2024 (selective filter)."""
    return (df.where((year_col >= 2022) & (year_col <= 2024) & (F.col("risk") == "Risk 1 (High)"))
            .groupBy(year_col.alias("year"))
            .agg(F.count("*").alias("inspections"),
                 F.round(F.avg((F.col("results") == "Fail").cast("int")) * 100, 2).alias("fail_pct"))
            .orderBy("year"))


def q3_top_fail_facilities(df):
    """Top 10 facility types by number of failed inspections."""
    return (df.where(F.col("results") == "Fail").groupBy("facility_type").count()
            .orderBy(F.desc("count")).limit(10))


def q4_distinct_establishments(df, year_col):
    """Distinct licensed establishments inspected per year."""
    return (df.groupBy(year_col.alias("year"))
            .agg(F.countDistinct("license_no").alias("establishments")).orderBy("year"))


queries = {
    "Q1 outcome distribution": (lambda d: q1_results(d), lambda d: q1_results(d)),
    "Q2 high-risk fail rate 2022-24": (lambda d: q2_fail_rate(d, F.year("inspection_date")),
                                       lambda d: q2_fail_rate(d, F.col("inspection_year"))),
    "Q3 top failing facility types": (lambda d: q3_top_fail_facilities(d),
                                      lambda d: q3_top_fail_facilities(d)),
    "Q4 establishments per year": (lambda d: q4_distinct_establishments(d, F.year("inspection_date")),
                                   lambda d: q4_distinct_establishments(d, F.col("inspection_year"))),
}

ev.section("3/4. Equivalent queries on CSV vs Parquet (median of runs, seconds)")
timing = {}
for name, (on_csv, on_pq) in queries.items():
    r_csv = on_csv(csv_df).collect()
    r_pq = on_pq(pq_df).collect()
    same = [tuple(r) for r in r_csv] == [tuple(r) for r in r_pq]
    t_csv = time_it(lambda: on_csv(csv_df).collect())
    t_pq = time_it(lambda: on_pq(pq_df).collect())
    timing[name] = {"csv_s": t_csv, "parquet_s": t_pq,
                    "speedup": round(t_csv / t_pq, 1), "same_result": same}
    ev.log(f"\n--- {name}: csv={t_csv}s parquet={t_pq}s speedup={timing[name]['speedup']}x "
           f"identical_results={same}")
    ev.show(on_pq(pq_df), 12)
ev.results["query_timing"] = timing

ev.section("Query plan: Q2 on CSV")
ev.explain(queries["Q2 high-risk fail rate 2022-24"][0](csv_df))
ev.section("Query plan: Q2 on Parquet (partitioned)")
ev.explain(queries["Q2 high-risk fail rate 2022-24"][1](pq_df))

# ---------------------------------------------- 5. compression comparison
ev.section("5. Parquet compression codecs: size, write time, read time (Q2 + Q3)")
comp = {}
for codec in ["snappy", "gzip", "zstd", "none"]:
    d = spark.read.parquet(path("parquet_dir", f"inspections_{codec}"))
    t = time_it(lambda: (q2_fail_rate(d, F.col("inspection_year")).collect(),
                         q3_top_fail_facilities(d).collect()))
    s = storage[f"parquet {codec} (by year)"]
    comp[codec] = {"mb": s["mb"], "write_s": s["write_s"], "read_q2_q3_s": t,
                   "ratio_vs_csv": round(storage["csv (raw)"]["mb"] / s["mb"], 1)}
    ev.log(f"{codec:8s} size={s['mb']:>8} MB  write={s['write_s']:>6}s  read={t:>6}s  "
           f"compression vs CSV={comp[codec]['ratio_vs_csv']}x")
ev.results["compression"] = comp

ev.close()
spark.stop()
