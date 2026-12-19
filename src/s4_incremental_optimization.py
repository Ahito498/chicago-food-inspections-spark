"""Section 5: date-based incremental loads with idempotent MERGE, then optimisation experiments."""
import shutil

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common import CFG, Evidence, get_spark, path, time_it
from transforms import apply_dq, dedupe, to_silver_candidates

spark = get_spark("s4-incremental-optimization")
ev = Evidence("s4_incremental_optimization")
D = lambda name: path("delta_dir", name)  # noqa: E731
BRONZE, SILVER, QUAR, CTRL = D("inc_bronze"), D("inc_silver"), D("inc_quarantine"), D("inc_control")
for p in [BRONZE, SILVER, QUAR, CTRL]:
    shutil.rmtree(p, ignore_errors=True)

parquet = spark.read.parquet(path("parquet_dir", "inspections_snappy"))
BIZ = [c for c in parquet.columns if c != "inspection_year"]


def upsert(target, source, key, insert_only=False):
    """Idempotent MERGE: insert new keys; update existing keys only when the row changed."""
    if not DeltaTable.isDeltaTable(spark, target):
        source.write.format("delta").partitionBy(*(["inspection_year"] if "inspection_year" in source.columns
                                                   else [])).save(target)
        return {"operation": "CREATE (initial load)", "inserted": source.count(), "updated": 0}
    v_before = DeltaTable.forPath(spark, target).history(1).first().version
    m = DeltaTable.forPath(spark, target).alias("t").merge(source.alias("s"), f"t.{key} = s.{key}")
    if not insert_only:
        m = m.whenMatchedUpdateAll(condition="t._row_hash <> s._row_hash")
    m.whenNotMatchedInsertAll().execute()
    last = DeltaTable.forPath(spark, target).history(1).first()
    if last.version == v_before:  # nothing to insert -> Delta skipped the commit
        return {"operation": "MERGE (no-op, no new version)", "inserted": 0, "updated": 0}
    met = last.operationMetrics
    return {"operation": "MERGE", "inserted": int(met.get("numTargetRowsInserted", 0)),
            "updated": int(met.get("numTargetRowsUpdated", 0))}


def process_batch(b):
    src = (parquet.where(F.col("inspection_date").between(b["start"], b["end"]))
           .withColumn("_row_hash", F.sha2(F.concat_ws("||", *[F.col(c).cast("string") for c in BIZ]), 256))
           .withColumn("_ingest_ts", F.current_timestamp())
           .withColumn("_batch_id", F.lit(b["id"])))
    # Bronze: insert-only by inspection_id -> rerun cannot duplicate
    rb = upsert(BRONZE, src.dropDuplicates(["inspection_id"]), "inspection_id", insert_only=True)
    batch_bronze = src.dropDuplicates(["inspection_id"])
    cand = dedupe(apply_dq(to_silver_candidates(batch_bronze)))
    rs = upsert(SILVER, cand.where(F.size("dq_errors") == 0).drop("dq_errors"), "inspection_id")
    rq = upsert(QUAR, cand.where(F.size("dq_errors") > 0), "inspection_id")
    s = spark.read.format("delta").load(SILVER)
    total, distinct = s.count(), s.select("inspection_id").distinct().count()
    ctrl = spark.createDataFrame([(b["id"], b["start"], b["end"], src.count(), rs["inserted"], rs["updated"])],
                                 "batch_id string, start string, end string, source_rows long, "
                                 "silver_inserted long, silver_updated long") \
        .withColumn("processed_at", F.current_timestamp())
    ctrl.write.format("delta").mode("append").save(CTRL)   # run log: one row per batch run
    row = {"batch": b["id"], "range": f"{b['start']}..{b['end']}", "source_rows": src.count(),
           "bronze": rb, "silver": rs, "quarantine": rq, "silver_total": total,
           "silver_distinct_ids": distinct, "duplicates": total - distinct}
    ev.log(f"{b['id']:14s} {row['range']:24s} src={row['source_rows']:>7}  "
           f"bronze +{rb['inserted']:<7} silver {rs['operation'][:6]} "
           f"+{rs['inserted']:<7} updated={rs['updated']:<4} quarantine +{rq['inserted']:<4} "
           f"silver_total={total:<7} duplicates={total - distinct}")
    return row


# --------------------------------------------------------- incremental runs
ev.section("INCREMENTAL PROCESSING: 3 date-based batches, then re-run of batch 2 and 3")
batches = CFG["incremental_batches"]
runs = [process_batch(b) for b in batches]
ev.log("\nRe-running batch 2 and batch 3 (must not create duplicates):")
runs += [process_batch(batches[1]), process_batch(batches[2])]
ev.results["incremental"] = runs
ev.log("\ninc_silver history:")
ev.show(DeltaTable.forPath(spark, SILVER).history().orderBy("version")
        .select("version", "operation", F.col("operationMetrics.numTargetRowsInserted").alias("inserted"),
                F.col("operationMetrics.numTargetRowsUpdated").alias("updated"),
                F.col("operationMetrics.numOutputRows").alias("output_rows")), 20)
ev.log("batch run log (inc_control):")
ev.show(spark.read.format("delta").load(CTRL).orderBy("processed_at"))
full = spark.read.format("delta").load(D("silver_inspections")).count()
ev.log(f"incremental silver rows = {runs[-1]['silver_total']}  vs full-load silver rows = {full}")
ev.results["full_silver_rows"] = full

# ---------------------------------------------------- OPTIMISATION 1: pruning
ev.section("OPTIMISATION 1: partition pruning (year = 2024) - flat Parquet vs year-partitioned Parquet")
flat = spark.read.parquet(path("parquet_dir", "inspections_snappy_flat"))
part = spark.read.parquet(path("parquet_dir", "inspections_snappy"))


def q_2024(df):
    return (df.where(F.col("inspection_year") == 2024).groupBy("facility_type")
            .agg(F.count("*").alias("n"), F.avg((F.col("results") == "Fail").cast("int")).alias("fail_rate"))
            .orderBy(F.desc("n")))


def scan_metrics(df):
    """Run df with AQE off and read the file-scan SQL metrics (files / bytes / rows read)."""
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    df.collect()
    out, stack = {}, [df._jdf.queryExecution().executedPlan()]
    while stack:
        n = stack.pop()
        if n.nodeName().startswith("Scan"):
            m = n.metrics()
            for k in ["numFiles", "filesSize", "numOutputRows", "numPartitions"]:
                if m.contains(k):
                    out[k] = int(m.apply(k).value())
        it = n.children().iterator()
        while it.hasNext():
            stack.append(it.next())
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    if "filesSize" in out:
        out["filesSize_MB"] = round(out.pop("filesSize") / 1024 / 1024, 2)
    return out


m_flat, m_part = scan_metrics(q_2024(flat)), scan_metrics(q_2024(part))
ev.log("scan metrics - flat       :", m_flat)
ev.log("scan metrics - partitioned:", m_part)
t_flat, t_part = time_it(lambda: q_2024(flat).collect(), warmup=True), \
    time_it(lambda: q_2024(part).collect(), warmup=True)
ev.log(f"flat={t_flat}s partitioned={t_part}s speedup={round(t_flat / t_part, 1)}x")
ev.log("PLAN - flat (no partitions):")
ev.explain(q_2024(flat))
ev.log("PLAN - partitioned by inspection_year:")
ev.explain(q_2024(part))
ev.results["pruning"] = {"flat_s": t_flat, "partitioned_s": t_part, "flat_scan": m_flat, "part_scan": m_part}

# ---------------------------------------------------- OPTIMISATION 2: caching
ev.section("OPTIMISATION 2: caching a reused DataFrame (silver, completed inspections, 5 queries)")
silver = spark.read.format("delta").load(D("silver_inspections"))


def workload(df):
    base = df.where("is_completed")
    base.groupBy("risk_level").agg(F.avg(F.col("is_fail").cast("int"))).collect()
    base.groupBy("facility_group").agg(F.avg(F.col("is_fail").cast("int"))).collect()
    base.groupBy("inspection_year").agg(F.avg("num_violations")).collect()
    base.groupBy("zip").count().collect()
    base.groupBy("inspection_category").agg(F.avg(F.col("is_fail").cast("int"))).collect()


t_nocache = time_it(lambda: workload(silver), warmup=True)
cached = silver.select("is_completed", "is_fail", "risk_level", "facility_group", "inspection_year",
                       "num_violations", "zip", "inspection_category").cache()
t0_fill = time_it(lambda: cached.count(), runs=1)
t_cache = time_it(lambda: workload(cached))
ev.log(f"no cache={t_nocache}s  cache fill (one-off)={t0_fill}s  with cache={t_cache}s  "
       f"speedup={round(t_nocache / t_cache, 1)}x")
ev.log("PLAN - with cache (note InMemoryTableScan):")
ev.explain(cached.where("is_completed").groupBy("risk_level").count())
ev.results["caching"] = {"no_cache_s": t_nocache, "fill_s": t0_fill, "cached_s": t_cache}
cached.unpersist()

# ------------------------------------------------- OPTIMISATION 3: broadcast
ev.section("OPTIMISATION 3: broadcast join - violations (large) x violation dimension (small)")
viol = spark.read.format("delta").load(D("silver_violations"))
dim = (spark.read.format("delta").load(D("gold/top_violations"))
       .select("code_era", "violation_code", F.col("violation_title").alias("dim_title"),
               "fail_rate_when_cited_pct"))
ev.log(f"violations rows={viol.count()}  dimension rows={dim.count()}")


def join_q(d):
    return (viol.join(d, ["code_era", "violation_code"])
            .groupBy("facility_group").agg(F.avg("fail_rate_when_cited_pct").alias("avg_severity"),
                                           F.count("*").alias("n")))


spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
t_smj = time_it(lambda: join_q(dim).collect(), warmup=True)
ev.log("PLAN - broadcast disabled (SortMergeJoin, both sides shuffled):")
ev.explain(join_q(dim))
t_bhj = time_it(lambda: join_q(F.broadcast(dim)).collect(), warmup=True)
ev.log("PLAN - broadcast hint (BroadcastHashJoin, no shuffle of the large side):")
ev.explain(join_q(F.broadcast(dim)))
ev.log(f"sort-merge join={t_smj}s  broadcast hash join={t_bhj}s  speedup={round(t_smj / t_bhj, 1)}x")
ev.results["broadcast"] = {"smj_s": t_smj, "bhj_s": t_bhj}

ev.close()
spark.stop()
