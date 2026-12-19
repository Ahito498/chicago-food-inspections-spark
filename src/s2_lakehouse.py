"""Section 3: Parquet -> Bronze Delta -> Silver Delta -> Gold Delta, DQ and Delta operations."""
import shutil
import time

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common import CFG, Evidence, err_line, get_spark, path
from transforms import (VALID_RESULTS, apply_dq, dedupe, dq_rules, explode_violations,
                        to_silver_candidates)

spark = get_spark("s2-lakehouse")
ev = Evidence("s2_lakehouse")
D = lambda name: path("delta_dir", name)  # noqa: E731

for t in ["bronze_inspections", "silver_inspections", "silver_violations", "silver_quarantine",
          "dq_results", "ops_demo"]:
    shutil.rmtree(D(t), ignore_errors=True)
shutil.rmtree(D("gold"), ignore_errors=True)


def history(table_path, n=20):
    h = DeltaTable.forPath(spark, table_path).history(n)
    ev.show(h.select("version", "timestamp", "operation", "operationParameters", "operationMetrics")
            .orderBy("version"), n, truncate=110)


# ------------------------------------------------------------------ BRONZE
ev.section("BRONZE: Parquet -> Delta (raw data + ingestion metadata)")
parquet = spark.read.parquet(path("parquet_dir", "inspections_snappy"))
bronze = (parquet.withColumn("_ingest_ts", F.current_timestamp())
          .withColumn("_source_file", F.lit("food_inspections.csv"))
          .withColumn("_batch_id", F.lit("full_load")))
bronze.write.format("delta").mode("overwrite").partitionBy("inspection_year").save(D("bronze_inspections"))
bronze = spark.read.format("delta").load(D("bronze_inspections"))
ev.results["bronze_rows_real"] = bronze.count()

# APPEND a small, clearly labelled synthetic test batch so the de-duplication and
# quarantine logic is exercised (the published extract has no such defects).
ev.log("APPEND synthetic DQ test rows to bronze (_source_file = 'synthetic_dq_test'):")
seed = bronze.where("results = 'Fail' AND violations IS NOT NULL").orderBy("inspection_id").limit(1)
sid = seed.first().inspection_id
tests = (seed.withColumn("_t", F.lit("exact duplicate of a real row"))
         .unionByName(seed.withColumn("violations", F.lit(None).cast("string"))
                      .withColumn("_t", F.lit("same inspection_id, less complete")))
         .unionByName(seed.withColumn("inspection_id", F.lit(900000001)).withColumn("inspection_date", F.lit(None).cast("date"))
                      .withColumn("_t", F.lit("missing inspection_date")))
         .unionByName(seed.withColumn("inspection_id", F.lit(900000002)).withColumn("inspection_date", F.lit("2031-05-01").cast("date"))
                      .withColumn("_t", F.lit("date in the future")))
         .unionByName(seed.withColumn("inspection_id", F.lit(900000003)).withColumn("results", F.lit("PASSED??"))
                      .withColumn("_t", F.lit("invalid result value")))
         .unionByName(seed.withColumn("inspection_id", F.lit(900000004)).withColumn("dba_name", F.lit("  "))
                      .withColumn("_t", F.lit("blank business name"))))
ev.show(tests.select("inspection_id", "dba_name", "inspection_date", "results",
                     F.substring("violations", 1, 25).alias("violations"), "_t"), 10)
(tests.drop("_t").withColumn("_source_file", F.lit("synthetic_dq_test"))
 .withColumn("_batch_id", F.lit("dq_test")).withColumn("_ingest_ts", F.current_timestamp())
 .write.format("delta").mode("append").save(D("bronze_inspections")))
bronze = spark.read.format("delta").load(D("bronze_inspections"))
ev.results["bronze_rows"] = bronze.count()
ev.log("bronze rows:", ev.results["bronze_rows"])
with ev.capture():
    bronze.printSchema()

# ------------------------------------------------------------------ SILVER
ev.section("SILVER: clean, standardise, deduplicate, validate")
cand = apply_dq(to_silver_candidates(bronze))
n_before = cand.count()
deduped = dedupe(cand).cache()
n_after = deduped.count()
exact_dupes = n_before - cand.dropDuplicates([c for c in cand.columns if not c.startswith("_")]).count()
ev.log(f"rows before dedupe={n_before}  exact duplicate rows={exact_dupes}  "
       f"rows after dedupe (1 per inspection_id)={n_after}  removed={n_before - n_after}")
ev.results["dedupe"] = {"before": n_before, "exact_duplicates": exact_dupes, "after": n_after}

valid = deduped.where(F.size("dq_errors") == 0)
invalid = deduped.where(F.size("dq_errors") > 0)

(valid.drop("dq_errors").write.format("delta").mode("overwrite")
 .partitionBy("inspection_year").save(D("silver_inspections")))
(invalid.withColumn("_quarantined_at", F.current_timestamp())
 .write.format("delta").mode("overwrite").save(D("silver_quarantine")))

silver = spark.read.format("delta").load(D("silver_inspections"))
quarantine = spark.read.format("delta").load(D("silver_quarantine"))
ev.results["silver_rows"] = silver.count()
ev.results["quarantine_rows"] = quarantine.count()
ev.log(f"silver rows={ev.results['silver_rows']}  quarantined rows={ev.results['quarantine_rows']}")
with ev.capture():
    silver.printSchema()
ev.show(silver.select("inspection_id", "dba_name", "facility_group", "risk_level", "zip",
                      "inspection_date", "inspection_category", "results", "num_violations",
                      "violation_codes", "dq_warnings"), 8, truncate=40)

ev.section("Standardisation examples (raw -> clean)")
ev.show(deduped.groupBy("facility_type_raw", "facility_group").count().orderBy(F.desc("count")), 15)
ev.show(bronze.groupBy("risk").count().orderBy(F.desc("count")), 10)

ev.section("DATA QUALITY results (rule, severity, failing rows)")
dq_rows = []
for name, sev, cond in dq_rules():
    col = "dq_errors" if sev == "critical" else "dq_warnings"
    failed = deduped.where(F.array_contains(col, name)).count()
    dq_rows.append((name, sev, failed, n_after, round(100 * failed / n_after, 3)))
dq = spark.createDataFrame(dq_rows, "rule string, severity string, failed_rows long, "
                                    "checked_rows long, failed_pct double") \
    .withColumn("run_ts", F.current_timestamp())
dq.write.format("delta").mode("overwrite").save(D("dq_results"))
ev.show(dq.drop("run_ts"), 30)
ev.results["dq"] = [dict(zip(["rule", "severity", "failed", "checked", "pct"], r)) for r in dq_rows]
ev.log("Quarantined sample (kept for review):")
ev.show(quarantine.select("inspection_id", "dba_name", "inspection_date", "results", "dq_errors"), 10)

ev.section("SILVER violations: parsed 'violations' field (one row per violation)")
viol = explode_violations(silver)
viol.write.format("delta").mode("overwrite").partitionBy("code_era").save(D("silver_violations"))
viol = spark.read.format("delta").load(D("silver_violations"))
ev.results["violation_rows"] = viol.count()
ev.log("violation rows:", ev.results["violation_rows"],
       " unparsed (no code):", viol.where(F.col("violation_code").isNull()).count())
ev.show(viol.select("inspection_id", "code_era", "violation_code", "violation_title",
                    F.substring("violation_comment", 1, 50).alias("comment")), 6, truncate=55)

# ------------------------------------------------------------ CONSTRAINTS
ev.section("CONSTRAINTS on silver_inspections + rejected write")
sp = D("silver_inspections")
spark.sql(f"ALTER TABLE delta.`{sp}` ADD CONSTRAINT valid_id CHECK (inspection_id IS NOT NULL AND inspection_id > 0)")
valid_list = ", ".join(f"'{r}'" for r in VALID_RESULTS)
spark.sql(f"ALTER TABLE delta.`{sp}` ADD CONSTRAINT valid_results CHECK (results IN ({valid_list}))")
spark.sql(f"ALTER TABLE delta.`{sp}` ADD CONSTRAINT valid_date "
          f"CHECK (inspection_date >= '2010-01-01' AND inspection_date <= '{CFG['download_date']}')")
ev.show(spark.sql(f"SHOW TBLPROPERTIES delta.`{sp}`").where(F.col("key").startswith("delta.constraints")), 5, 120)
bad = silver.limit(1).withColumn("results", F.lit("Passed??")).withColumn("inspection_id", F.lit(-1))
try:
    bad.write.format("delta").mode("append").save(sp)
    ev.log("UNEXPECTED: bad row accepted")
except Exception as e:  # noqa: BLE001
    msg = err_line(e)
    ev.log("Rejected as expected ->", msg)
    ev.results["constraint_rejection"] = msg
ev.log("silver rows after rejected write:", spark.read.format("delta").load(sp).count())
ev.log(f"real row {sid} kept once in silver:", silver.where(F.col("inspection_id") == sid).count(),
       "| its violations kept:", silver.where(F.col("inspection_id") == sid).first().num_violations)

# ------------------------------------------------------------------ GOLD
ev.section("GOLD tables")
silver.createOrReplaceTempView("silver")
viol.createOrReplaceTempView("violations")
gold_sql = {
    "outcomes_by_year": """
        SELECT inspection_year AS year, COUNT(*) AS inspections,
               SUM(CASE WHEN results='Pass' THEN 1 ELSE 0 END) AS pass,
               SUM(CASE WHEN results='Pass w/ Conditions' THEN 1 ELSE 0 END) AS pass_w_conditions,
               SUM(CASE WHEN results='Fail' THEN 1 ELSE 0 END) AS fail,
               SUM(CASE WHEN NOT is_completed THEN 1 ELSE 0 END) AS not_completed,
               ROUND(100*AVG(CASE WHEN is_completed THEN CAST(is_fail AS INT) END),2) AS fail_rate_pct,
               ROUND(AVG(CASE WHEN is_completed THEN num_violations END),2) AS avg_violations
        FROM silver GROUP BY inspection_year ORDER BY year""",
    "outcomes_by_risk_facility": """
        SELECT risk_level, facility_group, COUNT(*) AS inspections,
               SUM(CAST(is_fail AS INT)) AS fails,
               ROUND(100*AVG(CASE WHEN is_completed THEN CAST(is_fail AS INT) END),2) AS fail_rate_pct,
               ROUND(100*AVG(CASE WHEN is_completed THEN CAST(results='Pass w/ Conditions' AS INT) END),2) AS pwc_rate_pct
        FROM silver GROUP BY risk_level, facility_group""",
    "outcomes_by_category": """
        SELECT inspection_category, COUNT(*) AS inspections,
               ROUND(100*AVG(CASE WHEN is_completed THEN CAST(is_fail AS INT) END),2) AS fail_rate_pct,
               ROUND(100*AVG(CASE WHEN is_completed THEN CAST(results='Pass' AS INT) END),2) AS pass_rate_pct
        FROM silver GROUP BY inspection_category ORDER BY inspections DESC""",
    "zip_summary": """
        SELECT zip, COUNT(*) AS inspections,
               ROUND(100*AVG(CASE WHEN is_completed THEN CAST(is_fail AS INT) END),2) AS fail_rate_pct,
               ROUND(AVG(latitude),5) AS lat, ROUND(AVG(longitude),5) AS lon
        FROM silver WHERE zip IS NOT NULL AND city='CHICAGO' GROUP BY zip HAVING COUNT(*) >= 500""",
    "monthly_outcomes": """
        SELECT inspection_month AS month, COUNT(*) AS inspections,
               ROUND(100*AVG(CASE WHEN is_completed THEN CAST(is_fail AS INT) END),2) AS fail_rate_pct
        FROM silver GROUP BY inspection_month ORDER BY month""",
    "top_violations": """
        WITH tot AS (SELECT code_era, COUNT(*) AS n_insp, SUM(CAST(is_fail AS INT)) AS n_fail
                     FROM silver WHERE is_completed GROUP BY code_era)
        SELECT v.code_era, v.violation_code, FIRST(v.violation_title) AS violation_title,
               COUNT(*) AS occurrences,
               COUNT(DISTINCT v.inspection_id) AS inspections_cited,
               ROUND(100*COUNT(DISTINCT v.inspection_id)/FIRST(t.n_insp),2) AS pct_of_inspections,
               ROUND(100*COUNT(DISTINCT CASE WHEN v.is_fail THEN v.inspection_id END)/FIRST(t.n_fail),2)
                   AS pct_of_failed_inspections,
               ROUND(100*COUNT(DISTINCT CASE WHEN v.is_fail THEN v.inspection_id END)
                   /COUNT(DISTINCT v.inspection_id),2) AS fail_rate_when_cited_pct
        FROM violations v JOIN tot t ON v.code_era=t.code_era
        WHERE v.violation_code IS NOT NULL AND v.results IN ('Pass','Fail','Pass w/ Conditions')
        GROUP BY v.code_era, v.violation_code""",
    "kpis": """
        SELECT 'K1 overall fail rate (% of completed inspections)' AS kpi,
               ROUND(100*AVG(CAST(is_fail AS INT)),2) AS value FROM silver WHERE is_completed
        UNION ALL
        SELECT 'K2 first-time pass rate: Pass on canvass/license/complaint (%)',
               ROUND(100*AVG(CAST(results='Pass' AS INT)),2) FROM silver
               WHERE is_completed AND inspection_category <> 'Re-inspection'
        UNION ALL
        SELECT 'K3 re-inspection pass rate (Pass or Pass w/ Conditions, %)',
               ROUND(100*AVG(CAST(results IN ('Pass','Pass w/ Conditions') AS INT)),2) FROM silver
               WHERE is_completed AND inspection_category = 'Re-inspection'
        UNION ALL
        SELECT 'K4 avg violations per completed inspection (2018+ code)',
               ROUND(AVG(num_violations),2) FROM silver WHERE is_completed AND code_era='2018+'
        UNION ALL
        SELECT 'K5 high-risk facility fail rate (%)',
               ROUND(100*AVG(CAST(is_fail AS INT)),2) FROM silver WHERE is_completed AND risk_level='High'
        UNION ALL
        SELECT 'K6 complaint-driven inspection fail rate (%)',
               ROUND(100*AVG(CAST(is_fail AS INT)),2) FROM silver
               WHERE is_completed AND inspection_category='Complaint'
        UNION ALL
        SELECT 'K7 inspections not completed (out of business / no entry / not ready, %)',
               ROUND(100*AVG(CAST(NOT is_completed AS INT)),2) FROM silver""",
}
for name, q in gold_sql.items():
    df = spark.sql(q)
    df.write.format("delta").mode("overwrite").save(D(f"gold/{name}"))
    ev.log(f"\n-- gold/{name}")
    ev.show(spark.read.format("delta").load(D(f"gold/{name}")), 12, truncate=80)

# ---------------------------------------------------- DELTA OPERATIONS DEMO
ev.section("DELTA OPERATIONS on ops_demo (2025 inspections): APPEND, MERGE, schema evolution, time travel")
op = D("ops_demo")
cols = ["inspection_id", "dba_name", "facility_group", "risk_level", "inspection_date",
        "results", "num_violations"]
y25 = silver.where("inspection_year = 2025").select(*cols)
h1 = y25.where("month(inspection_date) <= 6")
h2 = y25.where("month(inspection_date) > 6")

h1.write.format("delta").mode("overwrite").save(op)                      # v0 CREATE
ev.log("v0 CREATE (Jan-Jun 2025) rows:", spark.read.format("delta").load(op).count())
h2.write.format("delta").mode("append").save(op)                         # v1 APPEND
ev.log("v1 APPEND (Jul-Dec 2025) rows:", spark.read.format("delta").load(op).count())

# v2 MERGE: 3 corrected records + 3 late-arriving new records (Jan 2026)
corrections = (spark.read.format("delta").load(op).where("results = 'Pass'").orderBy("inspection_id")
               .limit(3).withColumn("results", F.lit("Pass w/ Conditions"))
               .withColumn("num_violations", F.col("num_violations") + 1))
late = silver.where("inspection_date BETWEEN '2026-01-01' AND '2026-01-31'").select(*cols) \
    .orderBy("inspection_id").limit(3)
updates = corrections.unionByName(late)
corrected_id = corrections.first().inspection_id
ev.log("MERGE source (3 updates + 3 inserts):")
ev.show(updates, 6)
(DeltaTable.forPath(spark, op).alias("t")
 .merge(updates.alias("s"), "t.inspection_id = s.inspection_id")
 .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
ev.log("v2 MERGE rows:", spark.read.format("delta").load(op).count())

# v3 schema evolution: new column `inspector_note` via mergeSchema
with ev.capture():
    print("schema BEFORE:", spark.read.format("delta").load(op).columns)
new_rows = (silver.where("inspection_date BETWEEN '2026-02-01' AND '2026-02-28'").select(*cols)
            .orderBy("inspection_id").limit(2).withColumn("inspector_note", F.lit("follow-up required")))
try:
    new_rows.write.format("delta").mode("append").save(op)
except Exception as e:  # noqa: BLE001
    ev.log("Append with extra column WITHOUT mergeSchema rejected ->", err_line(e))
new_rows.write.format("delta").mode("append").option("mergeSchema", "true").save(op)
with ev.capture():
    print("schema AFTER :", spark.read.format("delta").load(op).columns)
ev.show(spark.read.format("delta").load(op).where("inspector_note IS NOT NULL"), 5)
ev.log("old rows have NULL in new column:",
       spark.read.format("delta").load(op).where("inspector_note IS NULL").count())

# v4 constraint on demo table
spark.sql(f"ALTER TABLE delta.`{op}` ADD CONSTRAINT non_negative_violations CHECK (num_violations >= 0)")
try:
    spark.read.format("delta").load(op).limit(1).withColumn("num_violations", F.lit(-5)) \
        .write.format("delta").mode("append").save(op)
except Exception as e:  # noqa: BLE001
    ev.log("CHECK constraint rejected negative violation count ->", err_line(e))

ev.section("TIME TRAVEL on ops_demo")
for v in [0, 1, 2, 3]:
    ev.log(f"versionAsOf {v}: rows =",
           spark.read.format("delta").option("versionAsOf", v).load(op).count())
ev.log(f"Corrected record {corrected_id} before (v1) and after (v2) MERGE:")
for v in [1, 2]:
    ev.show(spark.read.format("delta").option("versionAsOf", v).load(op)
            .where(F.col("inspection_id") == corrected_id).withColumn("version", F.lit(v)), 2)
ts0 = (DeltaTable.forPath(spark, op).history().where("version = 1")
       .select(F.date_format("timestamp", "yyyy-MM-dd HH:mm:ss.SSS")).first()[0])  # commit time of v1
ev.log(f"timestampAsOf '{ts0}' rows =",
       spark.read.format("delta").option("timestampAsOf", str(ts0)).load(op).count())

ev.section("TABLE HISTORY: ops_demo")
history(op)
ev.section("TABLE HISTORY: silver_inspections")
history(D("silver_inspections"))
ev.section("TABLE HISTORY: bronze_inspections")
history(D("bronze_inspections"))

ev.close()
spark.stop()
