"""Section 4: KPIs, outcome analysis, violation patterns, findings + charts."""
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import Evidence, get_spark, path  # noqa: E402

spark = get_spark("s3-analysis")
ev = Evidence("s3_analysis")
FIG = path("outputs_dir", "figures")
os.makedirs(FIG, exist_ok=True)
D = lambda name: path("delta_dir", name)  # noqa: E731
gold = lambda name: spark.read.format("delta").load(D(f"gold/{name}"))  # noqa: E731

silver = spark.read.format("delta").load(D("silver_inspections"))
viol = spark.read.format("delta").load(D("silver_violations"))
silver.createOrReplaceTempView("silver")
viol.createOrReplaceTempView("violations")
plt.rcParams.update({"figure.dpi": 130, "font.size": 9})

# ------------------------------------------------------------------- KPIs
ev.section("KPIs (gold/kpis)")
kpis = gold("kpis")
ev.show(kpis, 10, truncate=90)
ev.results["kpis"] = {r.kpi: r.value for r in kpis.collect()}

# ------------------------------------------------------- outcomes by time
ev.section("Outcomes by year (gold/outcomes_by_year)")
by_year = gold("outcomes_by_year").orderBy("year")
ev.show(by_year, 20)
py = by_year.toPandas()
ev.results["by_year"] = py.to_dict("records")

fig, ax = plt.subplots(1, 2, figsize=(11, 3.6))
comp = py[["pass", "pass_w_conditions", "fail"]].div(py[["pass", "pass_w_conditions", "fail"]].sum(1), axis=0) * 100
ax[0].stackplot(py.year, comp["pass"], comp["pass_w_conditions"], comp["fail"],
                labels=["Pass", "Pass w/ Conditions", "Fail"], colors=["#4c9f70", "#f2b134", "#d1495b"])
ax[0].set(title="Outcome mix of completed inspections (%)", xlabel="year", ylim=(0, 100))
ax[0].legend(loc="lower left", fontsize=7)
ax[0].axvline(2018.5, color="k", ls="--", lw=.8)
ax[0].text(2018.6, 92, "new code\n(Jul 2018)", fontsize=7)
ax[1].bar(py.year, py.inspections, color="#457b9d")
ax[1].set(title="Inspections per year (2026 = to 17 Dec)", xlabel="year")
ax[1].set_xticks(py.year[::2])
plt.tight_layout(); plt.savefig(f"{FIG}/f1_outcomes_by_year.png"); plt.close()

ev.section("Seasonality: fail rate by month (gold/monthly_outcomes)")
ev.show(gold("monthly_outcomes"), 12)

# --------------------------------------------- outcomes by risk / facility
ev.section("Outcomes by risk level")
by_risk = spark.sql("""
  SELECT risk_level, COUNT(*) inspections,
         ROUND(100*AVG(CAST(results='Pass' AS INT)),2) pass_pct,
         ROUND(100*AVG(CAST(results='Pass w/ Conditions' AS INT)),2) pwc_pct,
         ROUND(100*AVG(CAST(is_fail AS INT)),2) fail_pct
  FROM silver WHERE is_completed GROUP BY risk_level ORDER BY inspections DESC""")
ev.show(by_risk)
ev.results["by_risk"] = [r.asDict() for r in by_risk.collect()]

ev.section("Outcomes by facility group (>= 1000 inspections)")
by_fac = spark.sql("""
  SELECT facility_group, COUNT(*) inspections,
         ROUND(100*AVG(CAST(results='Pass' AS INT)),2) pass_pct,
         ROUND(100*AVG(CAST(results='Pass w/ Conditions' AS INT)),2) pwc_pct,
         ROUND(100*AVG(CAST(is_fail AS INT)),2) fail_pct
  FROM silver WHERE is_completed GROUP BY facility_group HAVING COUNT(*) >= 1000
  ORDER BY fail_pct DESC""")
ev.show(by_fac, 20)
pf = by_fac.toPandas()
ev.results["by_facility"] = pf.to_dict("records")
fig, ax = plt.subplots(figsize=(7, 3.8))
pf = pf.sort_values("fail_pct")
ax.barh(pf.facility_group, pf.fail_pct, color="#d1495b")
for i, v in enumerate(pf.fail_pct):
    ax.text(v + .3, i, f"{v:.1f}%", va="center", fontsize=7)
ax.set(title="Fail rate by facility group (completed inspections)", xlabel="fail rate %")
plt.tight_layout(); plt.savefig(f"{FIG}/f2_fail_rate_by_facility.png"); plt.close()

ev.section("Outcomes by inspection category (gold/outcomes_by_category)")
ev.show(gold("outcomes_by_category"))

ev.section("Location: ZIP codes with highest / lowest fail rate (>= 500 inspections)")
z = gold("zip_summary")
ev.show(z.orderBy(F.desc("fail_rate_pct")), 10)
ev.show(z.orderBy("fail_rate_pct"), 10)
pz = z.toPandas()
ev.results["zip_fail_range"] = [float(pz.fail_rate_pct.min()), float(pz.fail_rate_pct.max())]
fig, ax = plt.subplots(figsize=(5.2, 5.6))
sc = ax.scatter(pz.lon, pz.lat, s=pz.inspections / 60, c=pz.fail_rate_pct, cmap="RdYlGn_r", edgecolor="k", lw=.3)
plt.colorbar(sc, label="fail rate %")
ax.set(title="Fail rate by ZIP (bubble = inspection volume)", xlabel="longitude", ylabel="latitude")
plt.tight_layout(); plt.savefig(f"{FIG}/f3_fail_rate_by_zip.png"); plt.close()

# -------------------------------------------------------------- violations
ev.section("Most common violations, 2018+ code (gold/top_violations)")
tv = gold("top_violations").where("code_era = '2018+'")
ev.show(tv.orderBy(F.desc("occurrences")).drop("code_era"), 10, truncate=55)
ev.section("Violations most associated with FAILED inspections (2018+, share of fails)")
tvf = tv.where("inspections_cited >= 1000").orderBy(F.desc("pct_of_failed_inspections"))
ev.show(tvf.drop("code_era"), 10, truncate=55)
ev.section("Violations with the highest fail rate when cited (2018+, >= 1000 citations)")
ev.show(tv.where("inspections_cited >= 1000").orderBy(F.desc("fail_rate_when_cited_pct")).drop("code_era"), 8, truncate=55)
ptv = tvf.limit(10).toPandas()
ev.results["top_fail_violations"] = ptv.to_dict("records")
fig, ax = plt.subplots(figsize=(8, 3.8))
lab = [f"#{c} {t[:45].title()}" for c, t in zip(ptv.violation_code, ptv.violation_title)][::-1]
ax.barh(lab, ptv.pct_of_failed_inspections[::-1], color="#e76f51")
ax.set(title="Top violations in failed inspections (2018+): % of failed inspections citing it",
       xlabel="% of failed inspections")
plt.tight_layout(); plt.savefig(f"{FIG}/f4_top_violations_in_fails.png"); plt.close()

ev.section("Pattern: fail rate by number of violations cited (2018+)")
nv = spark.sql("""
  SELECT CASE WHEN num_violations >= 10 THEN '10+' ELSE LPAD(CAST(num_violations AS STRING),2,'0') END AS n_violations,
         COUNT(*) inspections, ROUND(100*AVG(CAST(is_fail AS INT)),2) fail_pct
  FROM silver WHERE is_completed AND code_era='2018+' GROUP BY 1 ORDER BY 1""")
ev.show(nv, 12)

ev.section("Pattern: violation pairs that co-occur most in failed inspections (2018+)")
pairs = spark.sql("""
  SELECT a.violation_code code_a, b.violation_code code_b, COUNT(*) failed_inspections
  FROM (SELECT DISTINCT inspection_id, violation_code, is_fail, code_era FROM violations) a
  JOIN (SELECT DISTINCT inspection_id, violation_code FROM violations) b
    ON a.inspection_id=b.inspection_id AND a.violation_code < b.violation_code
  WHERE a.is_fail AND a.code_era='2018+'
  GROUP BY 1,2 ORDER BY failed_inspections DESC LIMIT 10""")
ev.show(pairs)

ev.section("Pattern: what happens at the NEXT inspection after a Fail (same license)")
w = Window.partitionBy("license_no").orderBy("inspection_date", "inspection_id")
nxt = (silver.where("license_no IS NOT NULL")
       .withColumn("next_result", F.lead("results").over(w))
       .withColumn("days_to_next", F.datediff(F.lead("inspection_date").over(w), "inspection_date"))
       .where("results = 'Fail' AND next_result IS NOT NULL"))
after_fail = (nxt.groupBy("next_result").agg(F.count("*").alias("n"),
                                              F.expr("percentile_approx(days_to_next, 0.5)").alias("median_days"))
              .withColumn("pct", F.round(100 * F.col("n") / F.sum("n").over(Window.partitionBy()), 2))
              .orderBy(F.desc("n")))
ev.show(after_fail)
ev.results["after_fail"] = [r.asDict() for r in after_fail.collect()]

ev.section("Pattern: repeat failures per establishment (license)")
rep = spark.sql("""
  WITH f AS (SELECT license_no, SUM(CAST(is_fail AS INT)) fails FROM silver
             WHERE license_no IS NOT NULL AND is_completed GROUP BY license_no)
  SELECT CASE WHEN fails>=3 THEN '3+' ELSE CAST(fails AS STRING) END fails, COUNT(*) establishments,
         ROUND(100*COUNT(*)/SUM(COUNT(*)) OVER (),2) pct
  FROM f GROUP BY 1 ORDER BY 1""")
ev.show(rep)
ev.results["repeat_fail"] = [r.asDict() for r in rep.collect()]

ev.close()
spark.stop()
