"""Bronze -> Silver cleaning, data-quality rules and violation parsing (shared by s2 and s4)."""
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import CFG

VALID_RESULTS = ["Pass", "Fail", "Pass w/ Conditions", "Out of Business", "No Entry",
                 "Not Ready", "Business Not Located"]
COMPLETED = ["Pass", "Fail", "Pass w/ Conditions"]

STRING_COLS = ["dba_name", "aka_name", "license_no", "facility_type", "risk", "address",
               "city", "state", "zip", "inspection_type", "results", "violations"]


def _blank_to_null(c):
    t = F.trim(F.col(c))
    return F.when(t == "", None).otherwise(t)


def facility_group(col):
    f = F.lower(col)
    return (F.when(col.isNull(), "Unknown")
            .when(f.rlike("restaurant"), "Restaurant")
            .when(f.rlike("grocery"), "Grocery Store")
            .when(f.rlike("day ?care|children'?s? services"), "Daycare")
            .when(f.rlike("school|college|university"), "School")
            .when(f.rlike("bakery"), "Bakery")
            .when(f.rlike("long[ -]?term|nursing|assisted"), "Long-Term Care")
            .when(f.rlike("hospital"), "Hospital")
            .when(f.rlike("mobile|truck|cart"), "Mobile Food")
            .when(f.rlike("liquor|tavern|bar\\b|lounge"), "Bar / Liquor")
            .when(f.rlike("catering"), "Catering")
            .when(f.rlike("coffee|cafe"), "Coffee Shop")
            .when(f.rlike("gas station|convenience"), "Convenience / Gas")
            .otherwise("Other"))


def to_silver_candidates(bronze):
    """Type casting, standardisation and derived columns (no row filtering yet)."""
    d = bronze
    for c in STRING_COLS:
        d = d.withColumn(c, _blank_to_null(c))

    city_u = F.upper("city")
    zip5 = F.regexp_extract("zip", r"^(\d{5})", 1)
    lic = F.regexp_replace("license_no", r"\.0+$", "").cast("long")
    in_chicago_box = (F.col("latitude").between(41.6, 42.1) & F.col("longitude").between(-88.0, -87.5))
    vio_list = F.split(F.col("violations"), r"\s+\|\s+")

    d = (d
         .withColumn("dba_name", F.upper("dba_name"))
         .withColumn("aka_name", F.upper(F.coalesce("aka_name", "dba_name")))
         .withColumn("license_no", F.when(lic > 0, lic))
         .withColumn("facility_type_raw", F.col("facility_type"))
         .withColumn("facility_type", F.initcap(F.lower("facility_type")))
         .withColumn("facility_group", facility_group(F.col("facility_type")))
         .withColumn("risk_level", F.when(F.col("risk").rlike("Risk 1"), "High")
                     .when(F.col("risk").rlike("Risk 2"), "Medium")
                     .when(F.col("risk").rlike("Risk 3"), "Low")
                     .when(F.col("risk") == "All", "All").otherwise("Unknown"))
         .withColumn("city", F.when(F.levenshtein(city_u, F.lit("CHICAGO")) <= 2, "CHICAGO")
                     .when(F.col("city").isNull() & zip5.startswith("606"), "CHICAGO")
                     .otherwise(city_u))
         .withColumn("state", F.coalesce(F.upper("state"),
                                         F.when(F.col("city") == "CHICAGO", F.lit("IL"))))
         .withColumn("zip", F.when(zip5 != "", zip5))
         .withColumn("inspection_type", F.initcap(F.lower("inspection_type")))
         .withColumn("inspection_category",
                     F.when(F.lower("inspection_type").rlike("re-?insp"), "Re-inspection")
                     .when(F.lower("inspection_type").rlike("canvas"), "Canvass")
                     .when(F.lower("inspection_type").rlike("complaint"), "Complaint")
                     .when(F.lower("inspection_type").rlike("license"), "License")
                     .otherwise("Other"))
         .withColumn("is_completed", F.col("results").isin(COMPLETED))
         .withColumn("is_fail", F.col("results") == "Fail")
         .withColumn("latitude", F.when(in_chicago_box, F.col("latitude")))
         .withColumn("longitude", F.when(in_chicago_box, F.col("longitude")))
         .withColumn("num_violations", F.when(F.col("violations").isNull(), 0).otherwise(F.size(vio_list)))
         .withColumn("violation_codes",
                     F.when(F.col("violations").isNull(), F.array().cast("array<int>"))
                     .otherwise(F.transform(vio_list, lambda x: F.regexp_extract(x, r"^\s*(\d+)\.", 1).cast("int"))))
         .withColumn("code_era", F.when(F.col("inspection_date") >= F.lit(CFG["new_violation_code_date"]).cast("date"), "2018+")
                     .otherwise("pre-2018"))
         .withColumn("inspection_year", F.year("inspection_date"))
         .withColumn("inspection_month", F.month("inspection_date"))
         .drop("location", "risk"))
    return d


def dq_rules():
    """(name, severity, condition-that-FAILS). Critical rows go to quarantine."""
    today = F.lit(CFG["download_date"]).cast("date")
    return [
        ("inspection_id_not_null", "critical", F.col("inspection_id").isNull()),
        ("inspection_date_not_null", "critical", F.col("inspection_date").isNull()),
        ("inspection_date_not_in_future", "critical", F.col("inspection_date") > today),
        ("inspection_date_after_2010", "critical", F.col("inspection_date") < F.lit("2010-01-01").cast("date")),
        ("results_in_valid_set", "critical", ~F.coalesce(F.col("results").isin(VALID_RESULTS), F.lit(False))),
        ("dba_name_not_null", "critical", F.col("dba_name").isNull()),
        ("license_present", "warning", F.col("license_no").isNull()),
        ("zip_valid", "warning", F.col("zip").isNull()),
        ("geo_in_chicago", "warning", F.col("latitude").isNull()),
        ("facility_type_known", "warning", F.col("facility_type").isNull()),
        ("risk_known", "warning", F.col("risk_level") == "Unknown"),
        ("violations_present_for_fail", "warning", F.col("is_fail") & (F.col("num_violations") == 0)),
    ]


def apply_dq(df):
    rules = dq_rules()
    errs = F.array_compact(F.array(*[F.when(cond, F.lit(n)) for n, sev, cond in rules if sev == "critical"]))
    warns = F.array_compact(F.array(*[F.when(cond, F.lit(n)) for n, sev, cond in rules if sev == "warning"]))
    return df.withColumn("dq_errors", errs).withColumn("dq_warnings", warns)


def dedupe(df):
    """Drop exact duplicates, then keep one row per inspection_id (richest / latest)."""
    biz_cols = [c for c in df.columns if not c.startswith("_")]
    d = df.dropDuplicates(biz_cols)
    w = Window.partitionBy("inspection_id").orderBy(F.col("num_violations").desc(), F.col("_ingest_ts").desc())
    return d.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


VIOLATION_RE = r"(?s)^\s*(\d+)\.\s*(.*?)(?:\s+-\s+Comments:\s*(.*))?$"


def explode_violations(silver):
    v = (silver.where(F.col("violations").isNotNull())
         .select("inspection_id", "inspection_date", "inspection_year", "results", "is_fail",
                 "risk_level", "facility_group", "code_era",
                 F.posexplode(F.split("violations", r"\s+\|\s+")).alias("pos", "violation_text")))
    return (v.withColumn("violation_code", F.regexp_extract("violation_text", VIOLATION_RE, 1).cast("int"))
            .withColumn("violation_title", F.upper(F.trim(F.regexp_extract("violation_text", VIOLATION_RE, 2))))
            .withColumn("violation_comment", F.regexp_extract("violation_text", VIOLATION_RE, 3))
            .drop("violation_text"))
