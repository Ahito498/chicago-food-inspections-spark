"""Builds the all-in-one submission PDF: cover + links, report, run instructions, full source code.

Usage (from the project root):  python3 report/build_submission.py
Needs pandoc and xelatex.
"""
import os
import re
import subprocess

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO = "https://github.com/Ahito498/chicago-food-inspections-spark"
OUT = "Hassan_Ahmed_Rashwan_202202121_Spark_Submission.pdf"


def read(rel):
    with open(os.path.join(ROOT, rel)) as f:
        return f.read()


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()


commit = git("rev-parse", "--short", "HEAD")
blob = f"{REPO}/blob/main"

FILES = [  # (path, language, purpose)
    ("config/config.json", "json", "Paths, Spark settings, download date, batch ranges"),
    ("requirements.txt", "text", "Python dependencies"),
    ("run_all.sh", "bash", "Runs the whole pipeline end to end"),
    ("src/common.py", "python", "Spark + Delta session, explicit schema, evidence logger, timing"),
    ("src/transforms.py", "python", "Silver cleaning, data-quality rules, de-duplication, violation parser"),
    ("src/s1_csv_to_parquet.py", "python", "Section 2: CSV to Parquet, query and compression comparison"),
    ("src/s2_lakehouse.py", "python", "Section 3: Bronze/Silver/Gold, DQ, constraints, Delta operations"),
    ("src/s3_analysis.py", "python", "Section 4: KPIs, outcome and violation analysis, charts"),
    ("src/s4_incremental_optimization.py", "python", "Section 5: incremental MERGE loads, optimisations"),
    ("src/s5_perf_charts.py", "python", "Performance chart from the JSON evidence"),
]
EVIDENCE = [
    ("outputs/s1_csv_vs_parquet.txt", "Schemas, query results, Q2 plans, storage and codec measurements"),
    ("outputs/s2_lakehouse.txt", "Bronze/Silver schemas, DQ results, quarantine, constraints, Delta ops, history"),
    ("outputs/s3_analysis.txt", "KPIs, outcome tables, violation patterns"),
    ("outputs/s4_incremental_optimization.txt", "Batch runs, re-runs, explain(\"formatted\") plans, timings"),
    ("outputs/figures/", "Charts used in the report"),
]

cover = f"""---
title: "Chicago Food Inspections: Spark Lakehouse Pipeline"
subtitle: "Big Data Engineering with Apache Spark: Lab Submission"
author: "Hassan Ahmed Rashwan | ID 202202121"
date: "19 December 2026"
geometry: margin=1.8cm
fontsize: 10pt
---

# Submission summary

| Item | Link / value |
|---------------------|------------------------------------------------------------|
| **Git repository** | <{REPO}> |
| Submitted version | branch `main`, commit `{commit}` |
| Run instructions | [README.md]({blob}/README.md) (also Appendix A) |
| Report | Part 1 of this document; also [Hassan_Ahmed_Rashwan_202202121_Spark_Report.pdf]({blob}/Hassan_Ahmed_Rashwan_202202121_Spark_Report.pdf) |
| Source code | [src/]({REPO}/tree/main/src) (also Appendix B) |
| Configuration | [config/config.json]({blob}/config/config.json) |
| Run evidence | [outputs/]({REPO}/tree/main/outputs) (also Appendix C) |
| Dataset | City of Chicago Food Inspections, downloaded 2026-12-19, full dataset (320,100 rows, 2010-01-04 to 2026-12-17): <https://data.cityofchicago.org/Health-Human-Services/Food-Inspections/4ijn-s7e5> |

As the brief requires, the repository contains no dataset and no generated Parquet or Delta files. `.gitignore` excludes the `data/` folder, and `run_all.sh` downloads the CSV on the first run.

**Brief coverage**

| Brief section | Where | Code |
|------------------------------------|----------|----------------------------------|
| 1 Dataset | Report §1 | `src/common.py` |
| 2 CSV to Parquet, queries, plans, storage, codecs | Report §2 | `src/s1_csv_to_parquet.py` |
| 3 Bronze/Silver/Gold, DQ, APPEND, MERGE, time travel, schema evolution, history, constraints | Report §3 | `src/s2_lakehouse.py`, `src/transforms.py` |
| 4 KPIs, outcomes, violations, findings | Report §4 | `src/s3_analysis.py` |
| 5 Incremental batches, idempotent re-runs, optimisations, `explain("formatted")` | Report §5 | `src/s4_incremental_optimization.py` |
| 6 Git repository, code, config, run instructions, report | This page, Appendices A–C | whole repository |

\\newpage

\\tableofcontents

\\newpage

"""

# Part 1: the report body (drop its own YAML header, shift numbering into "Part 1")
report = read("report/REPORT.md")
report = re.sub(r"\A---.*?---\s*", "", report, flags=re.S)
report = report.replace("`src/` (one script per section)", f"[`src/`]({REPO}/tree/main/src) (one script per section)")
part1 = "# Part 1: Report\n\n" + re.sub(r"^# ", "## ", report, flags=re.M)

# Appendix A: README (shift headings down)
readme = read("README.md")
readme = re.sub(r"\A# .*\n+\*\*Hassan.*\n+", "", readme)
readme = re.sub(r"^## ", "### ", readme, flags=re.M)
appA = "\\newpage\n\n# Appendix A: Run instructions (README.md)\n\n" + readme

# Appendix B: full source code
appB = ["\\newpage\n\n# Appendix B: Source code\n",
        "| File | Purpose | Lines |\n|----------------------------------|----------------------------------------------|-----:|"]
for p, _, purpose in FILES:
    appB.append(f"| [`{p}`]({blob}/{p}) | {purpose} | {len(read(p).splitlines())} |")
appB.append("")
for p, lang, _ in FILES:
    appB.append(f"## `{p}`\n\n<{blob}/{p}>\n\n```{lang}\n{read(p).rstrip()}\n```\n")

# Appendix C: evidence index
appC = ["# Appendix C: Evidence files\n",
        "| File | Contents |\n|------------------------------------------|----------------------------------------------|"]
for p, what in EVIDENCE:
    link = f"{REPO}/tree/main/{p}" if p.endswith("/") else f"{blob}/{p}"
    appC.append(f"| [`{p}`]({link}) | {what} |")
appC.append("\nEach `.txt` file has a matching `.json` file with the same measurements in machine-readable form. "
            "Re-running `./run_all.sh` regenerates all of them.")

md = cover + part1 + "\n" + appA + "\n" + "\n".join(appB) + "\n" + "\n".join(appC) + "\n"
src = os.path.join(ROOT, "report", "SUBMISSION.md")
with open(src, "w") as f:
    f.write(md)

subprocess.run(["pandoc", "SUBMISSION.md", "-o", os.path.join(ROOT, OUT), "--pdf-engine=xelatex",
                "-H", "header.tex", "-V", "toc-depth=2", "-V", "colorlinks=true",
                "-V", "mainfont=Helvetica Neue", "-V", "monofont=Menlo", "--highlight-style=tango",
                "--resource-path=."], cwd=os.path.join(ROOT, "report"), check=True)
print("built", OUT, "commit", commit)
