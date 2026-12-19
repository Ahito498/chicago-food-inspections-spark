"""Builds the performance figure from the JSON evidence written by s1 and s4 (no Spark needed)."""
import json

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from common import path  # noqa: E402

s1 = json.load(open(path("outputs_dir", "s1_csv_vs_parquet.json")))
s4 = json.load(open(path("outputs_dir", "s4_incremental_optimization.json")))
plt.rcParams.update({"figure.dpi": 130, "font.size": 8})
fig, ax = plt.subplots(1, 3, figsize=(12, 3.4))

q = s1["query_timing"]
names = [k.split(" ")[0] for k in q]
x = range(len(names))
ax[0].bar([i - .2 for i in x], [v["csv_s"] for v in q.values()], .4, label="CSV", color="#adb5bd")
ax[0].bar([i + .2 for i in x], [v["parquet_s"] for v in q.values()], .4, label="Parquet (snappy, by year)", color="#457b9d")
ax[0].set_xticks(list(x), names); ax[0].set(title="Query time, median of 3 runs (s)"); ax[0].legend()

st = s1["storage"]
labels = ["CSV", "none", "snappy", "gzip", "zstd"]
vals = [st["csv (raw)"]["mb"]] + [st[f"parquet {c} (by year)"]["mb"] for c in labels[1:]]
ax[1].bar(labels, vals, color=["#adb5bd", "#a8dadc", "#457b9d", "#1d3557", "#e76f51"])
for i, v in enumerate(vals):
    ax[1].text(i, v + 5, f"{v:.0f}", ha="center")
ax[1].set(title="Storage size (MB)")

o = [("partition\npruning", s4["pruning"]["flat_s"], s4["pruning"]["partitioned_s"]),
     ("caching\n(5 queries)", s4["caching"]["no_cache_s"], s4["caching"]["cached_s"]),
     ("broadcast\njoin", s4["broadcast"]["smj_s"], s4["broadcast"]["bhj_s"])]
x = range(len(o))
ax[2].bar([i - .2 for i in x], [a for _, a, _ in o], .4, label="before", color="#adb5bd")
ax[2].bar([i + .2 for i in x], [b for _, _, b in o], .4, label="after", color="#2a9d8f")
ax[2].set_xticks(list(x), [n for n, _, _ in o]); ax[2].set(title="Optimisations (s)"); ax[2].legend()
plt.tight_layout(); plt.savefig(path("outputs_dir", "figures", "f0_performance.png")); plt.close()
print("ok")
