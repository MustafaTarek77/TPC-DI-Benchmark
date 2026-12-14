"""Step 13: tables and figures from results/benchmark.csv and results/phase_times.csv."""
import argparse
import numpy as np, pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pathlib import Path
from di_common import PROJECT

p = argparse.ArgumentParser()
p.add_argument("--results", default=str(PROJECT / "results"))
a = p.parse_args()
res = Path(a.results); fig = res / "figures_di"; fig.mkdir(exist_ok=True)

b = pd.read_csv(res / "benchmark.csv")
if b.empty:
    raise SystemExit("results/benchmark.csv has no rows yet - run 12_benchmark.py first")
ph = pd.read_csv(res / "phase_times.csv")
num = [c for c in b.columns if c not in ("audit_ok", "audit_not_ok")]
g = b.groupby("sf")[num].median().drop(columns="run")
g["rows_total"] = g.rows_b1 + g.rows_b2 + g.rows_b3
audit = b[b.run == 1].set_index("sf")[["audit_ok", "audit_not_ok"]]
SF = list(g.index)

pd.set_option("display.width", 200)
print("=== per scale factor (median over runs) ===")
print(g[["rows_total", "source_gb", "db_gb", "gen_seconds", "etl_seconds", "b1_seconds", "b2_seconds", "b3_seconds"]].round(2))
print("\n=== TPC-DI elapsed times (from the phase-complete records) and throughput ===")
print(g[["EH", "EI1", "EI2", "TH", "TI1", "TI2", "RPS_actual", "RPS_official"]].round(1))
print("\n=== audit (first run) ===")
print(audit)
print("\n=== peak memory of the ETL (GB) ===")
print(g.peak_rss_gb.round(2).to_string())
if len(SF) > 1:
    k = np.polyfit(np.log(g.rows_total), np.log(g.etl_seconds), 1)[0]
    print(f"\nscaling exponent, ETL time vs total rows (1.0 = linear): {k:.2f}")
g.round(3).to_csv(res / "summary_benchmark.csv")

# phase table: median over runs
pt = ph.groupby(["sf", "batch", "phase"]).seconds.median().reset_index()
pt.to_csv(res / "summary_phases.csv", index=False)
top = SF[-1]
print(f"\n=== slowest phases at SF {top} ===")
print(pt[pt.sf == top].nlargest(10, "seconds").round(2).to_string(index=False))

# ---- figures
fig1, ax = plt.subplots(1, 2, figsize=(10, 4))
ax[0].bar([str(s) for s in SF], g.b1_seconds, label="Batch 1 (historical)")
ax[0].bar([str(s) for s in SF], g.b2_seconds, bottom=g.b1_seconds, label="Batch 2")
ax[0].bar([str(s) for s in SF], g.b3_seconds, bottom=g.b1_seconds + g.b2_seconds, label="Batch 3")
ax[0].set(xlabel="TPC-DI scale factor", ylabel="seconds (sum of phases)", title="ETL time"); ax[0].legend()
ax[1].plot(SF, g.etl_seconds, "o-", label="measured")
ax[1].plot(SF, g.etl_seconds.iloc[0] * np.array(SF) / SF[0], ":", c="gray", label="ideal linear")
ax[1].set(xlabel="TPC-DI scale factor", ylabel="seconds", title="Total ETL time vs ideal"); ax[1].legend()
for x in ax: x.grid(alpha=.3)
plt.tight_layout(); plt.savefig(fig / "etl_time.png", dpi=200); plt.close()

plt.figure(figsize=(5.5, 4))
plt.plot(SF, g.TH, "o-", label="TH (historical load)")
plt.plot(SF, g[["TI1", "TI2"]].min(axis=1), "s-", label="min(TI1, TI2) (updates)")
plt.xlabel("TPC-DI scale factor"); plt.ylabel("rows / second"); plt.title("Throughput (actual elapsed time)")
plt.legend(); plt.grid(alpha=.3); plt.tight_layout(); plt.savefig(fig / "throughput.png", dpi=200); plt.close()

b1 = pt[(pt.sf == top) & (pt.batch == 1)].nlargest(10, "seconds").iloc[::-1]
plt.figure(figsize=(6.5, 4)); plt.barh(b1.phase, b1.seconds)
plt.xlabel("seconds"); plt.title(f"Batch 1: 10 slowest phases, SF {top}"); plt.tight_layout()
plt.savefig(fig / "phases_batch1.png", dpi=200); plt.close()

plt.figure(figsize=(6, 5))
for phase in pt[(pt.sf == top) & (pt.batch == 1)].nlargest(6, "seconds").phase:
    d = pt[(pt.batch == 1) & (pt.phase == phase)].sort_values("sf")
    plt.plot(d.sf, d.seconds, "o-", label=phase)
plt.xscale("log"); plt.yscale("log"); plt.xlabel("TPC-DI scale factor"); plt.ylabel("seconds")
plt.title("Batch 1: scaling of the slowest phases"); plt.legend(fontsize=7); plt.grid(alpha=.3, which="both")
plt.tight_layout(); plt.savefig(fig / "phase_scaling.png", dpi=200); plt.close()

plt.figure(figsize=(9, 4)); 
sub = g[["gen_seconds"]].join(g[["etl_seconds"]])
x = np.arange(len(SF)); plt.bar(x - .2, sub.gen_seconds, .4, label="DIGen generation (not part of the metric)")
plt.bar(x + .2, sub.etl_seconds, .4, label="ETL"); plt.xticks(x, SF); plt.xlabel("TPC-DI scale factor"); plt.ylabel("seconds")
plt.legend(); plt.grid(alpha=.3); plt.tight_layout(); plt.savefig(fig / "generation_vs_etl.png", dpi=200); plt.close()
print(f"\nfigures in {fig}")