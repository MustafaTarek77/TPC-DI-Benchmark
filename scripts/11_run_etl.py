"""Step 11: run the WHOLE TPC-DI ETL in the order the benchmark requires, record the times, and run the audit.

  Batch 0 : validation on the empty warehouse
  Batch 1 : historical load (all tables)           -> validation
  Batch 2 : incremental update 1                   -> visibility_1, validation
  Batch 3 : incremental update 2                   -> visibility_2, validation
  Then    : the TPC audit script

Every phase is timed (control.phase_timing). The timed ETL work is the sum of the phase times; the audit-file loading
and the final audit are not part of it."""
import subprocess, sys, time, json, configparser, argparse
from pathlib import Path
from di_common import base_args, connect, Phase, SQL_DIR

HERE = Path(__file__).resolve().parent
PROJECT_DIR = HERE.parent

# Read additional ETL settings from config.ini
config = configparser.ConfigParser()
config.read(PROJECT_DIR / "config.ini")

etl_config = config["ETL"] if "ETL" in config else {}

default_skip_audit = etl_config.getboolean("skip_audit", fallback=False)
default_json = etl_config.get("json", fallback="").strip() or None

# Load common settings and allow command-line overrides
p = base_args("Run the complete TPC-DI ETL")

p.add_argument(
    "--skip-audit",
    action=argparse.BooleanOptionalAction,
    default=default_skip_audit,
    help="skip the final audit"
)

p.add_argument(
    "--json",
    default=default_json,
    help="write phase timings to this JSON file"
)

a = p.parse_args()
common = ["--source", a.source, "--db", a.db, "--threads", str(a.threads), "--memory", a.memory]

def step(script, *extra):
    r = subprocess.run([sys.executable, str(HERE / script), *common, *extra], capture_output=True, text=True)
    if r.returncode != 0:
        print(r.stdout, r.stderr, sep="\n")
        raise SystemExit(f"{script} failed")
    return r.stdout

def sql_phase(batch, name, *files):
    """run SQL files (validation / visibility) inside a timed phase; the connection is closed afterwards so that
    the next script can open the database file"""
    con = connect(a.db, a.threads, a.memory)
    try:
        with Phase(con, batch, name):
            for f in files:
                con.execute((SQL_DIR / f).read_text())
    finally:
        con.close()

t0 = time.perf_counter()
step("01_create_warehouse.py")
step("03_load_audit.py")                                  # audit numbers are used by the steps' own comparisons
sql_phase(0, "Validation", "tpcdi_validation.sql")        # empty warehouse = batch 0

print("Batch 1 (historical load) ...")
for s in ("02_load_reference.py", "04_load_broker.py", "05_load_company_security_financial.py",
          "06_load_customer_account.py", "07_load_prospect.py", "08_load_trade.py", "09_load_facts.py"):
    step(s)
sql_phase(1, "Validation", "tpcdi_validation.sql")

for b, vis in ((2, "tpcdi_visibility_1.sql"), (3, "tpcdi_visibility_2.sql")):
    print(f"Batch {b} (incremental update {b - 1}) ...")
    step("10_incremental.py", "--batches", str(b))
    sql_phase(b, "Visibility", vis)
    sql_phase(b, "Validation", "tpcdi_validation.sql")
wall = time.perf_counter() - t0

# ---------------------------------------------------------------- timings
con = connect(a.db, a.threads, a.memory)
rows = con.execute("SELECT batch_id, phase, seconds FROM control.phase_timing ORDER BY finished_at").fetchall()
tot = {b: sum(s for bb, _, s in rows if bb == b) for b in (0, 1, 2, 3)}
print("\nPhase times (seconds):")
for b in (0, 1, 2, 3):
    print(f"  Batch {b}: total {tot[b]:8.2f}")
    for bb, ph, s in rows:
        if bb == b: print(f"      {ph:<28}{s:8.2f}")
print(f"  ETL total (sum of phases): {sum(tot.values()):.2f} s      wall clock incl. process start-up: {wall:.2f} s")
if a.json:
    json_path = Path(a.json)
    if not json_path.is_absolute():
        json_path = PROJECT_DIR / json_path
    json_path.parent.mkdir(parents=True, exist_ok=True)
    json_path.write_text(
        json.dumps(
            {
                "phases": [
                    {"batch": b, "phase": ph, "seconds": s}
                    for b, ph, s in rows
                ],
                "batch_totals": tot,
                "etl_seconds": sum(tot.values()),
                "wall_seconds": wall
            },
            indent=2
        )
    )
    print(f"Benchmark results saved to: {json_path}")
# ---------------------------------------------------------------- audit
if not a.skip_audit:
    res = con.execute((SQL_DIR / "audit.sql").read_text()).fetchall()
    bad = [r for r in res if r[2] != "OK"]
    print(f"\nAudit: {len(res) - len(bad)} checks OK, {len(bad)} not OK (of {len(res)})")
    for test, batch, result, *_ in bad:
        print(f"  {str(test):<42} batch={batch}  {result}")
con.close()