"""Run TPC-DI validation + audit SQL using defaults from config.ini.

Run without arguments:
    python scripts/check_audit.py

Configure the target database and audit options in the [AUDIT] section of config.ini.
Command-line options remain available and override config.ini when supplied.
All SQL work is performed inside a transaction that is rolled back.
"""
import argparse
from pathlib import Path

from di_common import connect, SQL_DIR, PROJECT, CONFIG_FILE, config


def config_db():
    """AUDIT.db overrides PROJECT.db; relative paths are resolved from project root."""
    configured = config.get("AUDIT", "db", fallback="").strip()
    if not configured:
        configured = config["PROJECT"]["db"].strip()
    path = Path(configured).expanduser()
    return path if path.is_absolute() else PROJECT / path


def config_only():
    """Read comma-separated check-name prefixes from AUDIT.only."""
    raw = config.get("AUDIT", "only", fallback="")
    return [item.strip() for item in raw.split(",") if item.strip()]


p = argparse.ArgumentParser(description="Run TPC-DI validation and audit checks")
p.add_argument("--db", default=None, help="Override [AUDIT] db / [PROJECT] db in config.ini")
p.add_argument("--only", nargs="*", default=None,
               help="Override [AUDIT] only; show checks whose names start with these prefixes")
p.add_argument("--all", dest="show_all", action="store_true", default=None,
               help="Override config and show passing checks too")
p.add_argument("--failures-only", dest="show_all", action="store_false",
               help="Override config and show only failed checks")
p.add_argument("--final", dest="final", action="store_true", default=None,
               help="Override config and use validation messages already stored by the ETL")
p.add_argument("--revalidate", dest="final", action="store_false",
               help="Override config and rerun tpcdi_validation.sql before the audit")
a = p.parse_args()

# Config values are defaults; explicit CLI options take precedence.
db_path = Path(a.db).expanduser() if a.db else config_db()
if not db_path.is_absolute():
    db_path = PROJECT / db_path
only = a.only if a.only is not None else config_only()
show_all = a.show_all if a.show_all is not None else config.getboolean("AUDIT", "show_all", fallback=False)
final = a.final if a.final is not None else config.getboolean("AUDIT", "final", fallback=True)
threads = config.getint("DUCKDB", "threads", fallback=4)
memory = config.get("DUCKDB", "memory", fallback="8GB")

print(f"Audit database: {db_path}")
print(f"Mode: {'stored final validation messages' if final else 'recalculate validation messages'}")

con = connect(str(db_path), threads=threads, memory=memory)
try:
    con.execute("BEGIN")
    try:
        if not final:
            con.execute((SQL_DIR / "tpcdi_validation.sql").read_text())
            # Several audit tests compare batch N with batch N-1. Add a zero baseline
            # when only Batch 1 has been loaded.
            if con.execute("SELECT max(BatchID) FROM DImessages").fetchone()[0] == 1:
                con.execute("""INSERT INTO DImessages
                               SELECT MessageDateAndTime, 0, MessageSource, MessageText, MessageType, '0'
                               FROM DImessages
                               WHERE MessageType = 'Validation'
                                 AND BatchID = 1 AND MessageData IS NOT NULL""")
        rows = con.execute((SQL_DIR / "audit.sql").read_text()).fetchall()
    finally:
        con.execute("ROLLBACK")
finally:
    con.close()

selected = [r for r in rows if not only or any(str(r[0]).startswith(prefix) for prefix in only)]
failed = [r for r in selected if str(r[2]).strip().upper() != "OK"]
passed = len(selected) - len(failed)

for test, batch, result, *_ in selected:
    if not show_all and str(result).strip().upper() == "OK":
        continue
    print(f"{str(test):<40} batch={batch}  {result}")

print(f"\n{passed} checks OK, {len(failed)} not OK (of {len(selected)} selected)")
