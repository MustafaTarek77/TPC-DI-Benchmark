"""Step 1: create an empty TPC-DI warehouse (schema dw + control tables)."""
import os
from di_common import base_args, connect, SQL_DIR

a = base_args("Create the empty TPC-DI warehouse").parse_args()
if os.path.exists(a.db):
    os.remove(a.db)                       # always start from an empty warehouse
con = connect(a.db, a.threads, a.memory)
con.execute((SQL_DIR / "01_create_schema.sql").read_text())
con.execute("""CREATE TABLE control.phase_timing (
    batch_id INTEGER, phase VARCHAR, seconds DOUBLE, finished_at TIMESTAMP)""")
n = con.execute("""SELECT count(*) FROM information_schema.tables
                   WHERE table_schema='dw'""").fetchone()[0]
print(f"Warehouse created: {a.db}  ({n} tables in schema dw)")