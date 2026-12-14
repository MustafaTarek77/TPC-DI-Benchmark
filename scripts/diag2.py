"""Diagnostics for the audit checks that fail at the larger scale factors:
   DOB alerts (batches 2,3), DimCustomer row count (batch 1) and FactWatches (all batches)."""
import argparse
from collections import Counter, defaultdict
import xml.etree.ElementTree as ET
from pathlib import Path
from di_common import connect

p = argparse.ArgumentParser()
p.add_argument("--source", required=True)
p.add_argument("--db", required=True)
a = p.parse_args()
con = connect(a.db)
src = Path(a.source)
def audit(ds, attr, b):
    return con.execute("SELECT sum(Value) FROM Audit WHERE DataSet=? AND Attribute=? AND BatchID=?", [ds, attr, b]).fetchone()[0]

# ------------------------------------------------------------------ 1. DOB alerts in the incremental batches
print("=== 1. DOB alerts ===")
for b in (2, 3):
    bd = (src / f"Batch{b}" / "BatchDate.txt").read_text().strip()[:10]
    f = src / f"Batch{b}" / "Customer.txt"
    print(f"Batch {b}: audit C_DOB_TO + C_DOB_TY = {(audit('DimCustomer','C_DOB_TO',b) or 0) + (audit('DimCustomer','C_DOB_TY',b) or 0)}"
          f"   my alerts = {con.execute('SELECT count(*) FROM DImessages WHERE MessageText=? AND BatchID=?', ['DOB out of range', b]).fetchone()[0]}")
    print(con.execute(f"""
        WITH c AS (SELECT column00 AS flag, TRY_CAST(column02 AS BIGINT) AS cid, TRY_CAST(column10 AS DATE) AS dob
                   FROM read_csv('{f}', delim='|', header=false, all_varchar=true)),
             bad AS (SELECT * FROM c WHERE dob < DATE '{bd}' - INTERVAL 100 YEAR OR dob > DATE '{bd}'),
             prev AS (SELECT CustomerID, DOB FROM DimCustomer WHERE BatchID < {b}
                      QUALIFY row_number() OVER (PARTITION BY CustomerID ORDER BY EffectiveDate DESC) = 1)
        SELECT bad.flag, count(*) AS out_of_range_records,
               count(*) FILTER (WHERE prev.DOB = bad.dob) AS same_dob_as_previous_version,
               count(*) FILTER (WHERE prev.CustomerID IS NULL) AS customer_is_new
        FROM bad LEFT JOIN prev ON prev.CustomerID = bad.cid GROUP BY 1 ORDER BY 1""").df().to_string(index=False))

# ------------------------------------------------------------------ 2. DimCustomer row count, batch 1
print("\n=== 2. DimCustomer, batch 1 ===")
types, per_day = Counter(), defaultdict(list)
for _, act in ET.iterparse(src / "Batch1" / "CustomerMgmt.xml", events=("end",)):
    if act.tag.split("}")[-1] != "Action": continue
    cust = act.find("Customer")
    typ = act.get("ActionType"); types[typ] += 1
    if typ in ("NEW", "UPDCUST", "INACT"):
        per_day[(cust.get("C_ID"), act.get("ActionTS")[:10])].append(typ)
    act.clear()
actions = sum(types[t] for t in ("NEW", "UPDCUST", "INACT"))
same_day = sum(len(v) - 1 for v in per_day.values() if len(v) > 1)
mine = con.execute("SELECT count(*) FROM DimCustomer WHERE BatchID = 1").fetchone()[0]
print("XML actions:", dict(types))
print(f"audit: C_NEW={audit('DimCustomer','C_NEW',1)} C_INACT={audit('DimCustomer','C_INACT',1)} "
      f"C_UPDCUST={audit('DimCustomer','C_UPDCUST',1)} C_ID_HIST={audit('DimCustomer','C_ID_HIST',1)}")
print(f"NEW+UPDCUST+INACT actions = {actions:,};  rows I created = {mine:,};  collapsed by the one-row-per-day rule = {actions - mine:,}")
print(f"(customer, day) groups with more than one action: {sum(1 for v in per_day.values() if len(v) > 1):,} "
      f"-> {same_day:,} extra actions;  patterns: {Counter(tuple(v) for v in per_day.values() if len(v) > 1).most_common(6)}")

# ------------------------------------------------------------------ 3. FactWatches, batch 1
print("\n=== 3. FactWatches, batch 1 ===")
f = src / "Batch1" / "WatchHistory.txt"
con.execute(f"""CREATE OR REPLACE TEMP TABLE w AS
    SELECT row_number() OVER () AS pos, * FROM read_csv('{f}', delim='|', header=false,
        columns={{'c':'BIGINT','sym':'VARCHAR','ts':'TIMESTAMP','act':'VARCHAR'}})""")
def one(q): return con.execute(q).fetchone()[0]
print(f"file: ACTV={one(chr(83)+'ELECT count(*) FROM w WHERE act=' + chr(39) + 'ACTV' + chr(39)):,}  "
      f"CNCL={one(chr(83)+'ELECT count(*) FROM w WHERE act=' + chr(39) + 'CNCL' + chr(39)):,}")
print(f"audit batch 1: WH_ACTIVE={audit('FactWatches','WH_ACTIVE',1)}  WH_RECORDS={audit('FactWatches','WH_RECORDS',1)}")
print(f"FactWatches now: rows={one('SELECT count(*) FROM FactWatches'):,}  by BatchID: "
      f"{con.execute('SELECT BatchID, count(*) FROM FactWatches GROUP BY 1 ORDER BY 1').fetchall()}")
print("ACTV rows with no customer version valid on that day:", one("""
    SELECT count(*) FROM w WHERE act='ACTV' AND NOT EXISTS (SELECT 1 FROM DimCustomer c WHERE c.CustomerID = w.c
      AND c.EffectiveDate <= CAST(w.ts AS DATE) AND CAST(w.ts AS DATE) < c.EndDate)"""))
print("ACTV rows with no security version valid on that day:", one("""
    SELECT count(*) FROM w WHERE act='ACTV' AND NOT EXISTS (SELECT 1 FROM DimSecurity s WHERE s.Symbol = w.sym
      AND s.EffectiveDate <= CAST(w.ts AS DATE) AND CAST(w.ts AS DATE) < s.EndDate)"""))
print("ACTV rows with more than one matching customer/security version:", one("""
    SELECT count(*) FROM (SELECT w.pos FROM w JOIN DimCustomer c ON c.CustomerID = w.c
         AND c.EffectiveDate <= CAST(w.ts AS DATE) AND CAST(w.ts AS DATE) < c.EndDate
         JOIN DimSecurity s ON s.Symbol = w.sym AND s.EffectiveDate <= CAST(w.ts AS DATE) AND CAST(w.ts AS DATE) < s.EndDate
         WHERE w.act='ACTV' GROUP BY w.pos HAVING count(*) > 1)"""))
print("events sharing the same (customer, symbol, timestamp):", one("""
    SELECT coalesce(sum(n), 0) FROM (SELECT count(*) AS n FROM w GROUP BY c, sym, ts HAVING count(*) > 1)"""))
print("ACTV directly after another ACTV (file order) for the same customer+symbol:", one("""
    SELECT count(*) FROM (SELECT act, lag(act) OVER (PARTITION BY c, sym ORDER BY pos) AS prev FROM w) WHERE act='ACTV' AND prev='ACTV'"""))
print("CNCL with no open watch before it (file order):", one("""
    SELECT count(*) FROM (SELECT act, lag(act) OVER (PARTITION BY c, sym ORDER BY pos) AS prev FROM w)
    WHERE act='CNCL' AND (prev IS NULL OR prev='CNCL')"""))
print("rows where the timestamp order differs from the file order:", one("""
    SELECT count(*) FROM (SELECT pos, lag(ts) OVER (PARTITION BY c, sym ORDER BY pos) AS prev_ts, ts FROM w) WHERE prev_ts > ts"""))