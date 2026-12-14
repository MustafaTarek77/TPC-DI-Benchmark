"""Diagnostics 5: which customers could the audit's DOB alerts refer to?"""
import argparse
from di_common import connect

p = argparse.ArgumentParser()
p.add_argument("--source", required=True)
p.add_argument("--db", required=True)
a = p.parse_args()
con = connect(a.db)
for b in (1, 2, 3):
    to = con.execute("SELECT sum(Value) FROM Audit WHERE DataSet='DimCustomer' AND BatchID=? AND Attribute='C_DOB_TO'", [b]).fetchone()[0]
    ty = con.execute("SELECT sum(Value) FROM Audit WHERE DataSet='DimCustomer' AND BatchID=? AND Attribute='C_DOB_TY'", [b]).fetchone()[0]
    mine = con.execute("SELECT count(*) FROM DImessages WHERE MessageText='DOB out of range' AND BatchID=?", [b]).fetchone()[0]
    print(f"=== Batch {b}: audit too-old (C_DOB_TO) = {to}, too-young (C_DOB_TY) = {ty}; my alerts = {mine}")
    if b == 1:
        continue
    bd = (open(f"{a.source}/Batch{b}/BatchDate.txt").read().strip()[:10])
    q = f"""SELECT column00 AS flag, column02 AS customer, TRY_CAST(column10 AS DATE) AS dob,
                   round(datediff('day', TRY_CAST(column10 AS DATE), DATE '{bd}') / 365.25, 2) AS age_years
            FROM read_csv('{a.source}/Batch{b}/Customer.txt', delim='|', header=false, all_varchar=true)"""
    print("batch date:", bd)
    print("oldest 8:");   print(con.execute(q + " ORDER BY dob LIMIT 8").df().to_string(index=False))
    print("youngest 8:"); print(con.execute(q + " ORDER BY dob DESC LIMIT 8").df().to_string(index=False))