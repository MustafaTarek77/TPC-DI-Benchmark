"""Diagnostics 3: missing DOB values in Customer.txt, and watches whose security is not found."""
import argparse
from di_common import connect

p = argparse.ArgumentParser()
p.add_argument("--source", required=True)
p.add_argument("--db", required=True)
a = p.parse_args()
con = connect(a.db)

print("=== DOB values in the incremental Customer.txt files ===")
for b in (2, 3):
    print(f"Batch {b}  (audit expects {int((con.execute('SELECT sum(Value) FROM Audit WHERE DataSet=? AND BatchID=? AND Attribute IN (?,?)', ['DimCustomer', b, 'C_DOB_TO', 'C_DOB_TY']).fetchone()[0]) or 0)} alerts)")
    print(con.execute(f"""
        SELECT column00 AS flag, count(*) AS records, count(*) FILTER (WHERE column10 IS NULL) AS dob_missing,
               count(*) FILTER (WHERE column10 IS NOT NULL AND TRY_CAST(column10 AS DATE) IS NULL) AS dob_unparsable,
               min(column10) AS min_dob, max(column10) AS max_dob
        FROM read_csv('{a.source}/Batch{b}/Customer.txt', delim='|', header=false, all_varchar=true) GROUP BY 1 ORDER BY 1""").df().to_string(index=False))

print("\n=== watches (ACTV) whose security is not found on the watch date ===")
base = f"""
 WITH w AS (SELECT * FROM read_csv('{a.source}/Batch1/WatchHistory.txt', delim='|', header=false,
                columns={{'c':'BIGINT','sym':'VARCHAR','ts':'TIMESTAMP','act':'VARCHAR'}}) WHERE act = 'ACTV'),
 miss AS (SELECT * FROM w WHERE NOT EXISTS (SELECT 1 FROM DimSecurity s WHERE s.Symbol = w.sym
              AND s.EffectiveDate <= CAST(w.ts AS DATE) AND CAST(w.ts AS DATE) < s.EndDate)),
 m2 AS (SELECT miss.*, (SELECT min(EffectiveDate) FROM DimSecurity s WHERE s.Symbol = miss.sym) AS first_version,
               (SELECT count(*) FROM DimSecurity s WHERE s.Symbol = miss.sym) AS versions FROM miss)"""
print(con.execute(base + """
   SELECT count(*) AS missing, count(*) FILTER (WHERE versions = 0) AS symbol_not_in_DimSecurity,
          count(*) FILTER (WHERE versions > 0 AND CAST(ts AS DATE) < first_version) AS watch_before_first_version,
          count(*) FILTER (WHERE versions > 0 AND CAST(ts AS DATE) >= first_version) AS other_gap FROM m2""").df().to_string(index=False))
print("\nexamples:")
print(con.execute(base + """
   SELECT sym, CAST(ts AS DATE) AS watch_date, first_version, versions FROM m2 ORDER BY ts LIMIT 10""").df().to_string(index=False))
print("\nDimSecurity: earliest EffectiveDate overall:", con.execute("SELECT min(EffectiveDate) FROM DimSecurity").fetchone()[0],
      "  earliest watch:", con.execute(f"SELECT min(CAST(column2 AS DATE)) FROM read_csv('{a.source}/Batch1/WatchHistory.txt', delim='|', header=false, all_varchar=true)").fetchone()[0])