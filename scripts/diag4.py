"""Diagnostics 4: are securities lost between the FINWIRE SEC records and DimSecurity?"""
import argparse
from pathlib import Path
from di_common import connect

p = argparse.ArgumentParser()
p.add_argument("--source", required=True)
p.add_argument("--db", required=True)
a = p.parse_args()
con = connect(a.db)
files = sorted(str(f) for f in (Path(a.source) / "Batch1").glob("FINWIRE*") if not f.name.endswith("_audit.csv"))
con.execute("""CREATE OR REPLACE TEMP TABLE fw AS SELECT line FROM read_csv(?, header=false, columns={'line':'VARCHAR'},
               delim=chr(1), quote='', escape='') WHERE length(line) > 18""", [files])
con.execute("""CREATE OR REPLACE TEMP TABLE sec AS
    SELECT trim(substr(line,19,15)) AS sym, CAST(strptime(substr(line,1,8),'%Y%m%d') AS DATE) AS eff,
           trim(substr(line,161)) AS co_key FROM fw WHERE substr(line,16,3)='SEC'""")
one = lambda q: con.execute(q).fetchone()[0]
print(f"SEC records: {one('SELECT count(*) FROM sec'):,}   distinct symbols: {one('SELECT count(DISTINCT sym) FROM sec'):,}   "
      f"symbols in DimSecurity: {one('SELECT count(DISTINCT Symbol) FROM DimSecurity'):,}")
print("SEC symbols that are NOT in DimSecurity:", one("SELECT count(DISTINCT sym) FROM sec WHERE sym NOT IN (SELECT Symbol FROM DimSecurity)"))
print(con.execute("""
    SELECT s.sym, s.eff, s.co_key,
           regexp_matches(s.co_key, '^[0-9]+$') AS key_is_cik,
           (SELECT count(*) FROM DimCompany c WHERE (regexp_matches(s.co_key, '^[0-9]+$') AND c.CompanyID = TRY_CAST(s.co_key AS BIGINT))
                                                  OR c.Name = s.co_key) AS company_rows,
           (SELECT min(EffectiveDate) FROM DimCompany c WHERE (regexp_matches(s.co_key, '^[0-9]+$') AND c.CompanyID = TRY_CAST(s.co_key AS BIGINT))
                                                  OR c.Name = s.co_key) AS company_first_date
    FROM sec s WHERE s.sym NOT IN (SELECT Symbol FROM DimSecurity) ORDER BY s.eff LIMIT 10""").df().to_string(index=False))
print("\nwatch symbols missing from DimSecurity that DO appear in SEC records:", one(f"""
    SELECT count(DISTINCT w.sym) FROM (SELECT DISTINCT sym FROM read_csv('{a.source}/Batch1/WatchHistory.txt', delim='|', header=false, columns={{'c':'VARCHAR','sym':'VARCHAR','ts':'VARCHAR','act':'VARCHAR'}})) w
    WHERE w.sym NOT IN (SELECT Symbol FROM DimSecurity) AND w.sym IN (SELECT sym FROM sec)"""))
print("watch symbols missing from DimSecurity that are NOT in any SEC record:", one(f"""
    SELECT count(DISTINCT w.sym) FROM (SELECT DISTINCT sym FROM read_csv('{a.source}/Batch1/WatchHistory.txt', delim='|', header=false, columns={{'c':'VARCHAR','sym':'VARCHAR','ts':'VARCHAR','act':'VARCHAR'}})) w
    WHERE w.sym NOT IN (SELECT Symbol FROM DimSecurity) AND w.sym NOT IN (SELECT sym FROM sec)"""))