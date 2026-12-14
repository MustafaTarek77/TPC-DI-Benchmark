"""Step 5: DimCompany, DimSecurity and Financial from the FINWIRE files (Batch1).
Spec: Clause 4.5.3 (DimCompany), 4.5.6 (DimSecurity), 4.5.14 (Financial), 4.4.1 (history tracking)."""
from pathlib import Path
from di_common import base_args, connect, Phase

a = base_args("Load DimCompany, DimSecurity, Financial").parse_args()
con = connect(a.db, a.threads, a.memory)
b1 = Path(a.source) / "Batch1"

files = sorted(str(p) for p in b1.glob("FINWIRE*") if not p.name.endswith("_audit.csv"))
if not files:
    raise SystemExit(f"No FINWIRE files in {b1}")

# safe to re-run
for t in ("DimCompany", "DimSecurity", "Financial"):
    con.execute(f"DELETE FROM {t}")
con.execute("DELETE FROM DImessages WHERE MessageSource = 'DimCompany' AND MessageType IN ('Alert', 'Status')")

def col(start0, width):
    """text of a fixed-width field, trimmed; empty -> NULL (start0 = 0-based start, as in the spec tables)"""
    return f"NULLIF(trim(substr(line, {start0 + 1}, {width})), '')"

def d8(start0):
    """YYYYMMDD field -> DATE; a blank field (e.g. an unknown FoundingDate) becomes NULL"""
    return f"CAST(try_strptime(NULLIF(trim(substr(line, {start0 + 1}, 8)), ''), '%Y%m%d') AS DATE)"

VALID = ("'AAA','AA','A','BBB','BB','B','CCC','CC','C','D','AA+','A+','BBB+','BB+','B+',"
         "'CCC+','AA-','A-','BBB-','BB-','B-','CCC-'")

# ---------------------------------------------------------------- read FINWIRE (one text line per row)
with Phase(con, 1, "FINWIRE read"):
    con.execute("""
        CREATE OR REPLACE TEMP TABLE fw AS
        SELECT line, filename FROM read_csv(?, header=false, columns={'line':'VARCHAR'},
               delim=chr(1), quote='', escape='', filename=true)
        WHERE length(line) > 18""", [files])
    print("  FINWIRE records:", con.execute("SELECT rec, count(*) FROM (SELECT substr(line,16,3) rec FROM fw) GROUP BY 1 ORDER BY 1").fetchall())

# ---------------------------------------------------------------- DimCompany (CMP records)
with Phase(con, 1, "DimCompany"):
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE cmp0 AS
        SELECT strptime(substr(line,1,15), '%Y%m%d-%H%M%S') AS pts, {d8(0)} AS eff, filename,
               CAST({col(78,10)} AS BIGINT) AS CompanyID, {col(18,60)} AS Name,
               {col(88,4)} AS status_id, {col(92,2)} AS industry_id, {col(94,4)} AS rating_raw,
               {d8(98)} AS FoundingDate, {col(106,80)} AS AddressLine1, {col(186,80)} AS AddressLine2,
               {col(266,12)} AS PostalCode, {col(278,25)} AS City, {col(303,20)} AS StateProv,
               {col(323,24)} AS Country, {col(347,46)} AS CEO, {col(393,150)} AS Description
        FROM fw WHERE substr(line,16,3) = 'CMP'""")
    # alert for every CMP record whose rating is not a valid S&P long-term rating (4.5.3.3)
    con.execute(f"""
        INSERT INTO DImessages
        SELECT now(), 1, 'DimCompany', 'Invalid SPRating', 'Alert',
               'CO_ID = ' || CompanyID || ', CO_SP_RATE = ' || rating_raw
        FROM cmp0 WHERE rating_raw IS NOT NULL AND rating_raw NOT IN ({VALID})""")
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE cmp1 AS
        SELECT c.*, st.ST_NAME AS Status, ind.IN_NAME AS Industry,
               CASE WHEN rating_raw IN ({VALID}) THEN rating_raw END AS SPrating,
               CASE WHEN rating_raw IN ({VALID})
                    THEN NOT (rating_raw LIKE 'A%' OR rating_raw LIKE 'BBB%') END AS isLowGrade
        FROM cmp0 c
        LEFT JOIN StatusType st ON st.ST_ID = c.status_id
        LEFT JOIN Industry  ind ON ind.IN_ID = c.industry_id
        -- at most one change per company per day: keep the latest (4.4.1.5)
        QUALIFY row_number() OVER (PARTITION BY c.CompanyID, c.eff ORDER BY c.pts DESC, c.filename DESC) = 1""")
    con.execute("""
        INSERT INTO DimCompany
        SELECT row_number() OVER (ORDER BY CompanyID, eff), CompanyID, Status, Name, Industry, SPrating, isLowGrade,
               CEO, AddressLine1, AddressLine2, PostalCode, City, StateProv, Country, Description, FoundingDate,
               end_date = DATE '9999-12-31', 1, eff, end_date
        FROM (
          SELECT *, coalesce(lead(eff) OVER (PARTITION BY CompanyID ORDER BY eff), DATE '9999-12-31') AS end_date
          FROM (
            SELECT * FROM (
              SELECT *, struct_pack(s:=Status, n:=Name, i:=Industry, r:=SPrating, g:=isLowGrade, ceo:=CEO,
                                    a1:=AddressLine1, a2:=AddressLine2, p:=PostalCode, c:=City, sp:=StateProv,
                                    co:=Country, d:=Description, f:=FoundingDate) AS attrs
              FROM cmp1)
            -- unchanged records are not recorded (4.5.3.1)
            QUALIFY attrs IS DISTINCT FROM lag(attrs) OVER (PARTITION BY CompanyID ORDER BY eff)))""")

# ---------------------------------------------------------------- DimSecurity (SEC records)
with Phase(con, 1, "DimSecurity"):
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE sec0 AS
        SELECT {col(18,15)} AS Symbol, strptime(substr(line,1,15), '%Y%m%d-%H%M%S') AS pts, {d8(0)} AS eff, filename,
               {col(33,6)} AS Issue, {col(39,4)} AS status_id, {col(43,70)} AS Name, {col(113,6)} AS ExchangeID,
               CAST({col(119,13)} AS BIGINT) AS SharesOutstanding, {d8(132)} AS FirstTrade,
               {d8(140)} AS FirstTradeOnExchange, CAST({col(148,12)} AS DECIMAL(10,2)) AS Dividend,
               trim(substr(line, 161)) AS co_key
        FROM fw WHERE substr(line,16,3) = 'SEC'""")
    con.execute("""
        CREATE OR REPLACE TEMP TABLE cmap AS SELECT DISTINCT Name, CompanyID FROM DimCompany""")
    con.execute("""
        CREATE OR REPLACE TEMP TABLE sec1 AS
        SELECT *, lead(eff) OVER (PARTITION BY Symbol ORDER BY eff) AS next_eff
        FROM (
          SELECT s.*, st.ST_NAME AS Status,
                 CASE WHEN regexp_matches(s.co_key, '^[0-9]+$') THEN CAST(s.co_key AS BIGINT) ELSE m.CompanyID END AS CompanyID
          FROM sec0 s
          LEFT JOIN StatusType st ON st.ST_ID = s.status_id
          LEFT JOIN cmap m ON m.Name = s.co_key
          QUALIFY row_number() OVER (PARTITION BY s.Symbol, s.eff ORDER BY s.pts DESC, s.filename DESC) = 1)""")
    # one row per (security record x company version that overlaps it): a company change forces a new
    # security row because DimSecurity holds SK_CompanyID (4.4.1.6.1)
    con.execute("""
        INSERT INTO DimSecurity
        SELECT row_number() OVER (ORDER BY Symbol, start_date), Symbol, Issue, Status, Name, ExchangeID,
               SK_CompanyID, SharesOutstanding, FirstTrade, FirstTradeOnExchange, Dividend,
               end_date = DATE '9999-12-31', 1, start_date, end_date
        FROM (
          SELECT *, coalesce(lead(start_date) OVER (PARTITION BY Symbol ORDER BY start_date), DATE '9999-12-31') AS end_date
          FROM (
           SELECT * FROM (
            SELECT s.Symbol, s.Issue, s.Status, s.Name, s.ExchangeID, c.SK_CompanyID, s.SharesOutstanding,
                   s.FirstTrade, s.FirstTradeOnExchange, s.Dividend, greatest(s.eff, c.EffectiveDate) AS start_date,
                   struct_pack(i:=s.Issue, st:=s.Status, n:=s.Name, e:=s.ExchangeID, k:=c.SK_CompanyID,
                               so:=s.SharesOutstanding, ft:=s.FirstTrade, fe:=s.FirstTradeOnExchange, d:=s.Dividend) AS attrs
            FROM sec1 s
            JOIN DimCompany c ON c.CompanyID = s.CompanyID
                              AND c.EffectiveDate < coalesce(s.next_eff, DATE '9999-12-31')
                              AND c.EndDate > s.eff)
           QUALIFY attrs IS DISTINCT FROM lag(attrs) OVER (PARTITION BY Symbol ORDER BY start_date)))""")

# ---------------------------------------------------------------- Financial (FIN records)
with Phase(con, 1, "Financial"):
    con.execute(f"""
        INSERT INTO Financial
        SELECT c.SK_CompanyID, f.yr, f.qtr, f.qtr_start, f.rev, f.earn, f.eps, f.deps, f.margin, f.inv,
               f.assets, f.liab, f.shout, f.dshout
        FROM (
          SELECT {d8(0)} AS pts_date, CAST({col(18,4)} AS SMALLINT) AS yr, CAST({col(22,1)} AS SMALLINT) AS qtr,
                 {d8(23)} AS qtr_start, CAST({col(39,17)} AS DECIMAL(15,2)) AS rev,
                 CAST({col(56,17)} AS DECIMAL(15,2)) AS earn, CAST({col(73,12)} AS DECIMAL(10,2)) AS eps,
                 CAST({col(85,12)} AS DECIMAL(10,2)) AS deps, CAST({col(97,12)} AS DECIMAL(10,2)) AS margin,
                 CAST({col(109,17)} AS DECIMAL(15,2)) AS inv, CAST({col(126,17)} AS DECIMAL(15,2)) AS assets,
                 CAST({col(143,17)} AS DECIMAL(15,2)) AS liab, CAST({col(160,13)} AS BIGINT) AS shout,
                 CAST({col(173,13)} AS BIGINT) AS dshout, trim(substr(line, 187)) AS co_key
          FROM fw WHERE substr(line,16,3) = 'FIN') f
        LEFT JOIN cmap m ON m.Name = f.co_key
        JOIN DimCompany c
          ON c.CompanyID = CASE WHEN regexp_matches(f.co_key, '^[0-9]+$') THEN CAST(f.co_key AS BIGINT) ELSE m.CompanyID END
         AND c.EffectiveDate <= f.pts_date AND f.pts_date < c.EndDate""")

# ---------------------------------------------------------------- compare with the audit values
def audit(ds, attr):
    return con.execute("SELECT sum(Value) FROM Audit WHERE DataSet=? AND Attribute=?", [ds, attr]).fetchone()[0]
def count(t): return con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
print(f"DimCompany  {count('DimCompany'):>8,} rows (audit FW_CMP = {audit('DimCompany','FW_CMP')}; rows must be <= that)")
print(f"DimSecurity {count('DimSecurity'):>8,} rows (audit FW_SEC = {audit('DimSecurity','FW_SEC')}; rows must be >= that)")
print(f"Financial   {count('Financial'):>8,} rows (audit FW_FIN = {audit('Financial','FW_FIN')}; must be equal)")
print("Invalid SPRating alerts:", con.execute("SELECT count(*) FROM DImessages WHERE MessageText='Invalid SPRating'").fetchone()[0])