"""Step 9: the four fact tables (Batch1 = historical load). Spec: Clauses 4.5.9 - 4.5.12.
   FactCashBalances, FactHoldings, FactMarketHistory, FactWatches."""
from pathlib import Path
from di_common import base_args, connect, Phase

a = base_args("Load the four fact tables").parse_args()
con = connect(a.db, a.threads, a.memory)
b1 = Path(a.source) / "Batch1"

def src(name, ncols):
    """path of a Batch1 file, after checking it has the expected number of '|' separated fields"""
    p = b1 / name
    first = p.open().readline().rstrip("\r\n")
    if first.count("|") + 1 != ncols:
        raise SystemExit(f"{name}: expected {ncols} fields, found {first.count('|') + 1} in the first line")
    return p

for t in ("FactCashBalances", "FactHoldings", "FactMarketHistory", "FactWatches"):
    con.execute(f"DELETE FROM {t}")
con.execute("DELETE FROM DImessages WHERE MessageSource = 'FactMarketHistory' AND MessageType IN ('Alert', 'Status')")

# ------------------------------------------------------------------ FactCashBalances (4.5.9)
with Phase(con, 1, "FactCashBalances"):
    con.execute(f"""
        INSERT INTO FactCashBalances
        SELECT a.SK_CustomerID, a.SK_AccountID, dd.SK_DateID, c.cash, 1
        FROM (
          -- one row per account per day, with the running total of all cash movements so far
          SELECT acct, dt, sum(day_amt) OVER (PARTITION BY acct ORDER BY dt) AS cash
          FROM (SELECT CT_CA_ID AS acct, CAST(CT_DTS AS DATE) AS dt, sum(CT_AMT) AS day_amt
                FROM read_csv('{src("CashTransaction.txt", 4)}', delim='|', header=false, columns={{
                     'CT_CA_ID':'BIGINT','CT_DTS':'TIMESTAMP','CT_AMT':'DECIMAL(10,2)','CT_NAME':'VARCHAR'}})
                GROUP BY 1, 2)) c
        JOIN DimAccount a ON a.AccountID = c.acct AND a.EffectiveDate <= c.dt AND c.dt < a.EndDate
        JOIN DimDate dd ON dd.DateValue = c.dt""")

# ------------------------------------------------------------------ FactHoldings (4.5.10)
with Phase(con, 1, "FactHoldings"):
    con.execute(f"""
        INSERT INTO FactHoldings
        SELECT h.HH_H_T_ID, h.HH_T_ID, t.SK_CustomerID, t.SK_AccountID, t.SK_SecurityID, t.SK_CompanyID,
               t.SK_CloseDateID, t.SK_CloseTimeID, t.TradePrice, h.HH_AFTER_QTY, 1
        FROM read_csv('{src("HoldingHistory.txt", 4)}', delim='|', header=false, columns={{
             'HH_H_T_ID':'BIGINT','HH_T_ID':'BIGINT','HH_BEFORE_QTY':'INTEGER','HH_AFTER_QTY':'INTEGER'}}) h
        JOIN DimTrade t ON t.TradeID = h.HH_T_ID""")

# ------------------------------------------------------------------ FactMarketHistory (4.5.11)
with Phase(con, 1, "FactMarketHistory"):
    # trailing-4-quarter EPS per company, valid from the end of the newest of those quarters
    con.execute("""
        CREATE OR REPLACE TEMP TABLE eps_ttm AS
        SELECT CompanyID, valid_from, lead(valid_from) OVER (PARTITION BY CompanyID ORDER BY valid_from) AS valid_to, ttm_eps
        FROM (SELECT c.CompanyID, f.FI_QTR_START_DATE + INTERVAL 3 MONTH AS valid_from,
                     sum(f.FI_BASIC_EPS) OVER (PARTITION BY c.CompanyID ORDER BY f.FI_QTR_START_DATE
                                               ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS ttm_eps
              FROM Financial f JOIN DimCompany c ON c.SK_CompanyID = f.SK_CompanyID)""")
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE dm AS
        SELECT DM_DATE AS d, DM_S_SYMB AS sym, DM_CLOSE, DM_HIGH, DM_LOW, DM_VOL,
               -- highest high / lowest low over the last year (d-1y, d]; ties -> the earliest date
               max({{'h': DM_HIGH, 'nd': -datediff('day', DATE '1970-01-01', DM_DATE)}}) OVER w AS hi52,
               min({{'l': DM_LOW,  'd':   datediff('day', DATE '1970-01-01', DM_DATE)}}) OVER w AS lo52
        FROM read_csv('{src("DailyMarket.txt", 6)}', delim='|', header=false, columns={{
             'DM_DATE':'DATE','DM_S_SYMB':'VARCHAR','DM_CLOSE':'DECIMAL(8,2)','DM_HIGH':'DECIMAL(8,2)',
             'DM_LOW':'DECIMAL(8,2)','DM_VOL':'BIGINT'}})
        WINDOW w AS (PARTITION BY DM_S_SYMB ORDER BY DM_DATE
                     RANGE BETWEEN INTERVAL '1 year -1 day' PRECEDING AND CURRENT ROW)""")
    con.execute("""
        CREATE OR REPLACE TEMP TABLE fmh AS
        SELECT s.SK_SecurityID, s.SK_CompanyID, dd.SK_DateID, dm.sym,
               CAST(dm.DM_CLOSE / NULLIF(e.ttm_eps, 0) AS DECIMAL(10,2)) AS PERatio, e.ttm_eps,
               CAST(s.Dividend / dm.DM_CLOSE * 100 AS DECIMAL(5,2)) AS Yield,
               dm.hi52.h AS FiftyTwoWeekHigh, hd.SK_DateID AS SK_FiftyTwoWeekHighDate,
               dm.lo52.l AS FiftyTwoWeekLow,  ld.SK_DateID AS SK_FiftyTwoWeekLowDate,
               dm.DM_CLOSE, dm.DM_HIGH, dm.DM_LOW, dm.DM_VOL
        FROM dm
        JOIN DimSecurity s ON s.Symbol = dm.sym AND s.EffectiveDate <= dm.d AND dm.d < s.EndDate
        JOIN DimCompany  c ON c.SK_CompanyID = s.SK_CompanyID
        JOIN DimDate dd ON dd.DateValue = dm.d
        JOIN DimDate hd ON hd.DateValue = DATE '1970-01-01' - CAST(dm.hi52.nd AS INTEGER)
        JOIN DimDate ld ON ld.DateValue = DATE '1970-01-01' + CAST(dm.lo52.d AS INTEGER)
        LEFT JOIN eps_ttm e ON e.CompanyID = c.CompanyID AND e.valid_from <= dm.d
                            AND (e.valid_to IS NULL OR dm.d < e.valid_to)""")
    con.execute("""
        INSERT INTO DImessages
        SELECT now(), 1, 'FactMarketHistory', 'No earnings for company', 'Alert', 'DM_S_SYMB = ' || sym
        FROM fmh WHERE ttm_eps IS NULL""")
    con.execute("""
        INSERT INTO FactMarketHistory
        SELECT SK_SecurityID, SK_CompanyID, SK_DateID, PERatio, Yield, FiftyTwoWeekHigh, SK_FiftyTwoWeekHighDate,
               FiftyTwoWeekLow, SK_FiftyTwoWeekLowDate, DM_CLOSE, DM_HIGH, DM_LOW, DM_VOL, 1
        FROM fmh""")

# ------------------------------------------------------------------ FactWatches (4.5.12)
with Phase(con, 1, "FactWatches"):
    con.execute(f"""
        INSERT INTO FactWatches
        SELECT c.SK_CustomerID, s.SK_SecurityID, pd.SK_DateID, rd.SK_DateID, 1
        FROM (
          -- every ACTV row is a new watch; it ends at the next CNCL for the same customer + security
          SELECT W_C_ID, W_S_SYMB, W_DTS,
                 CASE WHEN lead(W_ACTION) OVER w = 'CNCL' THEN CAST(lead(W_DTS) OVER w AS DATE) END AS removed
          FROM read_csv('{src("WatchHistory.txt", 4)}', delim='|', header=false, columns={{
               'W_C_ID':'BIGINT','W_S_SYMB':'VARCHAR','W_DTS':'TIMESTAMP','W_ACTION':'VARCHAR'}})
          WINDOW w AS (PARTITION BY W_C_ID, W_S_SYMB ORDER BY W_DTS)
          QUALIFY W_ACTION = 'ACTV') w
        JOIN DimCustomer c ON c.CustomerID = w.W_C_ID
                          AND c.EffectiveDate <= CAST(w.W_DTS AS DATE) AND CAST(w.W_DTS AS DATE) < c.EndDate
        JOIN DimSecurity s ON s.Symbol = w.W_S_SYMB
                          AND s.EffectiveDate <= CAST(w.W_DTS AS DATE) AND CAST(w.W_DTS AS DATE) < s.EndDate
        JOIN DimDate pd ON pd.DateValue = CAST(w.W_DTS AS DATE)
        LEFT JOIN DimDate rd ON rd.DateValue = w.removed""")

# ------------------------------------------------------------------ compare with the source files / audit
def one(q, *p): return con.execute(q, list(p)).fetchone()[0]
def audit(ds, attr):
    r = con.execute("SELECT sum(Value) FROM Audit WHERE DataSet=? AND Attribute=? AND BatchID=1", [ds, attr]).fetchone()[0]
    return None if r is None else int(r)
def lines(name):
    with (b1 / name).open("rb") as f: return sum(1 for _ in f)
print(f"FactCashBalances  {one('SELECT count(*) FROM FactCashBalances'):>10,} rows")
print(f"FactHoldings      {one('SELECT count(*) FROM FactHoldings'):>10,} rows   (HoldingHistory.txt has {lines('HoldingHistory.txt'):,})")
print(f"FactMarketHistory {one('SELECT count(*) FROM FactMarketHistory'):>10,} rows   (DailyMarket.txt has {lines('DailyMarket.txt'):,})")
print(f"FactWatches       {one('SELECT count(*) FROM FactWatches'):>10,} rows   "
      f"(active watches: {one('SELECT count(*) FROM FactWatches WHERE SK_DateID_DateRemoved IS NULL'):,})")
print(f"'No earnings' alerts: {one('SELECT count(*) FROM DImessages WHERE MessageText = ?', 'No earnings for company'):,}")