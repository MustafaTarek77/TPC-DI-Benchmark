"""Step 8: DimTrade from Trade.txt + TradeHistory.txt (Batch1 = historical load). Spec: Clause 4.5.8."""
from pathlib import Path
from di_common import base_args, connect, Phase

a = base_args("Load DimTrade").parse_args()
con = connect(a.db, a.threads, a.memory)
b1 = Path(a.source) / "Batch1"

con.execute("DELETE FROM DimTrade")
con.execute("DELETE FROM DImessages WHERE MessageSource = 'DimTrade' AND MessageType IN ('Alert', 'Status')")

with Phase(con, 1, "DimTrade"):
    # Trade.txt = the final state of each trade; TradeHistory.txt = every status change (with its time)
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE tr AS
        SELECT * FROM read_csv('{b1 / "Trade.txt"}', delim='|', header=false, columns={{
            'T_ID':'BIGINT','T_DTS':'TIMESTAMP','T_ST_ID':'VARCHAR','T_TT_ID':'VARCHAR','T_IS_CASH':'SMALLINT',
            'T_S_SYMB':'VARCHAR','T_QTY':'INTEGER','T_BID_PRICE':'DECIMAL(8,2)','T_CA_ID':'BIGINT',
            'T_EXEC_NAME':'VARCHAR','T_TRADE_PRICE':'DECIMAL(8,2)','T_CHRG':'DECIMAL(10,2)',
            'T_COMM':'DECIMAL(10,2)','T_TAX':'DECIMAL(10,2)'}})""")
    # when was each trade created / closed (4.5.8.2)
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE ev AS
        SELECT t.T_ID,
               min(h.TH_DTS) AS first_ts,
               min(h.TH_DTS) FILTER (WHERE (h.TH_ST_ID = 'SBMT' AND t.T_TT_ID IN ('TMB', 'TMS')) OR h.TH_ST_ID = 'PNDG') AS create_ts,
               max(h.TH_DTS) FILTER (WHERE h.TH_ST_ID IN ('CMPT', 'CNCL')) AS close_ts
        FROM tr t
        JOIN read_csv('{b1 / "TradeHistory.txt"}', delim='|', header=false,
                      columns={{'T_ID':'BIGINT','TH_DTS':'TIMESTAMP','TH_ST_ID':'VARCHAR'}}) h ON h.T_ID = t.T_ID
        GROUP BY t.T_ID""")
    con.execute("""
        INSERT INTO DimTrade
        SELECT t.T_ID, acc.SK_BrokerID,
               cd.SK_DateID, ct.SK_TimeID, xd.SK_DateID, xt.SK_TimeID,
               st.ST_NAME, tt.TT_NAME, t.T_IS_CASH = 1,
               sec.SK_SecurityID, sec.SK_CompanyID, t.T_QTY, t.T_BID_PRICE,
               acc.SK_CustomerID, acc.SK_AccountID, t.T_EXEC_NAME,
               t.T_TRADE_PRICE, t.T_CHRG, t.T_COMM, t.T_TAX, 1
        FROM tr t
        JOIN ev e ON e.T_ID = t.T_ID
        JOIN StatusType st ON st.ST_ID = t.T_ST_ID
        JOIN TradeType  tt ON tt.TT_ID = t.T_TT_ID
        -- the security/account version that was current when the trade was first seen (4.5.8.2)
        JOIN DimSecurity sec ON sec.Symbol = t.T_S_SYMB
                            AND sec.EffectiveDate <= CAST(e.first_ts AS DATE) AND CAST(e.first_ts AS DATE) < sec.EndDate
        JOIN DimAccount  acc ON acc.AccountID = t.T_CA_ID
                            AND acc.EffectiveDate <= CAST(e.first_ts AS DATE) AND CAST(e.first_ts AS DATE) < acc.EndDate
        JOIN DimDate cd ON cd.DateValue = CAST(e.create_ts AS DATE)
        JOIN DimTime ct ON ct.TimeValue = CAST(date_trunc('second', e.create_ts) AS TIME)
        LEFT JOIN DimDate xd ON xd.DateValue = CAST(e.close_ts AS DATE)
        LEFT JOIN DimTime xt ON xt.TimeValue = CAST(date_trunc('second', e.close_ts) AS TIME)""")
    # alerts (4.5.8.3 / 4.5.8.4)
    con.execute("""
        INSERT INTO DImessages
        SELECT now(), 1, 'DimTrade', 'Invalid trade commission', 'Alert', 'T_ID = ' || T_ID || ', T_COMM = ' || T_COMM
        FROM tr WHERE T_COMM IS NOT NULL AND T_COMM > T_TRADE_PRICE * T_QTY""")
    con.execute("""
        INSERT INTO DImessages
        SELECT now(), 1, 'DimTrade', 'Invalid trade fee', 'Alert', 'T_ID = ' || T_ID || ', T_CHRG = ' || T_CHRG
        FROM tr WHERE T_CHRG IS NOT NULL AND T_CHRG > T_TRADE_PRICE * T_QTY""")

def audit(attr, batch=1):
    r = con.execute("SELECT sum(Value) FROM Audit WHERE DataSet='DimTrade' AND Attribute=? AND BatchID=?", [attr, batch]).fetchone()[0]
    return None if r is None else int(r)
def one(q, *p): return con.execute(q, list(p)).fetchone()[0]
n, src = one("SELECT count(*) FROM DimTrade"), one("SELECT count(*) FROM tr")
print(f"DimTrade {n:,} rows   (Trade.txt has {src:,}; audit T_NEW = {audit('T_NEW')})"
      + ("" if n == src else f"   WARNING: {src - n:,} trades found no matching security/account/date"))
print(f"canceled trades   : {one('SELECT count(*) FROM DimTrade WHERE Status = ?', 'Canceled')}   audit T_CanceledTrades = {audit('T_CanceledTrades')}")
print(f"commission alerts : {one('SELECT count(*) FROM DImessages WHERE MessageText = ?', 'Invalid trade commission')}   audit T_InvalidCommision = {audit('T_InvalidCommision')}")
print(f"fee alerts        : {one('SELECT count(*) FROM DImessages WHERE MessageText = ?', 'Invalid trade fee')}   audit T_InvalidCharge = {audit('T_InvalidCharge')}")