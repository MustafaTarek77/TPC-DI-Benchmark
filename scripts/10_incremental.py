"""Step 10: incremental updates (Batch2, Batch3). Spec: Clause 4.6 (and 4.4.1 history tracking).

For every batch the order is the one the spec requires:
  Prospect -> DimCustomer -> DimAccount -> DimTrade -> FactCashBalances -> FactHoldings -> FactMarketHistory
  -> FactWatches -> Prospect.IsCustomer.
Nothing changes in DimBroker, DimCompany, DimSecurity, Financial, DimDate, DimTime and the reference tables."""
import argparse
from pathlib import Path
from di_common import base_args, connect, Phase, NAMEPLATE_SQL, PROSPECT_COLUMNS

p = base_args("Incremental load of Batch2 and Batch3")
p.add_argument("--batches", type=int, nargs="+", default=[2, 3])
a = p.parse_args()
con = connect(a.db, a.threads, a.memory)

con.execute("""CREATE OR REPLACE TEMP MACRO fmt_phone(ctry, area, loc, ext) AS (
    CASE WHEN loc IS NULL THEN NULL
         ELSE (CASE WHEN ctry IS NOT NULL AND area IS NOT NULL THEN '+' || ctry || ' (' || area || ') ' || loc
                    WHEN area IS NOT NULL THEN '(' || area || ') ' || loc
                    ELSE loc END) || coalesce(ext, '') END)""")

def cols(d):
    return ", ".join(f"'{k}': '{v}'" for k, v in d.items())

def csv(path, names_types, delim="|"):
    return f"read_csv('{path}', delim='{delim}', header=false, columns={{{cols(names_types)}}})"

def one(q, *prm): return con.execute(q, list(prm)).fetchone()[0]

CUST = {"CDC_FLAG": "VARCHAR", "CDC_DSN": "BIGINT", "C_ID": "BIGINT", "C_TAX_ID": "VARCHAR", "C_ST_ID": "VARCHAR",
        "C_L_NAME": "VARCHAR", "C_F_NAME": "VARCHAR", "C_M_NAME": "VARCHAR", "C_GNDR": "VARCHAR", "C_TIER": "VARCHAR",
        "C_DOB": "VARCHAR", "C_ADLINE1": "VARCHAR", "C_ADLINE2": "VARCHAR", "C_ZIPCODE": "VARCHAR", "C_CITY": "VARCHAR",
        "C_STATE_PROV": "VARCHAR", "C_CTRY": "VARCHAR",
        **{f"C_{k}_{n}": "VARCHAR" for n in (1, 2, 3) for k in ("CTRY", "AREA", "LOCAL", "EXT")},
        "C_EMAIL_1": "VARCHAR", "C_EMAIL_2": "VARCHAR", "C_LCL_TX_ID": "VARCHAR", "C_NAT_TX_ID": "VARCHAR"}
# (the phone columns are listed in the file order: CTRY_1, AREA_1, LOCAL_1, EXT_1, CTRY_2, ...)
ACCT = {"CDC_FLAG": "VARCHAR", "CDC_DSN": "BIGINT", "CA_ID": "BIGINT", "CA_B_ID": "BIGINT", "CA_C_ID": "BIGINT",
        "CA_NAME": "VARCHAR", "CA_TAX_ST": "SMALLINT", "CA_ST_ID": "VARCHAR"}
TRADE = {"CDC_FLAG": "VARCHAR", "CDC_DSN": "BIGINT", "T_ID": "BIGINT", "T_DTS": "TIMESTAMP", "T_ST_ID": "VARCHAR",
         "T_TT_ID": "VARCHAR", "T_IS_CASH": "SMALLINT", "T_S_SYMB": "VARCHAR", "T_QTY": "INTEGER",
         "T_BID_PRICE": "DECIMAL(8,2)", "T_CA_ID": "BIGINT", "T_EXEC_NAME": "VARCHAR",
         "T_TRADE_PRICE": "DECIMAL(8,2)", "T_CHRG": "DECIMAL(10,2)", "T_COMM": "DECIMAL(10,2)", "T_TAX": "DECIMAL(10,2)"}
CASH = {"CDC_FLAG": "VARCHAR", "CDC_DSN": "BIGINT", "CT_CA_ID": "BIGINT", "CT_DTS": "TIMESTAMP",
        "CT_AMT": "DECIMAL(10,2)", "CT_NAME": "VARCHAR"}
HOLD = {"CDC_FLAG": "VARCHAR", "CDC_DSN": "BIGINT", "HH_H_T_ID": "BIGINT", "HH_T_ID": "BIGINT",
        "HH_BEFORE_QTY": "INTEGER", "HH_AFTER_QTY": "INTEGER"}
MARKET = {"CDC_FLAG": "VARCHAR", "CDC_DSN": "BIGINT", "DM_DATE": "DATE", "DM_S_SYMB": "VARCHAR",
          "DM_CLOSE": "DECIMAL(8,2)", "DM_HIGH": "DECIMAL(8,2)", "DM_LOW": "DECIMAL(8,2)", "DM_VOL": "BIGINT"}
WATCH = {"CDC_FLAG": "VARCHAR", "CDC_DSN": "BIGINT", "W_C_ID": "BIGINT", "W_S_SYMB": "VARCHAR",
         "W_DTS": "TIMESTAMP", "W_ACTION": "VARCHAR"}

MATCH = """upper(coalesce(p.LastName, ''))     = upper(coalesce({c}.{ln}, ''))
       AND upper(coalesce(p.FirstName, ''))    = upper(coalesce({c}.{fn}, ''))
       AND upper(coalesce(p.AddressLine1, '')) = upper(coalesce({c}.{a1}, ''))
       AND upper(coalesce(p.AddressLine2, '')) = upper(coalesce({c}.{a2}, ''))
       AND upper(coalesce(p.PostalCode, ''))   = upper(coalesce({c}.{pc}, ''))"""

def process_batch(b):
    d = Path(a.source) / f"Batch{b}"
    def f(name, ncols):
        path = d / name
        first = path.open().readline().rstrip("\r\n")
        sep = "," if name.endswith(".csv") else "|"
        if first.count(sep) + 1 != ncols:
            raise SystemExit(f"Batch{b}/{name}: expected {ncols} fields, found {first.count(sep) + 1}")
        return path
    bd = (d / "BatchDate.txt").read_text().strip()[:10]
    row = con.execute("SELECT SK_DateID FROM DimDate WHERE DateValue = ?", [bd]).fetchone()
    if row is None:
        raise SystemExit(f"Batch date {bd} is not in DimDate")
    sk_bd = row[0]
    if one("SELECT count(*) FROM control.phase_timing WHERE batch_id = ?", b):
        raise SystemExit(f"Batch {b} was already loaded. To start again, rebuild from step 1 (01_create_warehouse.py).")
    print(f"\n=== Batch {b}  (batch date {bd}) ===")

    # ---------------------------------------------------------------- Prospect (first: customers use it)
    with Phase(con, b, "Prospect"):
        con.execute(f"CREATE OR REPLACE TEMP TABLE pin AS SELECT * FROM {csv(f('Prospect.csv', 22), PROSPECT_COLUMNS, ',')}")
        same = ["LastName", "FirstName", "MiddleInitial", "Gender", "AddressLine1", "AddressLine2", "PostalCode", "City",
                "State", "Country", "Phone", "Income", "NumberCars", "NumberChildren", "MaritalStatus", "Age",
                "CreditRating", "OwnOrRentFlag", "Employer", "NumberCreditCards", "NetWorth"]
        con.execute(f"""
            CREATE OR REPLACE TEMP TABLE pmerge AS
            SELECT pin.*, e.AgencyID IS NOT NULL AS existed, e.SK_UpdateDateID AS old_upd,
                   (e.AgencyID IS NULL) OR (row({', '.join('pin.' + c for c in same)})
                        IS DISTINCT FROM row({', '.join('e.' + c for c in same)})) AS changed
            FROM pin LEFT JOIN Prospect e ON e.AgencyID = pin.AgencyID""")
        n_src = one("SELECT count(*) FROM pin")
        n_ins = one("SELECT count(*) FROM pmerge WHERE NOT existed")
        n_upd = one("SELECT count(*) FROM pmerge WHERE existed AND changed")
        con.execute("DELETE FROM Prospect WHERE AgencyID IN (SELECT AgencyID FROM pin)")
        con.execute(f"""
            INSERT INTO Prospect
            SELECT AgencyID, {sk_bd}, CASE WHEN changed THEN {sk_bd} ELSE old_upd END, {b}, FALSE,
                   LastName, FirstName, MiddleInitial, Gender, AddressLine1, AddressLine2, PostalCode, City, State,
                   Country, Phone, Income, NumberCars, NumberChildren, MaritalStatus, Age, CreditRating, OwnOrRentFlag,
                   Employer, NumberCreditCards, NetWorth, {NAMEPLATE_SQL}
            FROM pmerge""")
        for text, n in (("Source rows", n_src), ("Inserted rows", n_ins), ("Updated rows", n_upd)):
            con.execute("INSERT INTO DImessages VALUES (now(), ?, 'Prospect', ?, 'Status', ?)", [b, text, str(n)])

    # ---------------------------------------------------------------- DimCustomer
    with Phase(con, b, "DimCustomer"):
        con.execute(f"CREATE OR REPLACE TEMP TABLE cu AS SELECT * FROM {csv(f('Customer.txt', 33), CUST)}")
        # alerts: every record whose tier is missing or not 1/2/3 (Customer.txt rows are complete records, so a missing
        # tier is a real invalid value - the audit counts these), and every record whose DOB is out of range
        con.execute(f"""
            INSERT INTO DImessages
            SELECT now(), {b}, 'DimCustomer', 'Invalid customer tier', 'Alert',
                   'C_ID = ' || C_ID || ', C_TIER = ' || coalesce(C_TIER, '')
            FROM cu
            WHERE C_TIER IS NULL OR TRY_CAST(C_TIER AS INTEGER) IS NULL OR TRY_CAST(C_TIER AS INTEGER) NOT IN (1, 2, 3)""")
        con.execute(f"""
            INSERT INTO DImessages
            SELECT now(), {b}, 'DimCustomer', 'DOB out of range', 'Alert', 'C_ID = ' || C_ID || ', C_DOB = ' || C_DOB
            FROM cu WHERE C_DOB IS NOT NULL
              AND (TRY_CAST(C_DOB AS DATE) < DATE '{bd}' - INTERVAL 100 YEAR OR TRY_CAST(C_DOB AS DATE) > DATE '{bd}')""")
        con.execute("""CREATE OR REPLACE TEMP TABLE cu_last AS
                       SELECT * FROM cu QUALIFY row_number() OVER (PARTITION BY C_ID ORDER BY CDC_DSN DESC) = 1""")
        con.execute(f"""UPDATE DimCustomer SET EndDate = DATE '{bd}', IsCurrent = FALSE
                        WHERE IsCurrent AND CustomerID IN (SELECT C_ID FROM cu_last)""")
        con.execute(f"""
            INSERT INTO DimCustomer
            SELECT (SELECT coalesce(max(SK_CustomerID), 0) FROM DimCustomer) + row_number() OVER (ORDER BY u.C_ID),
                   u.C_ID, u.C_TAX_ID, st.ST_NAME, u.C_L_NAME, u.C_F_NAME, u.C_M_NAME,
                   CASE WHEN upper(u.C_GNDR) IN ('M', 'F') THEN upper(u.C_GNDR) ELSE 'U' END,
                   TRY_CAST(u.C_TIER AS SMALLINT), TRY_CAST(u.C_DOB AS DATE),
                   u.C_ADLINE1, u.C_ADLINE2, u.C_ZIPCODE, u.C_CITY, u.C_STATE_PROV, u.C_CTRY,
                   fmt_phone(u.C_CTRY_1, u.C_AREA_1, u.C_LOCAL_1, u.C_EXT_1),
                   fmt_phone(u.C_CTRY_2, u.C_AREA_2, u.C_LOCAL_2, u.C_EXT_2),
                   fmt_phone(u.C_CTRY_3, u.C_AREA_3, u.C_LOCAL_3, u.C_EXT_3),
                   u.C_EMAIL_1, u.C_EMAIL_2, nt.TX_NAME, nt.TX_RATE, lt.TX_NAME, lt.TX_RATE,
                   p.AgencyID, p.CreditRating, p.NetWorth, p.MarketingNameplate,
                   TRUE, {b}, DATE '{bd}', DATE '9999-12-31'
            FROM cu_last u
            LEFT JOIN StatusType st ON st.ST_ID = u.C_ST_ID
            LEFT JOIN TaxRate nt ON nt.TX_ID = u.C_NAT_TX_ID
            LEFT JOIN TaxRate lt ON lt.TX_ID = u.C_LCL_TX_ID
            LEFT JOIN Prospect p ON {MATCH.format(c='u', ln='C_L_NAME', fn='C_F_NAME', a1='C_ADLINE1', a2='C_ADLINE2', pc='C_ZIPCODE')}
            QUALIFY row_number() OVER (PARTITION BY u.C_ID ORDER BY p.AgencyID) = 1""")
        # A prospect can change in a batch without its customer appearing in Customer.txt. The audit expects every current
        # customer to carry the latest demographics of its matching prospect, so refresh them in place (no new version).
        con.execute(f"""
            UPDATE DimCustomer SET AgencyID = m.m_agency, CreditRating = m.m_credit, NetWorth = m.m_networth,
                                   MarketingNameplate = m.m_plate
            FROM (SELECT c.SK_CustomerID AS sk, p.AgencyID AS m_agency, p.CreditRating AS m_credit,
                         p.NetWorth AS m_networth, p.MarketingNameplate AS m_plate
                  FROM DimCustomer c JOIN Prospect p
                    ON {MATCH.format(c='c', ln='LastName', fn='FirstName', a1='AddressLine1', a2='AddressLine2', pc='PostalCode')}
                  WHERE c.IsCurrent
                  QUALIFY row_number() OVER (PARTITION BY c.SK_CustomerID ORDER BY p.AgencyID) = 1) m
            WHERE DimCustomer.SK_CustomerID = m.sk
              AND row(DimCustomer.AgencyID, DimCustomer.CreditRating, DimCustomer.NetWorth, DimCustomer.MarketingNameplate)
                  IS DISTINCT FROM row(m.m_agency, m.m_credit, m.m_networth, m.m_plate)""")

    # ---------------------------------------------------------------- DimAccount
    with Phase(con, b, "DimAccount"):
        con.execute(f"""CREATE OR REPLACE TEMP TABLE ac AS
                        SELECT * FROM {csv(f('Account.txt', 8), ACCT)}
                        QUALIFY row_number() OVER (PARTITION BY CA_ID ORDER BY CDC_DSN DESC) = 1""")
        con.execute("""
            CREATE OR REPLACE TEMP TABLE acc_new AS
            -- accounts named in Account.txt (new or changed)
            SELECT ac.CA_ID AS AccountID, br.SK_BrokerID, ac.CA_C_ID AS c_nat, ac.CA_NAME AS AccountDesc,
                   ac.CA_TAX_ST AS TaxStatus, st.ST_NAME AS Status
            FROM ac
            JOIN DimBroker br ON br.BrokerID = ac.CA_B_ID AND br.IsCurrent
            LEFT JOIN StatusType st ON st.ST_ID = ac.CA_ST_ID
            UNION ALL
            -- other current accounts of a customer that changed: new version pointing at the new customer row
            SELECT a.AccountID, a.SK_BrokerID, oc.CustomerID, a.AccountDesc, a.TaxStatus, a.Status
            FROM DimAccount a
            JOIN DimCustomer oc ON oc.SK_CustomerID = a.SK_CustomerID
            WHERE a.IsCurrent AND oc.CustomerID IN (SELECT C_ID FROM cu_last)
              AND a.AccountID NOT IN (SELECT CA_ID FROM ac)""")
        con.execute(f"""UPDATE DimAccount SET EndDate = DATE '{bd}', IsCurrent = FALSE
                        WHERE IsCurrent AND AccountID IN (SELECT AccountID FROM acc_new)""")
        con.execute(f"""
            INSERT INTO DimAccount
            SELECT (SELECT coalesce(max(SK_AccountID), 0) FROM DimAccount) + row_number() OVER (ORDER BY n.AccountID),
                   n.AccountID, n.SK_BrokerID, c.SK_CustomerID,
                   -- a customer who became inactive makes all their accounts inactive (4.6.1.3)
                   CASE WHEN c.Status = 'Inactive' AND n.c_nat IN (SELECT C_ID FROM cu_last) THEN 'Inactive' ELSE n.Status END,
                   n.AccountDesc, n.TaxStatus, TRUE, {b}, DATE '{bd}', DATE '9999-12-31'
            FROM acc_new n JOIN DimCustomer c ON c.CustomerID = n.c_nat AND c.IsCurrent""")

    # ---------------------------------------------------------------- DimTrade
    with Phase(con, b, "DimTrade"):
        con.execute(f"""CREATE OR REPLACE TEMP TABLE tn AS
                        SELECT row_number() OVER (ORDER BY CDC_DSN) AS rn, * FROM {csv(f('Trade.txt', 16), TRADE)}""")
        con.execute(f"""
            INSERT INTO DImessages
            SELECT now(), {b}, 'DimTrade', 'Invalid trade commission', 'Alert', 'T_ID = ' || T_ID || ', T_COMM = ' || T_COMM
            FROM tn WHERE T_COMM IS NOT NULL AND T_COMM > T_TRADE_PRICE * T_QTY""")
        con.execute(f"""
            INSERT INTO DImessages
            SELECT now(), {b}, 'DimTrade', 'Invalid trade fee', 'Alert', 'T_ID = ' || T_ID || ', T_CHRG = ' || T_CHRG
            FROM tn WHERE T_CHRG IS NOT NULL AND T_CHRG > T_TRADE_PRICE * T_QTY""")
        con.execute("""CREATE OR REPLACE TEMP TABLE t_last AS
                       SELECT * FROM tn QUALIFY row_number() OVER (PARTITION BY T_ID ORDER BY rn DESC) = 1""")
        con.execute("""CREATE OR REPLACE TEMP TABLE t_close AS
                       SELECT T_ID, T_DTS AS close_ts FROM tn WHERE T_ST_ID IN ('CMPT', 'CNCL')
                       QUALIFY row_number() OVER (PARTITION BY T_ID ORDER BY rn DESC) = 1""")
        con.execute("""CREATE OR REPLACE TEMP TABLE t_new AS
                       SELECT T_ID, T_DTS AS create_ts FROM tn WHERE CDC_FLAG = 'I'
                       QUALIFY row_number() OVER (PARTITION BY T_ID ORDER BY rn) = 1""")
        # trades that already exist: update everything except the keys and the create date/time (4.6.7.2)
        con.execute(f"""
            UPDATE DimTrade SET BatchID = {b}, Status = u.ST_NAME, Type = u.TT_NAME, CashFlag = (u.T_IS_CASH = 1), Quantity = u.T_QTY,
                   BidPrice = u.T_BID_PRICE, ExecutedBy = u.T_EXEC_NAME, TradePrice = u.T_TRADE_PRICE,
                   Fee = u.T_CHRG, Commission = u.T_COMM, Tax = u.T_TAX,
                   SK_CloseDateID = coalesce(u.cd, DimTrade.SK_CloseDateID), SK_CloseTimeID = coalesce(u.ct, DimTrade.SK_CloseTimeID)
            FROM (SELECT l.*, st.ST_NAME, tt.TT_NAME, dd.SK_DateID AS cd, dt.SK_TimeID AS ct
                  FROM t_last l
                  JOIN StatusType st ON st.ST_ID = l.T_ST_ID JOIN TradeType tt ON tt.TT_ID = l.T_TT_ID
                  LEFT JOIN t_close c ON c.T_ID = l.T_ID
                  LEFT JOIN DimDate dd ON dd.DateValue = CAST(c.close_ts AS DATE)
                  LEFT JOIN DimTime dt ON dt.TimeValue = CAST(date_trunc('second', c.close_ts) AS TIME)
                  WHERE l.T_ID NOT IN (SELECT T_ID FROM t_new)) u
            WHERE DimTrade.TradeID = u.T_ID""")
        con.execute(f"""
            INSERT INTO DimTrade
            SELECT l.T_ID, acc.SK_BrokerID, cd.SK_DateID, ct.SK_TimeID, xd.SK_DateID, xt.SK_TimeID,
                   st.ST_NAME, tt.TT_NAME, l.T_IS_CASH = 1, sec.SK_SecurityID, sec.SK_CompanyID, l.T_QTY, l.T_BID_PRICE,
                   acc.SK_CustomerID, acc.SK_AccountID, l.T_EXEC_NAME, l.T_TRADE_PRICE, l.T_CHRG, l.T_COMM, l.T_TAX, {b}
            FROM t_last l
            JOIN t_new n ON n.T_ID = l.T_ID
            JOIN StatusType st ON st.ST_ID = l.T_ST_ID JOIN TradeType tt ON tt.TT_ID = l.T_TT_ID
            JOIN DimSecurity sec ON sec.Symbol = l.T_S_SYMB AND sec.IsCurrent
            JOIN DimAccount  acc ON acc.AccountID = l.T_CA_ID AND acc.IsCurrent
            JOIN DimDate cd ON cd.DateValue = CAST(n.create_ts AS DATE)
            JOIN DimTime ct ON ct.TimeValue = CAST(date_trunc('second', n.create_ts) AS TIME)
            LEFT JOIN t_close c ON c.T_ID = l.T_ID
            LEFT JOIN DimDate xd ON xd.DateValue = CAST(c.close_ts AS DATE)
            LEFT JOIN DimTime xt ON xt.TimeValue = CAST(date_trunc('second', c.close_ts) AS TIME)""")

    # ---------------------------------------------------------------- FactCashBalances
    with Phase(con, b, "FactCashBalances"):
        con.execute(f"""
            INSERT INTO FactCashBalances
            SELECT a.SK_CustomerID, a.SK_AccountID, {sk_bd}, coalesce(prev.Cash, 0) + d.amt, {b}
            FROM (SELECT CT_CA_ID AS acct, sum(CT_AMT) AS amt FROM {csv(f('CashTransaction.txt', 6), CASH)} GROUP BY 1) d
            JOIN DimAccount a ON a.AccountID = d.acct AND a.IsCurrent
            LEFT JOIN (SELECT da.AccountID, fc.Cash
                       FROM FactCashBalances fc JOIN DimAccount da ON da.SK_AccountID = fc.SK_AccountID
                       QUALIFY row_number() OVER (PARTITION BY da.AccountID ORDER BY fc.SK_DateID DESC) = 1) prev
                   ON prev.AccountID = d.acct""")

    # ---------------------------------------------------------------- FactHoldings
    with Phase(con, b, "FactHoldings"):
        con.execute(f"""
            INSERT INTO FactHoldings
            SELECT h.HH_H_T_ID, h.HH_T_ID, t.SK_CustomerID, t.SK_AccountID, t.SK_SecurityID, t.SK_CompanyID,
                   t.SK_CloseDateID, t.SK_CloseTimeID, t.TradePrice, h.HH_AFTER_QTY, {b}
            FROM {csv(f('HoldingHistory.txt', 6), HOLD)} h JOIN DimTrade t ON t.TradeID = h.HH_T_ID""")

    # ---------------------------------------------------------------- FactMarketHistory
    with Phase(con, b, "FactMarketHistory"):
        con.execute(f"CREATE OR REPLACE TEMP TABLE dm_new AS SELECT * FROM {csv(f('DailyMarket.txt', 8), MARKET)}")
        con.execute("""
            CREATE OR REPLACE TEMP TABLE eps_ttm AS
            SELECT CompanyID, valid_from, lead(valid_from) OVER (PARTITION BY CompanyID ORDER BY valid_from) AS valid_to, ttm_eps
            FROM (SELECT c.CompanyID, f.FI_QTR_START_DATE + INTERVAL 3 MONTH AS valid_from,
                         sum(f.FI_BASIC_EPS) OVER (PARTITION BY c.CompanyID ORDER BY f.FI_QTR_START_DATE
                                                   ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS ttm_eps
                  FROM Financial f JOIN DimCompany c ON c.SK_CompanyID = f.SK_CompanyID)""")
        # the last year of earlier rows (found through the natural key, because SK_SecurityID can change) + the new rows
        con.execute("""
            CREATE OR REPLACE TEMP TABLE allm AS
            SELECT s.Symbol AS sym, dd.DateValue AS d, fm.DayHigh AS hi, fm.DayLow AS lo
            FROM FactMarketHistory fm
            JOIN DimSecurity s ON s.SK_SecurityID = fm.SK_SecurityID
            JOIN DimDate dd ON dd.SK_DateID = fm.SK_DateID
            WHERE dd.DateValue > (SELECT min(DM_DATE) FROM dm_new) - INTERVAL 1 YEAR
            UNION ALL SELECT DM_S_SYMB, DM_DATE, DM_HIGH, DM_LOW FROM dm_new""")
        con.execute("""
            CREATE OR REPLACE TEMP TABLE win AS
            SELECT sym, d,
                   max({'h': hi, 'nd': -datediff('day', DATE '1970-01-01', d)}) OVER w AS hi52,
                   min({'l': lo, 'd':   datediff('day', DATE '1970-01-01', d)}) OVER w AS lo52
            FROM allm
            WINDOW w AS (PARTITION BY sym ORDER BY d RANGE BETWEEN INTERVAL '1 year -1 day' PRECEDING AND CURRENT ROW)""")
        con.execute("""
            CREATE OR REPLACE TEMP TABLE fmh AS
            SELECT s.SK_SecurityID, s.SK_CompanyID, dd.SK_DateID, n.DM_S_SYMB AS sym,
                   CAST(n.DM_CLOSE / NULLIF(e.ttm_eps, 0) AS DECIMAL(10,2)) AS PERatio, e.ttm_eps,
                   CAST(s.Dividend / n.DM_CLOSE * 100 AS DECIMAL(5,2)) AS Yield,
                   w.hi52.h AS hi, hd.SK_DateID AS hi_d, w.lo52.l AS lo, ld.SK_DateID AS lo_d,
                   n.DM_CLOSE, n.DM_HIGH, n.DM_LOW, n.DM_VOL
            FROM dm_new n
            JOIN win w ON w.sym = n.DM_S_SYMB AND w.d = n.DM_DATE
            JOIN DimSecurity s ON s.Symbol = n.DM_S_SYMB AND s.IsCurrent
            JOIN DimCompany  c ON c.SK_CompanyID = s.SK_CompanyID
            JOIN DimDate dd ON dd.DateValue = n.DM_DATE
            JOIN DimDate hd ON hd.DateValue = DATE '1970-01-01' - CAST(w.hi52.nd AS INTEGER)
            JOIN DimDate ld ON ld.DateValue = DATE '1970-01-01' + CAST(w.lo52.d AS INTEGER)
            LEFT JOIN eps_ttm e ON e.CompanyID = c.CompanyID AND e.valid_from <= n.DM_DATE
                                AND (e.valid_to IS NULL OR n.DM_DATE < e.valid_to)""")
        con.execute(f"""
            INSERT INTO DImessages
            SELECT now(), {b}, 'FactMarketHistory', 'No earnings for company', 'Alert', 'DM_S_SYMB = ' || sym
            FROM fmh WHERE ttm_eps IS NULL""")
        con.execute(f"""
            INSERT INTO FactMarketHistory
            SELECT SK_SecurityID, SK_CompanyID, SK_DateID, PERatio, Yield, hi, hi_d, lo, lo_d,
                   DM_CLOSE, DM_HIGH, DM_LOW, DM_VOL, {b}
            FROM fmh""")

    # ---------------------------------------------------------------- FactWatches
    with Phase(con, b, "FactWatches"):
        con.execute(f"CREATE OR REPLACE TEMP TABLE wn AS SELECT * FROM {csv(f('WatchHistory.txt', 6), WATCH)}")
        # events per (customer, symbol): the still-open watches from earlier batches count as an 'ACTV' at the very start
        con.execute("""
            CREATE OR REPLACE TEMP TABLE wev AS
            SELECT cid, sym, ts, 0 AS seq, 'ACTV' AS act, rid FROM (
              SELECT f.rowid AS rid, c.CustomerID AS cid, s.Symbol AS sym, TIMESTAMP '1900-01-01' AS ts
              FROM FactWatches f
              JOIN DimCustomer c ON c.SK_CustomerID = f.SK_CustomerID
              JOIN DimSecurity s ON s.SK_SecurityID = f.SK_SecurityID
              WHERE f.SK_DateID_DateRemoved IS NULL)
            WHERE (cid, sym) IN (SELECT W_C_ID, W_S_SYMB FROM wn)
            UNION ALL
            SELECT W_C_ID, W_S_SYMB, W_DTS, CDC_DSN, W_ACTION, NULL FROM wn""")
        con.execute("""
            CREATE OR REPLACE TEMP TABLE wres AS
            SELECT cid, sym, ts, rid,
                   CASE WHEN lead(act) OVER w = 'CNCL' THEN CAST(lead(ts) OVER w AS DATE) END AS removed, act
            FROM wev WINDOW w AS (PARTITION BY cid, sym ORDER BY ts, seq)""")
        con.execute(f"""
            UPDATE FactWatches SET SK_DateID_DateRemoved = u.sk, BatchID = {b}
            FROM (SELECT r.rid, dd.SK_DateID AS sk FROM wres r JOIN DimDate dd ON dd.DateValue = r.removed
                  WHERE r.rid IS NOT NULL AND r.act = 'ACTV') u
            WHERE FactWatches.rowid = u.rid""")
        con.execute(f"""
            INSERT INTO FactWatches
            SELECT c.SK_CustomerID, s.SK_SecurityID, pd.SK_DateID, rd.SK_DateID, {b}
            FROM wres r
            JOIN DimCustomer c ON c.CustomerID = r.cid AND c.IsCurrent
            JOIN DimSecurity s ON s.Symbol = r.sym AND s.IsCurrent
            JOIN DimDate pd ON pd.DateValue = CAST(r.ts AS DATE)
            LEFT JOIN DimDate rd ON rd.DateValue = r.removed
            WHERE r.rid IS NULL AND r.act = 'ACTV'""")

    # ---------------------------------------------------------------- Prospect.IsCustomer (after all customers of the batch)
    with Phase(con, b, "Prospect IsCustomer"):
        con.execute(f"""
            CREATE OR REPLACE TEMP TABLE iscust AS
            SELECT p.AgencyID FROM Prospect p WHERE EXISTS (
                SELECT 1 FROM DimCustomer c WHERE c.IsCurrent AND c.Status = 'Active'
                  AND {MATCH.format(c='c', ln='LastName', fn='FirstName', a1='AddressLine1', a2='AddressLine2', pc='PostalCode')})""")
        con.execute("UPDATE Prospect SET IsCustomer = (AgencyID IN (SELECT AgencyID FROM iscust))")

    for t in ("DimCustomer", "DimAccount", "DimTrade", "FactCashBalances", "FactHoldings", "FactMarketHistory",
              "FactWatches", "Prospect"):
        print(f"  {t:<18} {one(f'SELECT count(*) FROM {t}'):>10,} rows")

for b in a.batches:
    process_batch(b)