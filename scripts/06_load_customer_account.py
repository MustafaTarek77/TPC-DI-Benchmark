"""Step 6: DimCustomer and DimAccount from CustomerMgmt.xml (Batch1 = historical load).
Spec: Clause 4.5.4 (DimCustomer), 4.5.1 (DimAccount), 4.4.1 (history tracking), 4.5.15 (nameplate)."""
from pathlib import Path
import xml.etree.ElementTree as ET
import pandas as pd
from di_common import base_args, connect, Phase, NAMEPLATE_SQL, PROSPECT_COLUMNS

a = base_args("Load DimCustomer and DimAccount").parse_args()
con = connect(a.db, a.threads, a.memory)
b1 = Path(a.source) / "Batch1"
batch_date = (b1 / "BatchDate.txt").read_text().strip()[:10]

for t in ("DimCustomer", "DimAccount"):
    con.execute(f"DELETE FROM {t}")
con.execute("DELETE FROM DImessages WHERE MessageSource = 'DimCustomer' AND MessageType IN ('Alert', 'Status')")

# ------------------------------------------------------------------ 1. read the XML into flat tables
# Convention used below:  None = the element/attribute is MISSING (keep the current value on updates)
#                         ''   = present but EMPTY (becomes NULL, even on updates)
def txt(parent, name):
    if parent is None: return None
    el = parent.find(name)
    return None if el is None else (el.text or "").strip()

def phone(contact, n):
    node = None if contact is None else contact.find(f"C_PHONE_{n}")
    if node is None: return None
    ctry, area, local, ext = (txt(node, k) or None for k in ("C_CTRY_CODE", "C_AREA_CODE", "C_LOCAL", "C_EXT"))
    if ctry and area and local:   p = f"+{ctry} ({area}) {local}"
    elif area and local:          p = f"({area}) {local}"
    elif local:                   p = local
    else:                         return ""
    return p + ext if ext else p

CUST_COLS = ["seq", "action_type", "action_ts", "c_id", "tax_id", "gndr", "tier", "dob", "l_name", "f_name", "m_name",
             "adl1", "adl2", "zip", "city", "state", "ctry", "email1", "email2", "phone1", "phone2", "phone3",
             "lcl_tx", "nat_tx"]
ACCT_COLS = ["seq", "action_type", "action_ts", "c_id", "ca_id", "ca_tax_st", "ca_b_id", "ca_name"]
cust_rows, acct_rows = [], []

with Phase(con, 1, "CustomerMgmt.xml parse"):
    for seq, (_, act) in enumerate(ET.iterparse(b1 / "CustomerMgmt.xml", events=("end",))):
        if act.tag.split("}")[-1] != "Action":
            continue
        cust = act.find("Customer")
        typ, ts = act.get("ActionType"), act.get("ActionTS")
        name, addr, contact, tax = (cust.find(k) for k in ("Name", "Address", "ContactInfo", "TaxInfo"))
        cust_rows.append((len(cust_rows), typ, ts, cust.get("C_ID"), cust.get("C_TAX_ID"), cust.get("C_GNDR"),
            cust.get("C_TIER"), cust.get("C_DOB"), txt(name, "C_L_NAME"), txt(name, "C_F_NAME"), txt(name, "C_M_NAME"),
            txt(addr, "C_ADLINE1"), txt(addr, "C_ADLINE2"), txt(addr, "C_ZIPCODE"), txt(addr, "C_CITY"),
            txt(addr, "C_STATE_PROV"), txt(addr, "C_CTRY"), txt(contact, "C_PRIM_EMAIL"), txt(contact, "C_ALT_EMAIL"),
            phone(contact, 1), phone(contact, 2), phone(contact, 3), txt(tax, "C_LCL_TX_ID"), txt(tax, "C_NAT_TX_ID")))
        seq_no = cust_rows[-1][0]
        for ac in cust.findall("Account"):
            acct_rows.append((seq_no, typ, ts, cust.get("C_ID"), ac.get("CA_ID"), ac.get("CA_TAX_ST"),
                              txt(ac, "CA_B_ID"), txt(ac, "CA_NAME")))
        act.clear()
    for name, rows, cols in (("xml_cust", cust_rows, CUST_COLS), ("xml_acct", acct_rows, ACCT_COLS)):
        df = pd.DataFrame(rows, columns=cols).astype(object).where(lambda d: d.notna(), None)
        con.register("df_tmp", df)
        con.execute(f"CREATE OR REPLACE TEMP TABLE {name} AS SELECT * FROM df_tmp")
        con.unregister("df_tmp")
    print(f"  actions: {len(cust_rows):,}   account rows: {len(acct_rows):,}")

# ------------------------------------------------------------------ 2. DimCustomer
FIELDS = ["tax_id", "gndr", "tier", "dob", "l_name", "f_name", "m_name", "adl1", "adl2", "zip", "city", "state",
          "ctry", "email1", "email2", "phone1", "phone2", "phone3", "lcl_tx", "nat_tx", "status"]
ffill = ",\n       ".join(f"last_value({f} IGNORE NULLS) OVER w AS {f}" for f in FIELDS)

with Phase(con, 1, "DimCustomer"):
    # alerts (4.5.4.4 / 4.5.4.5). Tier: the audit (C_TIER_INV) counts NEW records whose tier is missing, empty or
    # not 1/2/3; it does not count the tier values carried by UPDCUST records.
    con.execute("""
        INSERT INTO DImessages
        SELECT now(), 1, 'DimCustomer', 'Invalid customer tier', 'Alert', 'C_ID = ' || c_id || ', C_TIER = ' || coalesce(tier, '')
        FROM xml_cust WHERE action_type = 'NEW'
          AND (tier IS NULL OR tier = '' OR TRY_CAST(tier AS INTEGER) IS NULL OR TRY_CAST(tier AS INTEGER) NOT IN (1,2,3))""")
    con.execute(f"""
        INSERT INTO DImessages
        SELECT now(), 1, 'DimCustomer', 'DOB out of range', 'Alert', 'C_ID = ' || c_id || ', C_DOB = ' || dob
        FROM xml_cust WHERE action_type IN ('NEW','UPDCUST') AND dob IS NOT NULL AND dob <> ''
          AND (TRY_CAST(dob AS DATE) < DATE '{batch_date}' - INTERVAL 100 YEAR OR TRY_CAST(dob AS DATE) > DATE '{batch_date}')""")

    # carry unchanged fields forward, keep one row per customer per day (4.4.1.5)
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE cust_days AS
        SELECT seq, c_id, CAST(substr(action_ts, 1, 10) AS DATE) AS eff, {ffill}
        FROM (SELECT *, CASE action_type WHEN 'NEW' THEN 'Active' WHEN 'INACT' THEN 'Inactive' END AS status
              FROM xml_cust WHERE action_type IN ('NEW', 'UPDCUST', 'INACT'))
        WINDOW w AS (PARTITION BY c_id ORDER BY seq ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
        QUALIFY row_number() OVER (PARTITION BY c_id, CAST(substr(action_ts, 1, 10) AS DATE) ORDER BY seq DESC) = 1""")
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE cust_ver AS
        SELECT *, coalesce(lead(eff) OVER (PARTITION BY c_id ORDER BY eff), DATE '9999-12-31') AS end_date
        FROM cust_days""")

    # Prospect.csv (current demographics) -> only applied to the LATEST version of a customer
    cols = ", ".join(f"'{k}': '{v}'" for k, v in PROSPECT_COLUMNS.items())
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE pros AS
        SELECT *, {NAMEPLATE_SQL} AS Nameplate
        FROM read_csv('{b1 / "Prospect.csv"}', delim=',', header=false, columns={{{cols}}})""")
    con.execute("""
        INSERT INTO DimCustomer
        SELECT row_number() OVER (ORDER BY v.c_id, v.eff), CAST(v.c_id AS BIGINT), v.tax_id, v.status,
               NULLIF(v.l_name, ''), NULLIF(v.f_name, ''), NULLIF(v.m_name, ''),
               CASE WHEN upper(v.gndr) IN ('M', 'F') THEN upper(v.gndr) ELSE 'U' END,
               TRY_CAST(NULLIF(v.tier, '') AS SMALLINT), TRY_CAST(NULLIF(v.dob, '') AS DATE),
               NULLIF(v.adl1, ''), NULLIF(v.adl2, ''), NULLIF(v.zip, ''), NULLIF(v.city, ''), NULLIF(v.state, ''),
               NULLIF(v.ctry, ''), NULLIF(v.phone1, ''), NULLIF(v.phone2, ''), NULLIF(v.phone3, ''),
               NULLIF(v.email1, ''), NULLIF(v.email2, ''),
               nt.TX_NAME, nt.TX_RATE, lt.TX_NAME, lt.TX_RATE,
               p.AgencyID, p.CreditRating, p.NetWorth, p.Nameplate,
               v.end_date = DATE '9999-12-31', 1, v.eff, v.end_date
        FROM cust_ver v
        LEFT JOIN TaxRate nt ON nt.TX_ID = v.nat_tx
        LEFT JOIN TaxRate lt ON lt.TX_ID = v.lcl_tx
        LEFT JOIN pros p ON v.end_date = DATE '9999-12-31'
             AND upper(coalesce(p.LastName, ''))     = upper(coalesce(v.l_name, ''))
             AND upper(coalesce(p.FirstName, ''))    = upper(coalesce(v.f_name, ''))
             AND upper(coalesce(p.AddressLine1, '')) = upper(coalesce(v.adl1, ''))
             AND upper(coalesce(p.AddressLine2, '')) = upper(coalesce(v.adl2, ''))
             AND upper(coalesce(p.PostalCode, ''))   = upper(coalesce(v.zip, ''))
        QUALIFY row_number() OVER (PARTITION BY v.c_id, v.eff ORDER BY p.AgencyID) = 1""")

# ------------------------------------------------------------------ 3. DimAccount
with Phase(con, 1, "DimAccount"):
    con.execute("""
        CREATE OR REPLACE TEMP TABLE acct_events AS
        -- events that name the account directly
        SELECT seq, action_ts, ca_id, c_id, ca_tax_st, ca_b_id, ca_name,
               CASE action_type WHEN 'NEW' THEN 'Active' WHEN 'ADDACCT' THEN 'Active'
                                WHEN 'CLOSEACCT' THEN 'Inactive' END AS status
        FROM xml_acct
        UNION ALL
        -- a customer update/inactivation creates a new version of every account the customer already has,
        -- because DimAccount stores SK_CustomerID (4.4.1.6.1)
        SELECT c.seq, c.action_ts, a.ca_id, c.c_id, NULL, NULL, NULL,
               CASE c.action_type WHEN 'INACT' THEN 'Inactive' END
        FROM xml_cust c
        JOIN (SELECT ca_id, c_id, min(seq) AS first_seq FROM xml_acct
              WHERE action_type IN ('NEW', 'ADDACCT') GROUP BY ca_id, c_id) a
          ON a.c_id = c.c_id AND a.first_seq < c.seq
        WHERE c.action_type IN ('UPDCUST', 'INACT')""")
    con.execute("""
        CREATE OR REPLACE TEMP TABLE acct_days AS
        SELECT ca_id, c_id, seq, CAST(substr(action_ts, 1, 10) AS DATE) AS eff,
               last_value(ca_tax_st IGNORE NULLS) OVER w AS ca_tax_st,
               last_value(ca_b_id   IGNORE NULLS) OVER w AS ca_b_id,
               last_value(ca_name   IGNORE NULLS) OVER w AS ca_name,
               last_value(status    IGNORE NULLS) OVER w AS status
        FROM acct_events
        WINDOW w AS (PARTITION BY ca_id ORDER BY seq ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
        QUALIFY row_number() OVER (PARTITION BY ca_id, CAST(substr(action_ts, 1, 10) AS DATE) ORDER BY seq DESC) = 1""")
    con.execute("""
        INSERT INTO DimAccount
        SELECT row_number() OVER (ORDER BY v.ca_id, v.eff), CAST(v.ca_id AS BIGINT), b.SK_BrokerID, c.SK_CustomerID,
               v.status, NULLIF(v.ca_name, ''), TRY_CAST(NULLIF(v.ca_tax_st, '') AS SMALLINT),
               v.end_date = DATE '9999-12-31', 1, v.eff, v.end_date
        FROM (SELECT *, coalesce(lead(eff) OVER (PARTITION BY ca_id ORDER BY eff), DATE '9999-12-31') AS end_date
              FROM acct_days) v
        JOIN DimCustomer c ON c.CustomerID = CAST(v.c_id AS BIGINT) AND c.EffectiveDate <= v.eff AND v.eff < c.EndDate
        JOIN DimBroker   b ON b.BrokerID = CAST(v.ca_b_id AS BIGINT)""")

# ------------------------------------------------------------------ 4. compare with the audit values
def audit(ds, attr, batch=1):
    r = con.execute("SELECT sum(Value) FROM Audit WHERE DataSet=? AND Attribute=? AND BatchID=?", [ds, attr, batch]).fetchone()[0]
    return 0 if r is None else int(r)
def one(q, *params): return con.execute(q, list(params)).fetchone()[0]
inactive = one("SELECT count(*) FROM DimCustomer WHERE IsCurrent AND Status = ?", "Inactive")
tier = one("SELECT count(*) FROM DImessages WHERE MessageText = ?", "Invalid customer tier")
dob = one("SELECT count(*) FROM DImessages WHERE MessageText = ?", "DOB out of range")
min_rows = (audit("DimCustomer", "C_NEW") + audit("DimCustomer", "C_INACT") + audit("DimCustomer", "C_UPDCUST")
            - audit("DimCustomer", "C_ID_HIST"))
print(f"DimCustomer {one('SELECT count(*) FROM DimCustomer'):>8,} rows   (audit minimum = {min_rows})")
print(f"DimAccount  {one('SELECT count(*) FROM DimAccount'):>8,} rows")
print(f"inactive customers : {inactive}   audit C_INACT = {audit('DimCustomer', 'C_INACT')}")
print(f"tier alerts        : {tier}   audit C_TIER_INV = {audit('DimCustomer', 'C_TIER_INV')}"
)
print(f"DOB alerts         : {dob}   audit C_DOB_TO + C_DOB_TY = {audit('DimCustomer', 'C_DOB_TO') + audit('DimCustomer', 'C_DOB_TY')}")