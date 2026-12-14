"""Step 7: Prospect table from Prospect.csv (Batch1 = historical load). Spec: Clause 4.5.15."""
from pathlib import Path
from di_common import base_args, connect, Phase, NAMEPLATE_SQL, PROSPECT_COLUMNS

a = base_args("Load Prospect").parse_args()
con = connect(a.db, a.threads, a.memory)
b1 = Path(a.source) / "Batch1"
batch_date = (b1 / "BatchDate.txt").read_text().strip()[:10]

con.execute("DELETE FROM Prospect")
con.execute("DELETE FROM DImessages WHERE MessageSource = 'Prospect' AND MessageType IN ('Alert', 'Status')")
row = con.execute("SELECT SK_DateID FROM DimDate WHERE DateValue = ?", [batch_date]).fetchone()
if row is None:
    raise SystemExit(f"Batch date {batch_date} not found in DimDate - run 02_load_reference.py first")
sk_date = row[0]

cols = ", ".join(f"'{k}': '{v}'" for k, v in PROSPECT_COLUMNS.items())
with Phase(con, 1, "Prospect"):
    con.execute(f"""
        INSERT INTO Prospect
        SELECT p.AgencyID, {sk_date}, {sk_date}, 1,
               -- a prospect is a customer if an ACTIVE current customer has the same name/address (upper-cased)
               EXISTS (SELECT 1 FROM DimCustomer c
                       WHERE c.IsCurrent AND c.Status = 'Active'
                         AND upper(coalesce(c.LastName, ''))     = upper(coalesce(p.LastName, ''))
                         AND upper(coalesce(c.FirstName, ''))    = upper(coalesce(p.FirstName, ''))
                         AND upper(coalesce(c.AddressLine1, '')) = upper(coalesce(p.AddressLine1, ''))
                         AND upper(coalesce(c.AddressLine2, '')) = upper(coalesce(p.AddressLine2, ''))
                         AND upper(coalesce(c.PostalCode, ''))   = upper(coalesce(p.PostalCode, ''))) AS IsCustomer,
               p.LastName, p.FirstName, p.MiddleInitial, p.Gender, p.AddressLine1, p.AddressLine2, p.PostalCode,
               p.City, p.State, p.Country, p.Phone, p.Income, p.NumberCars, p.NumberChildren, p.MaritalStatus,
               p.Age, p.CreditRating, p.OwnOrRentFlag, p.Employer, p.NumberCreditCards, p.NetWorth,
               {NAMEPLATE_SQL} AS MarketingNameplate
        FROM read_csv('{b1 / "Prospect.csv"}', delim=',', header=false, columns={{{cols}}}) p""")
    n = con.execute("SELECT count(*) FROM Prospect").fetchone()[0]
    con.execute("INSERT INTO DImessages VALUES (now(), 1, 'Prospect', 'Inserted rows', 'Status', ?)", [str(n)])

cust = con.execute("SELECT count(*) FROM Prospect WHERE IsCustomer").fetchone()[0]
print(f"Prospect {n:,} rows, of which {cust:,} are customers")