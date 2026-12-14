"""Diagnostics for the last open audit checks: customer tier alerts and customer demographics."""
import argparse
from di_common import connect

p = argparse.ArgumentParser()
p.add_argument("--source", required=True)
p.add_argument("--db", required=True)
a = p.parse_args()
con = connect(a.db)

print("=== tier alerts per batch ===")
for b in (2, 3):
    f = f"{a.source}/Batch{b}/Customer.txt"
    t = con.execute(f"""
        SELECT column00 AS flag,
               CASE WHEN column09 IS NULL THEN 'missing' WHEN TRY_CAST(column09 AS INTEGER) IN (1,2,3) THEN 'valid' ELSE 'invalid' END AS tier,
               count(*) AS n
        FROM read_csv('{f}', delim='|', header=false, all_varchar=true) GROUP BY 1, 2 ORDER BY 1, 2""").df()
    audit = con.execute("SELECT sum(Value) FROM Audit WHERE DataSet='DimCustomer' AND Attribute='C_TIER_INV' AND BatchID=?", [b]).fetchone()[0]
    mine = con.execute("SELECT count(*) FROM DImessages WHERE MessageText='Invalid customer tier' AND BatchID=?", [b]).fetchone()[0]
    print(f"Batch {b}: audit C_TIER_INV = {audit}   my alerts = {mine}")
    print(t.to_string(index=False))

print("\n=== demographic fields ===")
KEY = "upper(c.FirstName || c.LastName || c.AddressLine1 || COALESCE(c.AddressLine2,'') || c.PostalCode) = upper(p.FirstName || p.LastName || p.AddressLine1 || COALESCE(p.AddressLine2,'') || p.PostalCode)"
EQ = "COALESCE(c.CreditRating,0)=COALESCE(p.CreditRating,0) AND COALESCE(c.NetWorth,0)=COALESCE(p.NetWorth,0) AND COALESCE(c.MarketingNameplate,'')=COALESCE(p.MarketingNameplate,'')"
left = con.execute(f"SELECT count(*) FROM DimCustomer c JOIN Prospect p ON {KEY} AND {EQ} AND c.IsCurrent").fetchone()[0]
right = con.execute("SELECT count(*) FROM DimCustomer WHERE AgencyID IS NOT NULL AND IsCurrent").fetchone()[0]
print(f"customers matching a prospect with equal demographics: {left:,}   customers with an AgencyID: {right:,}")
no_match = con.execute(f"""SELECT count(*) FROM DimCustomer c WHERE c.IsCurrent AND c.AgencyID IS NOT NULL
                           AND NOT EXISTS (SELECT 1 FROM Prospect p WHERE {KEY} AND {EQ})""").fetchone()[0]
extra = con.execute(f"""SELECT count(*) FROM DimCustomer c WHERE c.IsCurrent AND c.AgencyID IS NULL
                        AND EXISTS (SELECT 1 FROM Prospect p WHERE {KEY} AND {EQ})""").fetchone()[0]
print(f"with an AgencyID but no equal match: {no_match:,}      without an AgencyID but an equal match: {extra:,}")
print("\nexamples (customer values | prospect values):")
print(con.execute(f"""
    SELECT c.CustomerID, c.AgencyID, c.CreditRating AS c_credit, p.CreditRating AS p_credit, c.NetWorth AS c_nw, p.NetWorth AS p_nw,
           c.MarketingNameplate AS c_plate, p.MarketingNameplate AS p_plate, c.BatchID AS c_batch, p.BatchID AS p_batch
    FROM DimCustomer c LEFT JOIN Prospect p ON {KEY}
    WHERE c.IsCurrent AND c.AgencyID IS NOT NULL AND NOT EXISTS (SELECT 1 FROM Prospect q WHERE
          upper(c.FirstName || c.LastName || c.AddressLine1 || COALESCE(c.AddressLine2,'') || c.PostalCode) =
          upper(q.FirstName || q.LastName || q.AddressLine1 || COALESCE(q.AddressLine2,'') || q.PostalCode)
          AND COALESCE(c.CreditRating,0)=COALESCE(q.CreditRating,0) AND COALESCE(c.NetWorth,0)=COALESCE(q.NetWorth,0)
          AND COALESCE(c.MarketingNameplate,'')=COALESCE(q.MarketingNameplate,''))
    LIMIT 8""").df().to_string(index=False))