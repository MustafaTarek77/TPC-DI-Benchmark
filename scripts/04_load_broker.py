"""Step 4: DimBroker from HR.csv (Batch1 only)."""
from pathlib import Path
from di_common import base_args, connect, Phase

a = base_args("Load DimBroker").parse_args()
con = connect(a.db, a.threads, a.memory)
hr = Path(a.source) / "Batch1" / "HR.csv"

con.execute("DELETE FROM DimBroker")          # safe to re-run
with Phase(con, 1, "DimBroker"):
    con.execute(f"""
        INSERT INTO DimBroker
        SELECT row_number() OVER (ORDER BY EmployeeID)  AS SK_BrokerID,
               EmployeeID                               AS BrokerID,
               ManagerID, FirstName, LastName, MiddleInitial,
               Branch, Office, Phone,
               TRUE                                     AS IsCurrent,
               1                                        AS BatchID,
               (SELECT min(DateValue) FROM DimDate)     AS EffectiveDate,
               DATE '9999-12-31'                        AS EndDate
        FROM read_csv('{hr}', delim=',', header=false, columns={{
             'EmployeeID':'BIGINT','ManagerID':'BIGINT','FirstName':'VARCHAR','LastName':'VARCHAR',
             'MiddleInitial':'VARCHAR','JobCode':'INTEGER','Branch':'VARCHAR','Office':'VARCHAR','Phone':'VARCHAR'}})
        WHERE JobCode = 314                     -- only brokers, not all employees
    """)

n = con.execute("SELECT count(*) FROM DimBroker").fetchone()[0]
exp = con.execute("""SELECT sum(Value) FROM Audit
                     WHERE DataSet='DimBroker' AND Attribute='HR_BROKERS'""").fetchone()[0]
print(f"DimBroker rows: {n:,}   audit says HR_BROKERS = {exp}   ->",
      "OK" if n == exp else "MISMATCH (or run 03_load_audit.py first)")