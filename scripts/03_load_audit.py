"""Step 3: load the DIGen *_audit.csv files (all batches) into the Audit table.
This is for checking our work later (it is not part of the timed ETL)."""
from pathlib import Path
from di_common import base_args, connect

a = base_args("Load audit files into the Audit table").parse_args()
con = connect(a.db, a.threads, a.memory)
src = Path(a.source)

con.execute("DELETE FROM Audit")              # safe to re-run
all_files = sorted(src.glob("*_audit.csv")) + sorted(src.glob("Batch*/*_audit.csv"))
if not all_files:
    raise SystemExit(f"No *_audit.csv files found under {src}")
# many audit files only contain the header line (no data); skip those
files = [str(p) for p in all_files
         if sum(1 for line in p.read_text(errors="replace").splitlines() if line.strip()) > 1]

# Every audit file has a header line. We read everything as text, then trim and convert,
# because the header names/values can contain stray spaces.
con.execute("""
    INSERT INTO Audit
    SELECT trim(c0), TRY_CAST(trim(c1) AS INTEGER),
           TRY_CAST(NULLIF(trim(c2), '') AS DATE), trim(c3),
           TRY_CAST(NULLIF(trim(c4), '') AS BIGINT),
           TRY_CAST(NULLIF(trim(c5), '') AS DECIMAL(15,5))
    FROM read_csv(?, header=false, skip=1, delim=',', all_varchar=true, null_padding=true,
                  columns={'c0':'VARCHAR','c1':'VARCHAR','c2':'VARCHAR',
                           'c3':'VARCHAR','c4':'VARCHAR','c5':'VARCHAR'})
    WHERE trim(c0) <> ''
""", [files])

print(f"{len(all_files)} audit files found, {len(files)} with data")
print(con.execute("""SELECT BatchID, count(*) AS rows, count(DISTINCT DataSet) AS datasets
                     FROM Audit GROUP BY 1 ORDER BY 1""").df().to_string(index=False))