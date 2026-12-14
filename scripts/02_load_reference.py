"""Step 2: load the static reference files (Batch1 only) into the warehouse."""
from pathlib import Path
from di_common import base_args, connect, Phase

a = base_args("Load reference tables").parse_args()
con = connect(a.db, a.threads, a.memory)
b1 = Path(a.source) / "Batch1"

# table -> (file, {column: type})
# Column order follows the order of fields in each source file (spec Clause 2.2.2).
REF = {
    "DimDate": ("Date.txt", {
        "SK_DateID": "BIGINT",
        "DateValue": "DATE",
        "DateDesc": "VARCHAR",
        "CalendarYearID": "INTEGER",
        "CalendarYearDesc": "VARCHAR",
        "CalendarQtrID": "INTEGER",
        "CalendarQtrDesc": "VARCHAR",
        "CalendarMonthID": "INTEGER",
        "CalendarMonthDesc": "VARCHAR",
        "CalendarWeekID": "INTEGER",
        "CalendarWeekDesc": "VARCHAR",
        "DayOfWeekNum": "SMALLINT",
        "DayOfWeekDesc": "VARCHAR",
        "FiscalYearID": "INTEGER",
        "FiscalYearDesc": "VARCHAR",
        "FiscalQtrID": "INTEGER",
        "FiscalQtrDesc": "VARCHAR",
        "HolidayFlag": "BOOLEAN"
    }),
    "DimTime": ("Time.txt", {
        "SK_TimeID": "BIGINT",
        "TimeValue": "TIME",
        "HourID": "SMALLINT",
        "HourDesc": "VARCHAR",
        "MinuteID": "SMALLINT",
        "MinuteDesc": "VARCHAR",
        "SecondID": "SMALLINT",
        "SecondDesc": "VARCHAR",
        "MarketHoursFlag": "BOOLEAN",
        "OfficeHoursFlag": "BOOLEAN"
    }),
    "Industry": ("Industry.txt", {
        "IN_ID": "VARCHAR",
        "IN_NAME": "VARCHAR",
        "IN_SC_ID": "VARCHAR"
    }),
    "StatusType": ("StatusType.txt", {
        "ST_ID": "VARCHAR",
        "ST_NAME": "VARCHAR"
    }),
    "TaxRate": ("TaxRate.txt", {
        "TX_ID": "VARCHAR",
        "TX_NAME": "VARCHAR",
        "TX_RATE": "DECIMAL(6,5)"
    }),
    "TradeType": ("TradeType.txt", {
        "TT_ID": "VARCHAR",
        "TT_NAME": "VARCHAR",
        "TT_IS_SELL": "SMALLINT",
        "TT_IS_MRKT": "SMALLINT"
    }),
}

with Phase(con, 1, "reference tables"):
    for table, (fname, cols) in REF.items():
        cols_sql = ", ".join(f"'{k}': '{v}'" for k, v in cols.items())

        con.execute(f"""
            INSERT INTO {table}
            SELECT *
            FROM read_csv(
                '{b1 / fname}',
                delim='|',
                header=false,
                columns={{{cols_sql}}}
            )
        """)

        n = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        print(f"{table:<11} {n:>8,} rows loaded")
