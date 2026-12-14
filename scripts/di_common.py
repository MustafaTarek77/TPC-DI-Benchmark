"""Shared helpers for the TPC-DI ETL scripts (DuckDB)."""

import argparse
import configparser
import time
from pathlib import Path

import duckdb

PROJECT = Path(__file__).resolve().parents[1]
SQL_DIR = PROJECT / "sql"
CONFIG_FILE = PROJECT / "config.ini"

# Read project settings from config.ini
config = configparser.ConfigParser()
if not config.read(CONFIG_FILE):
    raise FileNotFoundError(f"Configuration file not found: {CONFIG_FILE}")

def base_args(desc):
    p = argparse.ArgumentParser(description=desc)

    p.add_argument(
        "--source",
        default=str(PROJECT / config["PROJECT"]["source"]),
        help="Folder containing Batch1/Batch2/Batch3"
    )

    p.add_argument(
        "--db",
        default=str(PROJECT / config["PROJECT"]["db"]),
        help="DuckDB warehouse file"
    )

    p.add_argument(
        "--threads",
        type=int,
        default=config.getint("DUCKDB", "threads")
    )

    p.add_argument(
        "--memory",
        default=config["DUCKDB"]["memory"]
    )

    return p


def connect(db, threads=8, memory="11GB"):
    Path(db).parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db))
    con.execute(f"SET threads={threads}")
    con.execute(f"SET memory_limit='{memory}'")
    con.execute("SET temp_directory='./duck_tmp'")
    con.execute("CREATE SCHEMA IF NOT EXISTS dw")        # final TPC-DI tables
    con.execute("CREATE SCHEMA IF NOT EXISTS control")   # our own bookkeeping
    con.execute("USE dw")   # unqualified names in the TPC SQL scripts resolve to dw
    return con

class Phase:
    """Times a block of ETL work and records it in control.phase_timing."""
    def __init__(self, con, batch_id, name):
        self.con, self.batch_id, self.name = con, batch_id, name
    def __enter__(self):
        self.t0 = time.perf_counter(); return self
    def __exit__(self, *exc):
        dt = time.perf_counter() - self.t0
        if exc[0] is None:
            self.con.execute("INSERT INTO control.phase_timing VALUES (?,?,?,now())",
                             [self.batch_id, self.name, dt])
        print(f"  [{self.name}] {dt:.2f}s")


# Marketing nameplate (spec 4.5.15.1): tags in this fixed order joined with '+', NULL if none apply.
# Expects columns NetWorth, Income, NumberChildren, NumberCreditCards, Age, CreditRating, NumberCars.
NAMEPLATE_SQL = """NULLIF(concat_ws('+',
    CASE WHEN NetWorth > 1000000 OR Income > 200000 THEN 'HighValue' END,
    CASE WHEN NumberChildren > 3 OR NumberCreditCards > 5 THEN 'Expenses' END,
    CASE WHEN Age > 45 THEN 'Boomer' END,
    CASE WHEN Income < 50000 OR CreditRating < 600 OR NetWorth < 100000 THEN 'MoneyAlert' END,
    CASE WHEN NumberCars > 3 OR NumberCreditCards > 7 THEN 'Spender' END,
    CASE WHEN Age < 25 AND NetWorth > 1000000 THEN 'Inherited' END), '')"""

PROSPECT_COLUMNS = {
    "AgencyID": "VARCHAR", "LastName": "VARCHAR", "FirstName": "VARCHAR", "MiddleInitial": "VARCHAR",
    "Gender": "VARCHAR", "AddressLine1": "VARCHAR", "AddressLine2": "VARCHAR", "PostalCode": "VARCHAR",
    "City": "VARCHAR", "State": "VARCHAR", "Country": "VARCHAR", "Phone": "VARCHAR", "Income": "BIGINT",
    "NumberCars": "INTEGER", "NumberChildren": "INTEGER", "MaritalStatus": "VARCHAR", "Age": "INTEGER",
    "CreditRating": "INTEGER", "OwnOrRentFlag": "VARCHAR", "Employer": "VARCHAR",
    "NumberCreditCards": "INTEGER", "NetWorth": "BIGINT"}