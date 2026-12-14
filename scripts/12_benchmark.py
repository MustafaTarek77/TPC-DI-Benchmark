"""Step 12: TPC-DI benchmark.

Reads its default settings from config.ini.
Command-line arguments override config.ini settings.

For every scale factor:
1. Reuse existing DIGen data, or generate it if allowed.
2. Run the complete ETL.
3. Run the audit on every run.
4. Calculate TPC-DI metrics.
5. Record benchmark and phase results.

Example:
    python scripts/12_benchmark.py
"""

import argparse
import configparser
import csv
import json
import math
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import time

from pathlib import Path

import duckdb

from di_common import PROJECT


# ---------------------------------------------------------
# 1. Read config.ini
# ---------------------------------------------------------

config = configparser.ConfigParser()
config_path = PROJECT / "config.ini"

if not config.read(config_path):
    raise SystemExit(f"Could not read config file: {config_path}")


def cfg(section, key, fallback):
    return config.get(section, key, fallback=fallback)


def cfg_int(section, key, fallback):
    return config.getint(section, key, fallback=fallback)


def cfg_bool(section, key, fallback):
    return config.getboolean(section, key, fallback=fallback)


def project_path(value):
    """Resolve relative paths from the project root."""
    path = Path(value)
    if not path.is_absolute():
        path = PROJECT / path
    return path.resolve()


# ---------------------------------------------------------
# 2. Command-line arguments
# ---------------------------------------------------------

p = argparse.ArgumentParser(
    description="TPC-DI benchmark over several scale factors"
)

p.add_argument(
    "sfs",
    type=int,
    nargs="*",
    help="Scale factors. If omitted, config.ini is used."
)

p.add_argument("--config", default=str(config_path))

p.add_argument("--digen-dir", default=None)
p.add_argument("--java", default=None)
p.add_argument("--data-root", default=None)
p.add_argument("--db-root", default=None)
p.add_argument("--results", default=None)

p.add_argument("--runs", type=int, default=None)
p.add_argument("--threads", type=int, default=None)
p.add_argument("--memory", default=None)

generation = p.add_mutually_exclusive_group()
generation.add_argument(
    "--no-generate",
    dest="no_generate",
    action="store_true",
    default=None,
    help="Do not run DIGen. Existing data must be complete."
)
generation.add_argument(
    "--allow-generate",
    dest="no_generate",
    action="store_false",
    help="Allow DIGen to generate missing data."
)

p.add_argument(
    "--force-generate",
    action="store_true",
    help="Delete and regenerate the selected scale-factor data."
)

p.add_argument(
    "--drop-db",
    action="store_true",
    default=None,
    help="Delete each benchmark database after its last run."
)

a = p.parse_args()


# ---------------------------------------------------------
# 3. Combine config.ini defaults with CLI overrides
# ---------------------------------------------------------

configured_sfs = [
    int(x.strip())
    for x in cfg(
        "BENCHMARK",
        "scale_factors",
        "10, 20, 50, 100"
    ).split(",")
    if x.strip()
]

sfs = a.sfs if a.sfs else configured_sfs

runs = (
    a.runs
    if a.runs is not None
    else cfg_int("BENCHMARK", "runs", 3)
)

threads = (
    a.threads
    if a.threads is not None
    else cfg_int("DUCKDB", "threads", 4)
)

memory = (
    a.memory
    if a.memory is not None
    else cfg("DUCKDB", "memory", "8GB")
)

digen_dir = project_path(
    a.digen_dir
    if a.digen_dir is not None
    else cfg("BENCHMARK", "digen_dir", "tools/tpcdi-kit/Tools")
)

java = (
    a.java
    if a.java is not None
    else cfg(
        "BENCHMARK",
        "java",
        "/usr/lib/jvm/java-1.8.0-openjdk-amd64/bin/java"
    )
)

data_root = project_path(
    a.data_root
    if a.data_root is not None
    else cfg("BENCHMARK", "data_root", "data")
)

db_root = project_path(
    a.db_root
    if a.db_root is not None
    else cfg("BENCHMARK", "db_root", "warehouse/benchmark_runs")
)

results_root = project_path(
    a.results
    if a.results is not None
    else cfg("BENCHMARK", "results", "results")
)

no_generate = (
    a.no_generate
    if a.no_generate is not None
    else cfg_bool("BENCHMARK", "no_generate", True)
)

drop_db = (
    a.drop_db
    if a.drop_db is not None
    else cfg_bool("BENCHMARK", "drop_db", False)
)

if runs < 1:
    raise SystemExit("--runs must be at least 1")

if threads < 1:
    raise SystemExit("--threads must be at least 1")

if a.force_generate and no_generate:
    raise SystemExit(
        "You cannot use --force-generate together with --no-generate."
    )

if not sfs:
    raise SystemExit("No scale factors were specified.")

if any(sf <= 0 for sf in sfs):
    raise SystemExit("Scale factors must be positive integers.")


# ---------------------------------------------------------
# 4. Prepare output folders and files
# ---------------------------------------------------------

results_root.mkdir(parents=True, exist_ok=True)
db_root.mkdir(parents=True, exist_ok=True)

csv_path = results_root / "benchmark.csv"
phase_path = results_root / "phase_times.csv"
meta_path = results_root / "benchmark_meta.json"

# Start fresh every time.
# This prevents duplicate rows when the benchmark is rerun.
with csv_path.open("w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow([
        "sf", "run",
        "rows_b1", "rows_b2", "rows_b3",
        "source_gb", "gen_seconds", "db_gb",
        "etl_seconds",
        "b1_seconds", "b2_seconds", "b3_seconds",
        "EH", "EI1", "EI2",
        "TH", "TI1", "TI2",
        "TI1_official", "TI2_official",
        "RPS_actual", "RPS_official",
        "audit_ok", "audit_not_ok",
        "peak_rss_gb"
    ])

with phase_path.open("w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["sf", "run", "batch", "phase", "seconds"])


# ---------------------------------------------------------
# 5. Helper functions
# ---------------------------------------------------------

def gb(path):
    path = Path(path)

    if path.is_file():
        return path.stat().st_size / 1024**3

    return sum(
        f.stat().st_size
        for f in path.rglob("*")
        if f.is_file()
    ) / 1024**3


def digen_rows(report):
    """Read Batch1, Batch2 and Batch3 record counts."""

    report = Path(report)

    if not report.exists():
        raise SystemExit(f"Missing DIGen report: {report}")

    txt = report.read_text(errors="replace")

    rows = {
        int(batch): int(count)
        for batch, count in re.findall(
            r"TotalRecords for Batch(\d):\s*(\d+)",
            txt
        )
    }

    if set(rows) != {1, 2, 3}:
        raise SystemExit(
            f"{report}: could not read the row counts of all 3 batches."
        )

    return rows


def generate(sf, out):
    """Reuse existing data or generate it when allowed."""

    out = Path(out)

    ready = (
        (out / "digen_report.txt").is_file()
        and (out / "Batch1").is_dir()
        and (out / "Batch2").is_dir()
        and (out / "Batch3").is_dir()
    )

    if ready and not a.force_generate:
        return 0.0

    if no_generate:
        raise SystemExit(
            f"\nSF {sf}: data is missing or incomplete at {out}.\n"
            "Generation is disabled in config.ini.\n"
            "Check the data directory before continuing."
        )

    if not (digen_dir / "DIGen.jar").is_file():
        raise SystemExit(f"DIGen.jar not found in {digen_dir}")

    # Only delete the selected SF directory when generation is allowed.
    if out.exists():
        shutil.rmtree(out)

    start = time.perf_counter()

    with tempfile.TemporaryFile("w+") as log:
        proc = subprocess.Popen(
            [
                java,
                "-jar",
                "DIGen.jar",
                "-sf",
                str(sf),
                "-o",
                str(out)
            ],
            cwd=digen_dir,
            stdin=subprocess.PIPE,
            stdout=log,
            stderr=subprocess.STDOUT,
            text=True
        )

        rc = proc.wait()
        proc.stdin.close()

        log.seek(0)
        output = log.read()

    elapsed = time.perf_counter() - start

    if (
        rc != 0
        or not (out / "digen_report.txt").is_file()
        or not (out / "Batch3").is_dir()
    ):
        raise SystemExit(
            f"DIGen failed for SF {sf} (exit code {rc}):\n"
            f"{output[-2500:]}\n"
            "DIGen 1.1.0 requires Java 8. Check the Java path in config.ini."
        )

    return elapsed


def metrics(db, rows):
    """Calculate TPC-DI throughput and RPS metrics."""

    con = duckdb.connect(str(db), read_only=True)

    messages = con.execute("""
        SELECT BatchID, MessageDateAndTime
        FROM dw.DImessages
        WHERE MessageType = 'PCR'
        ORDER BY MessageDateAndTime
    """).fetchall()

    con.close()

    # Keep the latest PCR timestamp for each batch.
    timestamps = {
        batch_id: timestamp
        for batch_id, timestamp in messages
    }

    missing = {0, 1, 2, 3} - set(timestamps)

    if missing:
        raise SystemExit(
            f"{db}: missing PCR timestamps for batches {sorted(missing)}."
        )

    elapsed = {
        "EH": (timestamps[1] - timestamps[0]).total_seconds(),
        "EI1": (timestamps[2] - timestamps[1]).total_seconds(),
        "EI2": (timestamps[3] - timestamps[2]).total_seconds()
    }

    if any(value <= 0 for value in elapsed.values()):
        raise SystemExit(
            f"{db}: invalid PCR elapsed times: {elapsed}"
        )

    th = rows[1] / elapsed["EH"]
    ti1 = rows[2] / elapsed["EI1"]
    ti2 = rows[3] / elapsed["EI2"]

    # Official formula uses a minimum of 1800 seconds
    # for incremental batch elapsed time.
    ti1_official = rows[2] / max(elapsed["EI1"], 1800)
    ti2_official = rows[3] / max(elapsed["EI2"], 1800)

    return {
        **elapsed,
        "TH": th,
        "TI1": ti1,
        "TI2": ti2,
        "TI1_official": ti1_official,
        "TI2_official": ti2_official,
        "RPS_actual": math.floor(
            math.sqrt(th * min(ti1, ti2))
        ),
        "RPS_official": math.floor(
            math.sqrt(th * min(ti1_official, ti2_official))
        )
    }


def java_version():
    """Read Java version for metadata without blocking no-generation runs."""

    try:
        result = subprocess.run(
            [java, "-version"],
            capture_output=True,
            text=True,
            timeout=10
        )

        lines = (
            result.stderr or result.stdout
        ).splitlines()

        return lines[0] if lines else "Version unavailable"

    except Exception as exc:
        return f"Unavailable: {exc}"


def audit_counts(stdout):
    """Extract the audit result from the ETL output."""

    match = re.search(
        r"Audit:\s*(\d+)\s+checks?\s+OK,\s*(\d+)\s+not OK",
        stdout
    )

    if not match:
        raise SystemExit(
            "Could not find the audit summary in the ETL output. "
            "The benchmark will not record this run as successful."
        )

    return int(match.group(1)), int(match.group(2))


# ---------------------------------------------------------
# 6. Save benchmark metadata
# ---------------------------------------------------------

meta = {
    "duckdb": duckdb.__version__,
    "python": platform.python_version(),
    "platform": platform.platform(),
    "java": java_version(),
    "scale_factors": sfs,
    "runs": runs,
    "threads": threads,
    "memory_limit": memory,
    "data_root": str(data_root),
    "db_root": str(db_root),
    "results": str(results_root),
    "no_generate": no_generate,
    "drop_db": drop_db
}

meta_path.write_text(json.dumps(meta, indent=2))


# ---------------------------------------------------------
# 7. Run the benchmark
# ---------------------------------------------------------

print("TPC-DI benchmark configuration")
print("--------------------------------")
print(f"Scale factors : {sfs}")
print(f"Runs          : {runs}")
print(f"Threads       : {threads}")
print(f"Memory        : {memory}")
print(f"Data root     : {data_root}")
print(f"Database root : {db_root}")
print(f"Results       : {results_root}")
print(f"No generation : {no_generate}")
print("Audit         : enabled on every run")
print("CSV output    : replaced at benchmark start")
print("--------------------------------")


for sf in sfs:

    src = data_root / f"sf{sf}"
    db = db_root / f"tpcdi_sf{sf}.duckdb"

    print(f"\n##### SF {sf} #####", flush=True)

    # Prepare or reuse source data.
    gen_seconds = generate(sf, src)

    rows = digen_rows(src / "digen_report.txt")

    source_size = gb(src)

    print(
        f"data ready ({source_size:.2f} GB, "
        f"generation {gen_seconds:.0f}s); rows: {rows}",
        flush=True
    )

    for run in range(1, runs + 1):

        print(
            f"\nStarting SF {sf}, run {run}/{runs}",
            flush=True
        )

        js = results_root / f"etl_sf{sf}_run{run}.json"

        # Step 11 recreates the target database each time.
        # This is safe because db is inside benchmark_runs.
        # Audit is explicitly enabled on every run.
        cmd = [
            sys.executable,
            str(Path(__file__).resolve().parent / "11_run_etl.py"),
            "--source", str(src),
            "--db", str(db),
            "--threads", str(threads),
            "--memory", memory,
            "--json", str(js),
            "--no-skip-audit"
        ]

        with (
            tempfile.TemporaryFile("w+") as out,
            tempfile.TemporaryFile("w+") as err
        ):

            proc = subprocess.Popen(
                cmd,
                stdout=out,
                stderr=err,
                text=True
            )

            _, status, usage = os.wait4(proc.pid, 0)

            out.seek(0)
            err.seek(0)

            stdout = out.read()
            stderr = err.read()

        exit_code = os.waitstatus_to_exitcode(status)

        if exit_code != 0:
            print(stdout[-4000:])
            print(stderr[-4000:])

            raise SystemExit(
                f"ETL failed at SF {sf}, run {run} "
                f"(exit code {exit_code})."
            )

        # Every run must have a readable audit result.
        audit_output = stdout + "\n" + stderr
        audit_ok, audit_bad = audit_counts(audit_output)

        # Read ETL timing information.
        if not js.is_file():
            raise SystemExit(f"Missing ETL timing JSON: {js}")

        j = json.loads(js.read_text())

        required_keys = {"etl_seconds", "batch_totals", "phases"}

        if not required_keys.issubset(j):
            raise SystemExit(
                f"Unexpected ETL JSON format in {js}"
            )

        # Calculate benchmark metrics.
        mt = metrics(db, rows)

        peak_rss = usage.ru_maxrss / 1024**2

        db_size = gb(db)

        # Save benchmark row.
        with csv_path.open("a", newline="") as f:

            writer = csv.writer(f)

            writer.writerow([
                sf,
                run,
                rows[1],
                rows[2],
                rows[3],
                f"{source_size:.3f}",
                f"{gen_seconds:.1f}",
                f"{db_size:.3f}",
                f"{j['etl_seconds']:.2f}",

                *(
                    f"{j['batch_totals'][str(batch)]:.2f}"
                    for batch in (1, 2, 3)
                ),

                *(
                    f"{mt[key]:.2f}"
                    for key in ("EH", "EI1", "EI2")
                ),

                *(
                    f"{mt[key]:.1f}"
                    for key in ("TH", "TI1", "TI2")
                ),

                f"{mt['TI1_official']:.2f}",
                f"{mt['TI2_official']:.2f}",

                mt["RPS_actual"],
                mt["RPS_official"],

                audit_ok,
                audit_bad,
                f"{peak_rss:.2f}"
            ])

        # Save phase timing rows.
        with phase_path.open("a", newline="") as f:

            writer = csv.writer(f)

            for phase in j["phases"]:
                writer.writerow([
                    sf,
                    run,
                    phase["batch"],
                    phase["phase"],
                    f"{phase['seconds']:.3f}"
                ])

        # Print run summary.
        print(
            f"run {run}: "
            f"ETL {j['etl_seconds']:.1f}s "
            f"(elapsed "
            f"{mt['EH']:.1f}/"
            f"{mt['EI1']:.1f}/"
            f"{mt['EI2']:.1f}s)  "
            f"TH={mt['TH']:,.0f} rows/s  "
            f"RPS(actual)={mt['RPS_actual']:,}  "
            f"audit {audit_ok} OK / {audit_bad} not OK  "
            f"peak RSS {peak_rss:.1f} GB",
            flush=True
        )

        if audit_bad > 0:
            print(
                f"WARNING: SF {sf}, run {run} has "
                f"{audit_bad} failed audit checks.",
                flush=True
            )

    if drop_db:
        db.unlink(missing_ok=True)

        print(
            f"Removed benchmark database: {db}",
            flush=True
        )


print("\nBenchmark completed.", flush=True)
print(f"Benchmark results: {csv_path}", flush=True)
print(f"Phase timings:     {phase_path}", flush=True)
print(f"Metadata:          {meta_path}", flush=True)