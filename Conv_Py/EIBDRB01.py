#!/usr/bin/env python3
"""
Program : EIBDRB01.py
Purpose : Daily Total Outstanding Balance/Account on FCY FD & Foreign
          Companies. Accumulates a running monthly store (RB01DP<mon>)
          from the DEPO (FCY FD) and WALK (Walker detail) daily feeds,
          then re-emits the full month-to-date listing on every run.

Original JCL/DD mapping:
  PGM   : SAP.BNM.PROGRAM   - session-level DD, never referenced by a
          %INCLUDE/CALL in the visible SAS body, so no functional import
          is created for it here.
  DEPO  : SAP.PBB.MNITB.DAILY(0) -> DEPO.FD  -> fcyfd<yy><mm><dd>.sas7bdat
  WALK  : SAP.PBB.DAILY.WALKER(0)-> WALK.WKDTL&REPTYY&REPTMON&REPTDAY
                                 -> wkdtl<yy><mm><dd>.sas7bdat
  MISFD : SAP.PBB.FCYFD      - declared DD, never referenced in the SAS
          body (no SET/MERGE uses it), so it is not read here either.
  STORE : SAP.PBB.DP.SASDATA -> RB01DP<mm>.parquet (running monthly cache)
  SASLIST: DCB=(LRECL=300,RECFM=FB,...) - RECFM=FB (NOT FBA), so this
          report carries NO ASA carriage-control character. Output is a
          plain fixed-width (300-byte) sequential listing.
"""

import gc
import re
import tempfile
from datetime import date
from pathlib import Path
from typing import Optional

import duckdb
import pandas as pd
import paramiko
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

# ============================================================================
# PATH CONFIGURATION
# ============================================================================
# Production Path
BASE_DIR        = Path ("/dwh")
INPUT_DEPO_DIR  = BASE_DIR / "dp_fcy"
INPUT_WALK_DIR  = BASE_DIR / "dwh_m" / "tempsource" / "walker"
OUTPUT_PATH     = Path("/host_pq/mis")
STORE_DIR       = OUTPUT_PATH / "parquet" / "EIBDRBDP"
OUTPUT_DIR      = OUTPUT_PATH / "output" / "report" / "EIBDRBDP"

OUTPUT_PATH.mkdir(parents=True, exist_ok=True)
STORE_DIR.mkdir(parents=True, exist_ok=True)
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# # Testing Path
# BASE_DIR        = Path("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS")
# INPUT_DEPO_DIR  = BASE_DIR / "input" / "prod" / "deposit_fcy_d"
# INPUT_WALK_DIR  = BASE_DIR / "input" / "prod" / "walker"
# CACHE_DIR       = BASE_DIR / "cache" / "EIBDRB01"
# STORE_DIR       = BASE_DIR / "store" / "EIBDRB01"
# OUTPUT_DIR      = BASE_DIR / "output" / "EIBDRBDP"

# CACHE_DIR.mkdir(parents=True, exist_ok=True)
# STORE_DIR.mkdir(parents=True, exist_ok=True)
# OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Control files
CTL_BATCH_DTTM = Path("/sasdata/dwh/control/ctl_dwh_batch_dttm.sas7bdat")
CTL_SFTP_INFO  = Path("/sasdata/dwh/control/ctl_dwh_sftp_info.sas7bdat")
BATCH_SOURCE   = "DP"          # SOURCE_SYSTEM_CD used for the report date

# Temporary parquet conversion (deleted automatically after each read)
CHUNK_ROWS = 500_000
TEMP_DIR   = None              # None = system temp; set a path if the default is too small

# SFTP target: DRR (OPER.PBB.PARMLIB(DRR#SFTP))
SFTP_HOST_DESC      = "Data Report Repository (DRR)"
SFTP_PORT           = 22
SFTP_DIR_BANK_TOTAL = "WMTB-SA&S/DEP - SAS/BANK TOTAL"      # STEP01: cd "WMTB-SA&S/DEP - SAS/BANK TOTAL"

# //*----------------------------------------------
# //* FTP HOST DATASETS TO CRM DATAWAREHOUSE SERVER   (commented out in the original JCL)
# //*----------------------------------------------
# //*RUNSFTP  EXEC COZBATCH
# //*CMD.SYSUT1 DD DISP=SHR,DSN=OPER.PBB.PARMLIB(CSASSFTP)
# //*cd TEXTFILE
# //*cd RETAILBANK
# //*PUT //SAP.PBB.EIBDRB01   EIBDRB01@%OMM.%OYY..TXT
# //*PUT //SAP.PBB.EIBDRB2A   EIBDRB2A@%ODD.%OMM.%OYY..TXT
# //*PUT //SAP.PBB.EIBDRB2B   EIBDRB2B@%ODD.%OMM.%OYY..TXT
# //*EOB

# ============================================================================
# REPORT CONSTANTS
# ============================================================================
LRECL = 300

# Order matches the original PUT statement column sequence exactly.
CURRENCY_CODES = [
    "USD", "NZD", "AUD", "GBP", "HKD", "SGD",
    "EUR", "JPY", "CAD", "CNY", "CHF", "THB",
]
# @ column (1-based) for each currency in the detail/header lines.
CURRENCY_COLS = [15, 30, 45, 60, 75, 90, 105, 120, 135, 150, 165, 180]

# ============================================================================
# CONTROL-FILE HELPERS (batch date, SFTP credentials)
# ============================================================================
def get_batch_date(source_system_cd: str) -> date:
    """Read BATCH_DTTM for the given SOURCE_SYSTEM_CD from the control file."""
    ctl = pd.read_sas(str(CTL_BATCH_DTTM), encoding="latin1")
    ctl["SOURCE_SYSTEM_CD"] = ctl["SOURCE_SYSTEM_CD"].astype(str).str.strip()
    hit = ctl.loc[ctl["SOURCE_SYSTEM_CD"] == source_system_cd, "BATCH_DTTM"]
    if hit.empty:
        raise ValueError(f"SOURCE_SYSTEM_CD '{source_system_cd}' not found in {CTL_BATCH_DTTM}")
    return pd.Timestamp(hit.iloc[0]).date()


def get_sftp_info(host_desc: str) -> dict:
    """Read SFTP credentials for HOST_DESC from ctl_dwh_sftp_info."""
    ctl = pd.read_sas(str(CTL_SFTP_INFO), encoding="latin1")
    for col in ("SFTP_ID", "SFTP_PW", "HOST_IP", "HOST_DESC"):
        ctl[col] = ctl[col].fillna("").astype(str).str.strip()
    hit = ctl.loc[ctl["HOST_DESC"] == host_desc]
    if hit.empty:
        raise ValueError(f"HOST_DESC '{host_desc}' not found in {CTL_SFTP_INFO}")
    row = hit.iloc[0]
    return {"user": row["SFTP_ID"], "password": row["SFTP_PW"], "host": row["HOST_IP"]}


def sftp_put(local_path: Path, remote_dir: str) -> None:
    """cd <remote_dir> then PUT local_path under the same file name (DRR, text file as-is)."""
    info = get_sftp_info(SFTP_HOST_DESC)
    transport = paramiko.Transport((info["host"], SFTP_PORT))
    try:
        transport.connect(username=info["user"], password=info["password"])
        sftp = paramiko.SFTPClient.from_transport(transport)
        try:
            sftp.chdir(remote_dir)
            sftp.put(str(local_path), local_path.name)
        finally:
            sftp.close()
    finally:
        transport.close()
    print(f"  SFTP {local_path.name} -> {SFTP_HOST_DESC}:{remote_dir}/{local_path.name}")


# ============================================================================
# STEP 1: REPORT DATE  (SOURCE_SYSTEM_CD = DP from ctl_dwh_batch_dttm)
# ============================================================================
print("Step 1: Deriving report date...")

REPTDATE = get_batch_date(BATCH_SOURCE)        # date object
REPTYEAR = REPTDATE.strftime("%Y")             # 4-digit year, e.g. "2026"
REPTYY   = REPTDATE.strftime("%y")             # 2-digit year, e.g. "26"
REPTMON  = REPTDATE.strftime("%m")             # zero-padded month
REPTDAY  = REPTDATE.strftime("%d")             # zero-padded day
RDATE    = REPTDATE.strftime("%d/%m/%y")       # DDMMYY8. equivalent

REPTYEAR_INT = REPTDATE.year
REPTMON_INT  = REPTDATE.month

# EIBDRB01@%OMM.%OYY..TXT
OUTPUT_FILE = OUTPUT_DIR / f"EIBDRB01@{REPTMON}{REPTYY}.TXT"

print(f"  Report date : {RDATE}")
print(f"  Year/Mon/Day: {REPTYEAR}/{REPTMON}/{REPTDAY}")

# ============================================================================
# STEP 2: RESOLVE INPUT FILE NAMES
# The daily filenames are fully determined by REPTDATE, so they are built
# directly rather than via input_date.get_latest_file(). input_date.py's
# generic patterns are tuned for mmwwyy/ddmmyy/mmddyy orderings and would
# mis-parse a yymmdd filename (and could not reliably tell the daily
# "fcyfd260722" form apart from the weekly "fcyfd07326" form), so a direct,
# regex-validated construction is used instead to guarantee the correct
# daily file is selected.
# ============================================================================
print("\nStep 2: Resolving DEPO (FCY FD) / WALK (Walker) file names...")

FCY_FILE = INPUT_DEPO_DIR / f"fcyfd{REPTYY}{REPTMON}{REPTDAY}.sas7bdat"         # /dwh/dp_fcy (daily)
WK_FILE  = INPUT_WALK_DIR / f"wkdtl{REPTYY}{REPTMON}{REPTDAY}.sas7bdat"         # /dwh/dwh_m/tempsource/walker (daily)

if not re.fullmatch(r"fcyfd\d{6}\.sas7bdat", FCY_FILE.name):
    raise ValueError(f"FCY filename does not match daily yymmdd pattern: {FCY_FILE.name}")
if not FCY_FILE.exists():
    raise FileNotFoundError(f"FCY FD file not found: {FCY_FILE}")
if not WK_FILE.exists():
    raise FileNotFoundError(f"WALK detail file not found: {WK_FILE}")

print(f"  FCY (DEPO.FD)     : {FCY_FILE.name}")
print(f"  WK  (WALK.WKDTL)  : {WK_FILE.name}")

# ============================================================================
# HELPER: SAS -> TEMPORARY PARQUET (chunked), read via DuckDB, then deleted
# ============================================================================
def sas_to_parquet(src: Path, dst: Path, tag: str, chunk_rows: int = CHUNK_ROWS) -> int:
    """Chunked .sas7bdat -> Parquet. Schema is locked on the first chunk. Returns row count."""
    print(f"  [{tag}] Converting {src.name} -> temporary parquet ...")
    writer, schema, total = None, None, 0
    try:
        for chunk in pd.read_sas(str(src), encoding="latin1", chunksize=chunk_rows):
            for col in chunk.columns[chunk.dtypes == object]:
                chunk[col] = chunk[col].astype("string")
            table = pa.Table.from_pandas(chunk, preserve_index=False)
            if writer is None:
                schema = table.schema
                writer = pq.ParquetWriter(str(dst), schema, compression="snappy")
            else:
                table = table.cast(schema)
            writer.write_table(table)
            total += len(chunk)
    finally:
        if writer is not None:
            writer.close()
    print(f"  [{tag}] Done - {total:,} rows.")
    return total


def read_fcy_raw() -> pl.DataFrame:
    """DEPO.FD: WHERE CURCODE NE 'MYR' AND CURBAL GE 0 (temp parquet, removed afterwards)."""
    with tempfile.TemporaryDirectory(dir=TEMP_DIR) as tmp:
        tmp_parquet = Path(tmp) / "fcyfd.parquet"
        if sas_to_parquet(FCY_FILE, tmp_parquet, "FCY") == 0:
            return pl.DataFrame(schema={"CURCODE": pl.Utf8, "CURBAL": pl.Float64,
                                        "OPENDT": pl.Float64, "CLOSEDT": pl.Float64,
                                        "OPENIND": pl.Utf8})
        con = duckdb.connect(database=":memory:")
        try:
            return con.execute(f"""
                SELECT
                    CAST(CURCODE  AS VARCHAR) AS CURCODE,
                    CAST(CURBAL   AS DOUBLE)  AS CURBAL,
                    CAST(OPENDT   AS DOUBLE)  AS OPENDT,
                    CAST(CLOSEDT  AS DOUBLE)  AS CLOSEDT,
                    CAST(OPENIND  AS VARCHAR) AS OPENIND
                FROM read_parquet('{tmp_parquet.as_posix()}')
                WHERE TRIM(CURCODE) != 'MYR' AND CURBAL >= 0
            """).pl()
        finally:
            con.close()


def read_wk_raw() -> pl.DataFrame:
    """WALK.WKDTL<yymmdd> (temp parquet, removed afterwards)."""
    with tempfile.TemporaryDirectory(dir=TEMP_DIR) as tmp:
        tmp_parquet = Path(tmp) / "wkdtl.parquet"
        if sas_to_parquet(WK_FILE, tmp_parquet, "WK") == 0:
            return pl.DataFrame(schema={"CURR": pl.Utf8, "CURBAL": pl.Float64})
        con = duckdb.connect(database=":memory:")
        try:
            return con.execute(f"""
                SELECT
                    CAST(CURR   AS VARCHAR) AS CURR,
                    CAST(CURBAL AS DOUBLE)  AS CURBAL
                FROM read_parquet('{tmp_parquet.as_posix()}')
            """).pl()
        finally:
            con.close()


# ============================================================================
# HELPER: packed-date decode
# Replicates: IF x NOT IN (0,.) THEN y = INPUT(SUBSTR(PUT(x,Z11.),1,8),MMDDYY8.);
#             ELSE y = 0;
# YEARCUTOFF=1950 two-digit year rule applied (yy >= 50 -> 19xx, else 20xx).
# ============================================================================
def _decode_packed_date(value) -> Optional[date]:
    if value is None:
        return None
    try:
        ival = int(value)
    except (TypeError, ValueError):
        return None
    if ival == 0:
        return None

    z11 = f"{ival:011d}"
    field6 = z11[:6]           # MMDDYY8. reads MM DD YY from the 8-char field
    mm = int(field6[0:2])
    dd = int(field6[2:4])
    yy = int(field6[4:6])
    year = 1900 + yy if yy >= 50 else 2000 + yy

    try:
        return date(year, mm, dd)
    except ValueError:
        return None


# ============================================================================
# STEP 4: BUILD FCY  (DATA FCY; SET DEPO.FD; WHERE CURCODE NE 'MYR' AND CURBAL GE 0;)
# ============================================================================
print("\nStep 4: Building FCY (FD) dataset...")

fcy_raw = read_fcy_raw()

fcy = fcy_raw.with_columns([
    (pl.col("CURBAL") / 1000.0).alias("CURBAL"),
    pl.col("OPENDT").map_elements(_decode_packed_date, return_dtype=pl.Date).alias("OPENDT_D"),
    pl.col("CLOSEDT").map_elements(_decode_packed_date, return_dtype=pl.Date).alias("CLOSEDT_D"),
])

fcy = fcy.with_columns([
    pl.when(
        (pl.col("OPENDT_D").dt.year() == REPTYEAR_INT)
        & (pl.col("OPENDT_D").dt.month() == REPTMON_INT)
        & (pl.col("CLOSEDT_D").dt.year() == pl.col("OPENDT_D").dt.year())
        & (pl.col("CLOSEDT_D").dt.month() == pl.col("OPENDT_D").dt.month())
    ).then(1).otherwise(0).alias("OPCLMH"),
    pl.when(~pl.col("OPENIND").str.strip_chars().is_in(["B", "C", "P"]))
      .then(1).otherwise(0).alias("OSACCT"),
])

fcy = fcy.with_columns(
    pl.when((pl.col("OPCLMH") != 1) & (pl.col("CURBAL") > 0))
      .then(1).otherwise(0).alias("NOACCT")
)

fcy = fcy.with_columns([
    pl.lit(3).alias("ID"),
    pl.lit(REPTDATE).alias("REPTDATE"),
]).select(["REPTDATE", "ID", "CURCODE", "CURBAL", "NOACCT", "OSACCT"])

print(f"  FCY rows: {len(fcy):,}")

# ============================================================================
# STEP 5: BUILD WK  (DATA WK; SET WALK.WKDTL...;)
# ============================================================================
print("\nStep 5: Building WK (Walker) dataset...")

wk_raw = read_wk_raw()

wk = wk_raw.with_columns([
    (pl.col("CURBAL") / 1000.0 * -1).alias("CURBAL"),
    pl.col("CURR").str.slice(3, 3).alias("CURCODE"),
    pl.lit(2).alias("ID"),
    pl.lit(REPTDATE).alias("REPTDATE"),
    pl.lit(0).alias("NOACCT"),
    pl.lit(0).alias("OSACCT"),
]).select(["REPTDATE", "ID", "CURCODE", "CURBAL", "NOACCT", "OSACCT"])

print(f"  WK rows: {len(wk):,}")

# ============================================================================
# STEP 6: COMBINE, SUMMARISE, DUPLICATE TO ID=1, RE-SUMMARISE, PIVOT
# DATA FCY; SET FCY WK; -> PROC SORT/SUMMARY BY REPTDATE ID CURCODE SUM=
# -> CURBAL = ROUND(CURBAL/1000,.001); OUTPUT; ID=1; OUTPUT;
# -> PROC SUMMARY BY REPTDATE ID (TOTAL) / BY REPTDATE ID CURCODE (currency)
# -> PROC TRANSPOSE + MERGE FD TOTAL
# ============================================================================
print("\nStep 6: Aggregating and building RBDP...")

combined = pl.concat([fcy, wk], how="vertical")

con = duckdb.connect(database=":memory:")
con.register("combined", combined)

summed = con.execute("""
    SELECT REPTDATE, ID, CURCODE,
           SUM(CURBAL)  AS CURBAL,
           SUM(NOACCT)  AS NOACCT,
           SUM(OSACCT)  AS OSACCT
    FROM combined
    GROUP BY REPTDATE, ID, CURCODE
""").pl()
con.close()

# Millions conversion + duplicate every record under ID=1 (combined A+B total).
summed = summed.with_columns(
    (pl.col("CURBAL") / 1000.0).round(3).alias("CURBAL")
)
doubled = pl.concat([summed, summed.with_columns(pl.lit(1).alias("ID"))], how="vertical")

con = duckdb.connect(database=":memory:")
con.register("doubled", doubled)

total = con.execute("""
    SELECT REPTDATE, ID,
           SUM(CURBAL) AS TOTFCYFD,
           SUM(NOACCT) AS NOACCT,
           SUM(OSACCT) AS OSACCT
    FROM doubled
    GROUP BY REPTDATE, ID
""").pl()

# Currency breakdown replicates PROC TRANSPOSE without needing a generic
# pivot: only the twelve currencies the original report names are broken
# out (any other currency code still feeds into TOTFCYFD above).
currency_case = ",\n           ".join(
    f"SUM(CASE WHEN CURCODE = '{code}' THEN CURBAL END) AS {code}"
    for code in CURRENCY_CODES
)
currency_wide = con.execute(f"""
    SELECT REPTDATE, ID,
           {currency_case}
    FROM doubled
    GROUP BY REPTDATE, ID
""").pl()
con.close()

rbdp = total.join(currency_wide, on=["REPTDATE", "ID"], how="inner")
rbdp = rbdp.with_columns([
    pl.col(code).fill_null(0.0) for code in CURRENCY_CODES
])

del fcy, wk, combined, summed, doubled, total, currency_wide
gc.collect()

print(f"  RBDP rows: {len(rbdp):,}")

# ============================================================================
# STEP 7: APPEND TO MONTHLY STORE  (%MACRO APPEND)
# Day 01 -> overwrite the monthly store with today's rows.
# Otherwise -> prepend today's rows, drop duplicate REPTDATE+ID keeping the
#              new (first) occurrence, then sort BY REPTDATE ID.
# ============================================================================
print("\nStep 7: Updating monthly store (RB01DP)...")

STORE_FILE = STORE_DIR / f"rb01dp{REPTMON}{REPTYY}.parquet"         # Generated on 1st of the month (parquet file)

if REPTDAY == "01":
    store_df = rbdp
else:
    if STORE_FILE.exists():
        existing_df = pl.read_parquet(STORE_FILE)
        store_df = pl.concat([rbdp, existing_df], how="vertical_relaxed")
    else:
        store_df = rbdp
    store_df = store_df.unique(subset=["REPTDATE", "ID"], keep="first", maintain_order=True)

store_df = store_df.sort(["REPTDATE", "ID"])
store_df.write_parquet(STORE_FILE)

print(f"  Store file : {STORE_FILE}")
print(f"  Store rows : {len(store_df):,}")

del rbdp
gc.collect()

# ============================================================================
# STEP 8: GENERATE REPORT  (DATA _NULL_; SET STORE.RB01DP&REPTMON; FILE SASLIST;)
# DCB is RECFM=FB (not FBA) -> no ASA carriage-control character; this is a
# plain fixed-width (LRECL=300) sequential listing with no page-overflow
# logic (no HEADER=NEWPAGE / _PAGE_ in the source), so PAGE_SIZE pagination
# does not apply here.
# ============================================================================
print("\nStep 8: Generating report...")


def _comma(value, width: int, decimals: int = 0) -> str:
    """COMMA<width>.<decimals> format. OPTIONS MISSING=0 -> missing prints as 0."""
    v = 0.0 if value is None else float(value)
    if decimals > 0:
        s = f"{v:,.{decimals}f}"
    else:
        s = f"{v:,.0f}"
    return s.ljust(width)


def _place(buf: list, col: int, text: str) -> None:
    """Write *text* left-to-right starting at 1-based column *col*."""
    start = col - 1
    end = start + len(text)
    if end > len(buf):
        text = text[: len(buf) - start]
        end = len(buf)
    buf[start:end] = list(text)


def _new_line() -> list:
    return [" "] * LRECL


def _build_header_lines() -> list:
    lines = []

    l = _new_line(); _place(l, 1, "REPORT ID : EIBDRB01"); lines.append(l)
    l = _new_line(); _place(l, 1, "DAILY TOTAL OUTSTANDING BALANCE/ACCOUNT ON FCY FD & FOREIGN COMPANIES"); lines.append(l)
    l = _new_line(); _place(l, 1, f"AS AT {RDATE}"); lines.append(l)
    l = _new_line(); lines.append(l)  # blank line

    l = _new_line()
    _place(l, 2, "DATE")
    _place(l, 60, "OUTSTANDING AMOUNT (RM'MIL) (3-decimal)")
    lines.append(l)

    l = _new_line(); _place(l, 213, "TOTAL NO OF O/S ACCT"); lines.append(l)

    l = _new_line()
    for code, col in zip(CURRENCY_CODES, CURRENCY_COLS):
        _place(l, col, code)
    _place(l, 195, "TOT AMT O/S RM")
    _place(l, 213, "NO OF A/C")
    _place(l, 227, "NO OF A/C")
    lines.append(l)

    l = _new_line()
    _place(l, 2, "(A)+(B)")
    for col in CURRENCY_COLS:
        _place(l, col, "TOTAL")
    _place(l, 195, "TOTAL")
    _place(l, 213, "(EXCL")
    _place(l, 227, "(INCL")
    lines.append(l)

    l = _new_line()
    _place(l, 4, "(A)")
    for col in CURRENCY_COLS:
        _place(l, col, "FRGN CO.")
    _place(l, 195, "FRGN CO.")
    _place(l, 213, "ZERO")
    _place(l, 227, "ZERO")
    lines.append(l)

    l = _new_line()
    _place(l, 4, "(B)")
    for col in CURRENCY_COLS:
        _place(l, col, "FCY FD")
    _place(l, 195, "FCY FD")
    _place(l, 213, "BALANCE)")
    _place(l, 227, "BALANCE)")
    lines.append(l)

    l = _new_line(); _place(l, 1, "-" * 275); lines.append(l)

    return lines


output_lines: list = _build_header_lines()

current_rpdate = None
for row in store_df.iter_rows(named=True):
    if row["ID"] == 1:
        current_rpdate = row["REPTDATE"].strftime("%d/%m/%y")

    l = _new_line()
    _place(l, 2, f"{(current_rpdate or ''):<8s}")
    for code, col in zip(CURRENCY_CODES, CURRENCY_COLS):
        _place(l, col, _comma(row.get(code), 16, 3))
    _place(l, 195, _comma(row.get("TOTFCYFD"), 16, 3))
    _place(l, 213, _comma(row.get("NOACCT"), 10, 0))
    _place(l, 227, _comma(row.get("OSACCT"), 10, 0))
    output_lines.append(l)

    if row["ID"] == 3:
        l = _new_line()
        _place(l, 1, "-" * 275)
        output_lines.append(l)

with open(OUTPUT_FILE, "w", encoding="latin1") as fh:
    for line in output_lines:
        fh.write("".join(line) + "\n")

print(f"\n  Output written : {OUTPUT_FILE}")
print(f"  Total lines    : {len(output_lines):,}")
for line in output_lines:
    print("".join(line).rstrip())

sftp_put(OUTPUT_FILE, SFTP_DIR_BANK_TOTAL)

del store_df
gc.collect()

print("\nEIBDRB01 complete.\n")
