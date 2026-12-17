#!/usr/bin/env python3
"""
Program : EIBDLN1M.py
Purpose : Daily Movement in Bank's Loans/OD Accounts Report
          Net Increased/(Decreased) of RM1 Million & Above Per Customer
"""

import os
import gc
import sys
import tempfile
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

import duckdb
import pandas as pd
import paramiko
import pyreadstat
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

# ============================================================================
# DWH CONTROL FILES  (batch date + SFTP credentials)
# ============================================================================
BATCH_DATE_CTL_FILE = Path("/sasdata/dwh/control/ctl_dwh_batch_dttm.sas7bdat")
SFTP_CONTROL_FILE   = Path("/sasdata/dwh/control/ctl_dwh_sftp_info.sas7bdat")


def get_batch_date_dwh(source_system_cd: str) -> str:
    """Return BATCH_DTTM ("YYYY-MM-DD HH:MM:SS") for the given SOURCE_SYSTEM_CD."""
    if not BATCH_DATE_CTL_FILE.exists():
        raise FileNotFoundError(f"Batch date control file not found: {BATCH_DATE_CTL_FILE}")

    ctl = pd.read_sas(BATCH_DATE_CTL_FILE, format="sas7bdat", encoding="utf-8")
    ctl.columns = [str(c).upper().strip() for c in ctl.columns]

    rows = ctl.loc[ctl["SOURCE_SYSTEM_CD"] == source_system_cd]
    if rows.empty:
        raise RuntimeError(
            f"SOURCE_SYSTEM_CD '{source_system_cd}' not found in {BATCH_DATE_CTL_FILE}"
        )

    batch_dttm = pd.to_datetime(rows.iloc[0]["BATCH_DTTM"])
    return batch_dttm.strftime("%Y-%m-%d %H:%M:%S")


def get_sftp_info(host_desc: str):
    """Read one SFTP configuration row from the DWH control file."""
    if not SFTP_CONTROL_FILE.exists():
        raise FileNotFoundError(f"SFTP control file not found: {SFTP_CONTROL_FILE}")

    ctl = pd.read_sas(SFTP_CONTROL_FILE, format="sas7bdat", encoding="utf-8")
    ctl.columns = [str(c).upper().strip() for c in ctl.columns]

    required = {"HOST_DESC", "SFTP_ID", "SFTP_PW", "HOST_IP"}
    missing_columns = sorted(required.difference(ctl.columns))
    if missing_columns:
        raise RuntimeError("SFTP control file is missing columns: " + ", ".join(missing_columns))

    descriptions = ctl["HOST_DESC"].fillna("").astype(str).str.strip()
    rows = ctl[descriptions.eq(host_desc)]
    if len(rows) != 1:
        raise RuntimeError(f"Expected exactly one SFTP row for '{host_desc}'; found {len(rows)}")

    row = rows.iloc[0]
    clean = lambda value: "".join(str(value).split()) if pd.notna(value) else ""
    sftp_id = clean(row["SFTP_ID"])
    sftp_pw = clean(row["SFTP_PW"])
    host_ip = clean(row["HOST_IP"])
    host_key = clean(row["HOST_KEY"]) if "HOST_KEY" in ctl.columns else ""

    empty_values = [
        name for name, value in (("SFTP_ID", sftp_id), ("SFTP_PW", sftp_pw), ("HOST_IP", host_ip))
        if not value
    ]
    if empty_values:
        raise RuntimeError(f"SFTP row for '{host_desc}' has blank values: {', '.join(empty_values)}")

    return sftp_id, sftp_pw, host_ip, host_key
    

# ============================================================================
# PATH CONFIGURATION
# ============================================================================
# Input directories - Production
BASE_DIR          = Path("/dwh")
INPUT_LOAN_DIR    = BASE_DIR / "lnd_ln"
INPUT_CIS_DIR     = BASE_DIR / "rsd_cis"
INPUT_BRANCH_FILE = Path("/sasdata/rawdata/lookup") / "LKP_BRANCH"

OUTPUT_DIR  = Path("/host_pq/mis/output/ln/report")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Scratch area for the temporary parquet files (None = system temp).
# CISLN is ~14 GB, so point this at a volume with enough free space.
TEMP_DIR = None

# Report date source and SFTP target (JCL step RUNSFTP -> DRR)
SOURCE_SYSTEM_CD = "LN"
DRR_HOST_DESC    = "Data Report Repository (DRR)"
DRR_REMOTE_DIR   = "BBRS-BBR/LN1M"

# # Input directories - Testing
# BASE_DIR    = Path("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS")
# INPUT_LOAN_DIR    = BASE_DIR / "input" / "prod" / "EIBDLN1M"
# INPUT_CISLN_DIR   = BASE_DIR / "input" / "prod" / "cis" / "CISLN_loan.sas7bdat"
# INPUT_CISDP_DIR   = BASE_DIR / "input" / "prod" / "cis" / "CISDP_deposit.sas7bdat"
# INPUT_BRANCH_FILE = Path("/sasdata/rawdata/lookup") / "LKP_BRANCH"

# OUTPUT_DIR  = BASE_DIR / "output" / "EIBDLN1M"
# OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# # Parquet cache directory (temporary intermediates — cleared after use)
# CACHE_DIR = BASE_DIR / "input" / "prod" / "EIBDLN1M"
# CACHE_DIR.mkdir(parents=True, exist_ok=True)

# ============================================================================
# CHUNK SIZE FOR STREAMING LARGE .sas7bdat FILES
# ============================================================================
# pyreadstat re-positions the reader for every chunk, so fewer, larger chunks are faster.
CHUNK_ROWS   = 2_000_000
READ_WORKERS = 1                                      # >1 reads chunks in parallel (uses more memory)
ROW_LIMIT    = int(os.environ.get("ROW_LIMIT", 0))   # 0 = no limit (test mode via env)

# Only the columns the report actually uses are read from each .sas7bdat file.
CIS_COLUMNS   = ["ACCTNO", "CUSTNAME", "SECCUST"]
LOAN_COLUMNS  = ["ACCTNO", "BRANCH", "PRODUCT", "APPRLIMT", "APPRLIM2", "BALANCE"]
LOANX_COLUMNS = ["ACCTNO", "BRANCH", "PRODUCT", "APPRLIMT", "BALANCE"]

# ============================================================================
# REPORT PAGE CONFIGURATION
# ============================================================================
PAGE_SIZE      = 60    # lines per page (SAS default)
HEADER_LINES   = 10    # header block occupies 10 lines

# ============================================================================
# STEP 1: REPORT DATE  (LN batch date from ctl_dwh_batch_dttm)
# SAS: REPTDATE = LOAN.REPTDATE ; REPTPDAT = REPTDATE-1
# ============================================================================
print("Step 1: Deriving report date...")

batch_dt = datetime.strptime(get_batch_date_dwh(SOURCE_SYSTEM_CD), "%Y-%m-%d %H:%M:%S")
reptdate = batch_dt.date()
reptpdat = reptdate - timedelta(days=1)

RDATE     = reptdate.strftime("%d/%m/%y")      # DDMMYY8.
REPTDAY   = reptdate.strftime("%d")
REPTMON   = reptdate.strftime("%m")
REPTYEAR  = reptdate.strftime("%y")
REPTPDAY  = reptpdat.strftime("%d")
REPTPMON  = reptpdat.strftime("%m")
REPTPYEA  = reptpdat.strftime("%y")

# Week token used in the CIS dataset names (same day ranges as EIWFRMCR.py)
if 1 <= reptdate.day <= 8:
    REPTWEEK = "1"
elif 9 <= reptdate.day <= 15:
    REPTWEEK = "2"
elif 16 <= reptdate.day <= 22:
    REPTWEEK = "3"
else:
    REPTWEEK = "4"

# JCL: PUT //SAP.PBB.LN1M.DAILY(+1)  LN1M%ODD.%OMM..TXT  ->  LN1M<DD><MM>.TXT
OUTPUT_FILE      = OUTPUT_DIR / f"LN1M{REPTDAY}{REPTMON}.txt"
REMOTE_FILE_NAME = f"LN1M{REPTDAY}{REPTMON}.TXT"

print(f"  Report date  : {RDATE}")
print(f"  Current      : {REPTMON}/{REPTDAY}/{REPTYEAR}")
print(f"  Previous     : {REPTPMON}/{REPTPDAY}/{REPTPYEA}")
print(f"  Output file  : {OUTPUT_FILE.name}")

# ============================================================================
# STEP 2: RESOLVE INPUT FILES  (LOAN = report date, LOANX = report date - 1)
# ============================================================================
print("\nStep 2: Resolving input files...")


def _find_input(directory: Path, stem: str) -> Path:
    """Return the file in *directory* whose name starts with *stem*."""
    matches = sorted(directory.glob(f"{stem}*"))
    if not matches:
        raise FileNotFoundError(f"Input file not found in {directory} (expected prefix '{stem}')")
    return matches[0]


loan_path  = _find_input(INPUT_LOAN_DIR, f"ln{REPTYEAR}{REPTMON}{REPTDAY}")
loanx_path = _find_input(INPUT_LOAN_DIR, f"ln{REPTPYEA}{REPTPMON}{REPTPDAY}")
cisln_path = _find_input(INPUT_CIS_DIR,  f"cisr1ln{REPTYEAR}{REPTPMON}{REPTPDAY}")
cisdp_path = _find_input(INPUT_CIS_DIR,  f"cisr1ca{REPTYEAR}{REPTPMON}{REPTPDAY}")

print(f"  LOAN  : {loan_path.name}")
print(f"  LOANX : {loanx_path.name}")
print(f"  CISLN : {cisln_path.name}")
print(f"  CISDP : {cisdp_path.name}")

# ============================================================================
# HELPER: STREAM .sas7bdat -> TEMPORARY PARQUET  (deleted automatically)
# ============================================================================
print("\nStep 3: Converting .sas7bdat into parquet...")

def sas_to_parquet(sas_path: Path, parquet_path: Path, tag: str, columns=None) -> None:
    """Convert a large .sas7bdat to Parquet in streaming chunks (only *columns* if given)."""
    print(f"  [{tag}] Converting {sas_path.name} -> temporary parquet ...")
    writer = None
    schema = None
    total = 0

    try:
        chunks = pyreadstat.read_file_in_chunks(
            pyreadstat.read_sas7bdat,
            str(sas_path),
            chunksize=CHUNK_ROWS,
            limit=ROW_LIMIT,
            multiprocess=READ_WORKERS > 1,
            num_processes=READ_WORKERS,
            encoding="latin1",
            usecols=columns,
        )
        for chunk, _meta in chunks:
            table = pa.Table.from_pandas(chunk, preserve_index=False)

            if schema is None:
                # Never lock a 'null' type from a chunk that was blank for a text column
                fields = [
                    pa.field(f.name, pa.string()) if pa.types.is_null(f.type) else f
                    for f in table.schema
                ]
                schema = pa.schema(fields)
                table = table.cast(schema, safe=False)
                writer = pq.ParquetWriter(parquet_path, schema, compression="snappy")
            else:
                arrays = []
                for field in schema:
                    col = table.column(field.name)
                    if col.type != field.type:
                        try:
                            col = col.cast(field.type, safe=False)
                        except Exception as exc:
                            raise RuntimeError(
                                f"[{tag}] Cannot cast '{field.name}' from {col.type} "
                                f"to {field.type}: {exc}"
                            ) from exc
                    arrays.append(col)
                table = pa.Table.from_arrays(arrays, schema=schema)

            writer.write_table(table)
            total += len(chunk)
            del chunk, table
            gc.collect()
    finally:
        if writer is not None:
            writer.close()

    print(f"  [{tag}] Done - {total:,} rows.")


@contextmanager
def temp_parquet(sas_path: Path, tag: str, columns=None):
    """Yield the path of a temporary Parquet copy of *sas_path*; removed on exit."""
    with tempfile.TemporaryDirectory(dir=TEMP_DIR) as tmp:
        parquet_path = Path(tmp) / f"{tag.lower()}.parquet"
        sas_to_parquet(sas_path, parquet_path, tag, columns)
        yield parquet_path
        

# # ============================================================================
# # DEBUG: INSPECT LOAN PARQUET COLUMNS
# # ============================================================================
# print("\nDEBUG: Inspecting LOAN parquet columns...")
# con = duckdb.connect(database=":memory:")
# print("LNTYPE values currently mapped to NULL (excluded from report):")
# print(con.execute(f"""
#     SELECT LNTYPE, COUNT(*) as cnt
#     FROM read_parquet('{LOAN_CACHE}')
#     WHERE LNTYPE NOT IN ('OD','HP','RC','HL','FL','ST','FR','FT','FS')
#        OR LNTYPE IS NULL
#     GROUP BY LNTYPE
#     ORDER BY cnt DESC
# """).pl())
# con.close()

# ============================================================================
# STEP 4: BUILD CISNM  (customer-name lookup)
# SAS: SET CISDP.DEPOSIT CISLN.LOAN; PROC SORT BY ACCTNO SECCUST CUSTNAME;
#      PROC SORT NODUPKEY BY ACCTNO  -> first row per ACCTNO
# SAS sorts missing/blank first, so NULLS FIRST is required (DuckDB default is NULLS LAST).
# ============================================================================
def build_cisnm() -> pl.DataFrame:
    with temp_parquet(cisdp_path, "CISDP", CIS_COLUMNS) as cisdp_pq, \
         temp_parquet(cisln_path, "CISLN", CIS_COLUMNS) as cisln_pq:
        con = duckdb.connect(database=":memory:")
        try:
            return con.execute(f"""
                WITH combined AS (
                    SELECT CAST(ACCTNO   AS BIGINT)  AS ACCTNO,
                           CAST(CUSTNAME AS VARCHAR) AS CUSTNAME,
                           CAST(SECCUST  AS VARCHAR) AS SECCUST
                    FROM read_parquet('{cisdp_pq.as_posix()}')
                    UNION ALL
                    SELECT CAST(ACCTNO   AS BIGINT)  AS ACCTNO,
                           CAST(CUSTNAME AS VARCHAR) AS CUSTNAME,
                           CAST(SECCUST  AS VARCHAR) AS SECCUST
                    FROM read_parquet('{cisln_pq.as_posix()}')
                ),
                ranked AS (
                    SELECT *,
                           ROW_NUMBER() OVER (
                               PARTITION BY ACCTNO
                               ORDER BY SECCUST NULLS FIRST, CUSTNAME NULLS FIRST
                           ) AS rn
                    FROM combined
                )
                SELECT ACCTNO, CUSTNAME, SECCUST FROM ranked WHERE rn = 1
            """).pl()
        finally:
            con.close()


# ============================================================================
# STEP 5: BUILD SASC  (current-period loan summary, one row per BRANCH+ACCTNO)
# ACCTYPE does not exist in the parquet file, so it is derived from ACCTNO:
#   ACCTYPE='OD'  <=>  ACCTNO between 3000000000 and 3999999999
#   ACCTYPE='LN'  <=>  ACCTNO outside that range (dataset contains only OD + LN)
# CATG rules (same order as the SAS program; WHEN order must not be changed):
#   OD : 3-series ACCTNO, PRODUCT not in (107,173)  (107/173 = SAS DELETE)
#   RC : PRODUCT in (302,350,364,365,506,902,903,910,925,951)
#   HP : PRODUCT in (128,130,131,132,380,381,700,705,720,725)
#   TL : any other non-3-series ACCTNO
#   NULL (excluded by WHERE CATG IS NOT NULL) : 3-series ACCTNO with PRODUCT 107/173
# ============================================================================
def build_sasc() -> pl.DataFrame:
    with temp_parquet(loan_path, "LOAN", LOAN_COLUMNS) as loan_pq:
        con = duckdb.connect(database=":memory:")
        try:
            return con.execute(f"""
                WITH categorised AS (
                    SELECT
                        CAST(ACCTNO   AS BIGINT)  AS ACCTNO,
                        CAST(BRANCH   AS INTEGER) AS BRANCH,
                        'C'                       AS TDI,
                        CAST(APPRLIMT AS DOUBLE)  AS APPRLIMT,
                        CAST(APPRLIM2 AS DOUBLE)  AS APPRLIM2,
                        CAST(BALANCE  AS DOUBLE)  AS BALANCE,
                        CASE
                            WHEN CAST(ACCTNO AS BIGINT) BETWEEN 3000000000 AND 3999999999
                                 AND COALESCE(CAST(PRODUCT AS INTEGER), 0) NOT IN (107,173)
                                                                            THEN 'OD'
                            WHEN CAST(PRODUCT AS INTEGER) IN
                                 (302,350,364,365,506,902,903,910,925,951)  THEN 'RC'
                            WHEN CAST(PRODUCT AS INTEGER) IN
                                 (128,130,131,132,380,381,700,705,720,725)  THEN 'HP'
                            WHEN CAST(ACCTNO AS BIGINT) NOT BETWEEN 3000000000 AND 3999999999
                                                                            THEN 'TL'
                            ELSE NULL
                        END AS CATG
                    FROM read_parquet('{loan_pq.as_posix()}')
                )
                SELECT
                    ACCTNO, BRANCH, 'C' AS TDI,
                    MAX(APPRLIMT)   AS APPRLIMT,
                    MAX(APPRLIM2)   AS APPRLIM2,
                    ANY_VALUE(CATG) AS CATG,
                    SUM(BALANCE)    AS ACCBAL,
                    SUM(APPRLIMT)   AS LIMTBAL
                FROM categorised
                WHERE CATG IS NOT NULL
                GROUP BY ACCTNO, BRANCH
            """).pl()
        finally:
            con.close()


# ============================================================================
# STEP 6: BUILD SASP  (previous-period loan summary)
# SAS: IF FIRST.BRANCH OR FIRST.ACCTNO THEN PACCBAL=0.00;   <-- PLIMBAL is NOT reset
#      PACCBAL + BALANCE;  PLIMBAL + APPRLIMT;
# PLIMBAL is a retained sum that is never reset, so at each BRANCH+ACCTNO output it
# holds the RUNNING TOTAL of APPRLIMT over all SASP rows up to that account (sorted
# BY BRANCH ACCTNO). This original SAS behaviour is preserved on purpose.
# ============================================================================
def build_sasp() -> pl.DataFrame:
    with temp_parquet(loanx_path, "LOANX", LOANX_COLUMNS) as loanx_pq:
        con = duckdb.connect(database=":memory:")
        try:
            return con.execute(f"""
                WITH categorised AS (
                    SELECT
                        CAST(ACCTNO   AS BIGINT)  AS ACCTNO,
                        CAST(BRANCH   AS INTEGER) AS BRANCH,
                        CAST(APPRLIMT AS DOUBLE)  AS APPRLIMT,
                        CAST(BALANCE  AS DOUBLE)  AS BALANCE,
                        CASE
                            WHEN CAST(ACCTNO AS BIGINT) BETWEEN 3000000000 AND 3999999999
                                 AND COALESCE(CAST(PRODUCT AS INTEGER), 0) NOT IN (107,173)
                                                                            THEN 'OD'
                            WHEN CAST(PRODUCT AS INTEGER) IN
                                 (302,350,364,365,506,902,903,910,925,951)  THEN 'RC'
                            WHEN CAST(PRODUCT AS INTEGER) IN
                                 (128,130,131,132,380,381,700,705,720,725)  THEN 'HP'
                            WHEN CAST(ACCTNO AS BIGINT) NOT BETWEEN 3000000000 AND 3999999999
                                                                            THEN 'TL'
                            ELSE NULL
                        END AS CATG
                    FROM read_parquet('{loanx_pq.as_posix()}')
                ),
                grouped AS (
                    SELECT ACCTNO, BRANCH, 'P' AS TDI,
                           ANY_VALUE(CATG)              AS CATG,
                           SUM(BALANCE)                 AS PACCBAL,
                           COALESCE(SUM(APPRLIMT), 0)   AS GRPLIM
                    FROM categorised
                    WHERE CATG IS NOT NULL
                    GROUP BY ACCTNO, BRANCH
                )
                SELECT ACCTNO, BRANCH, TDI, CATG, PACCBAL,
                       SUM(GRPLIM) OVER (
                           ORDER BY BRANCH, ACCTNO
                           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                       ) AS PLIMBAL
                FROM grouped
            """).pl()
        finally:
            con.close()


print("\nStep 4: Building CISNM (customer name lookup)...")
cisnm = build_cisnm()
gc.collect()
print(f"  CISNM rows: {len(cisnm):,}")

print("\nStep 5: Building SASC (current period)...")
sasc = build_sasc()
gc.collect()
print(f"  SASC rows: {len(sasc):,}")

print("\nStep 6: Building SASP (previous period)...")
sasp = build_sasp()
gc.collect()
print(f"  SASP rows: {len(sasp):,}")

# ============================================================================
# STEP 7: MERGE SASP + SASC  (SAS last-dataset-wins = SASC wins)
# DATA SASC; MERGE SASP SASC; BY BRANCH ACCTNO;
# IF TDI='P' THEN LIMTBAL=PLIMBAL;
# MOVEAMTS = ACCBAL - PACCBAL;  IF MOVEAMT >= 1000000;
# ============================================================================
print("\nStep 7: Merging SASP + SASC and calculating movements...")

# SAS MERGE SASP SASC — SASC columns overwrite SASP columns when both present.
# Columns that only exist in SASP (PACCBAL, PLIMBAL) are always retained.
# TDI from SASC ('C') overwrites SASP ('P') when there is a match;
# when there is NO SASC row (left-only), TDI remains 'P'.
sasc_pd = sasc.to_pandas()
sasp_pd = sasp.to_pandas()

merged = pd.merge(
    sasp_pd[["ACCTNO", "BRANCH", "CATG", "PACCBAL", "PLIMBAL", "TDI"]].rename(
        columns={"TDI": "TDI_P", "CATG": "CATG_P"}
    ),
    sasc_pd[["ACCTNO", "BRANCH", "CATG", "ACCBAL", "LIMTBAL", "APPRLIMT",
              "APPRLIM2", "TDI"]].rename(
        columns={"TDI": "TDI_C", "CATG": "CATG_C"}
    ),
    on=["BRANCH", "ACCTNO"],
    how="outer",
)

# Replicate SAS last-dataset-wins for overlapping fields
merged["ACCBAL"]   = merged["ACCBAL"].fillna(0.0)
merged["PACCBAL"]  = merged["PACCBAL"].fillna(0.0)
merged["LIMTBAL"]  = merged["LIMTBAL"].fillna(0.0)
merged["PLIMBAL"]  = merged["PLIMBAL"].fillna(0.0)

# CATG: SASC wins when present
merged["CATG"]     = merged["CATG_C"].where(
    merged["CATG_C"].notna(), merged["CATG_P"]
)

# TDI: SASC ('C') wins when present; otherwise SASP ('P')
merged["TDI"]      = merged["TDI_C"].where(
    merged["TDI_C"].notna(), merged["TDI_P"]
)

# IF TDI='P' THEN LIMTBAL=PLIMBAL  (record existed only in previous period)
merged.loc[merged["TDI"] == "P", "LIMTBAL"] = merged.loc[
    merged["TDI"] == "P", "PLIMBAL"
]

merged["MOVEAMTS"] = merged["ACCBAL"] - merged["PACCBAL"]
merged["MOVEAMT"]  = merged["MOVEAMTS"].abs()

# IF MOVEAMT >= 1000000
merged = merged[merged["MOVEAMT"] >= 1_000_000].copy()

# Drop helper columns
merged.drop(columns=["TDI_P", "TDI_C", "CATG_P", "CATG_C"], inplace=True)

del sasc, sasp, sasc_pd, sasp_pd
gc.collect()
print(f"  Records with movement >= RM1M: {len(merged):,}")

# ============================================================================
# STEP 8: READ BRANCH FILE  (fixed-width flat file)
# INPUT @001 BANK $1.  @002 BRANCH 3.  @006 BRNAME $3.
# ============================================================================
print("\nStep 8: Reading branch flat file...")

branch_rows = []
with open(INPUT_BRANCH_FILE, "rb") as fh:
    for raw in fh:
        line = raw.rstrip(b"\r\n")
        if len(line) < 8:
            continue
        bank   = line[0:1].decode("latin1").strip()
        branch = int(line[1:4].decode("latin1").strip() or 0)
        brname = line[5:8].decode("latin1")
        branch_rows.append({"BRANCH": branch, "BANK": bank, "BRNAME": brname})

branch_df = pl.DataFrame(branch_rows)
print(f"  Branch rows: {len(branch_df):,}")

# ============================================================================
# STEP 9: MERGE WITH BRANCH  (MERGE BRANCH SASC(IN=A); BY BRANCH; IF A)
# Only keep rows that exist in SASC (the movement dataset).
# ============================================================================
print("\nStep 9: Merging with branch data...")

merged_pl = pl.from_pandas(merged).with_columns(
    pl.col("BRANCH").cast(pl.Int64)
)

branch_df = branch_df.with_columns(
    pl.col("BRANCH").cast(pl.Int64)
)

final = merged_pl.join(branch_df, on="BRANCH", how="left")

del merged, merged_pl, branch_df
gc.collect()

# ============================================================================
# STEP 10: MERGE WITH CISNM  (MERGE CISNM SASC(IN=A); BY ACCTNO; IF A)
# ============================================================================
print("\nStep 10: Merging with customer name data...")

final = final.join(cisnm, on="ACCTNO", how="left")

del cisnm
gc.collect()

# ============================================================================
# Build CATEGORY label
# IF CATG='OD' THEN CATEGORY='OVERDRAFT       '; ...
# IF CATG NE '  ';
# ============================================================================
catg_map = {
    "OD": "OVERDRAFT       ",
    "TL": "TERM LOAN       ",
    "HP": "HIRE PURCHASE   ",
    "RC": "REVOLVING CREDIT",
}

final = final.with_columns(
    pl.col("CATG").replace_strict(catg_map, default=None).alias("CATEGORY")
).filter(pl.col("CATG").is_not_null())

# PROC SORT; BY CATEGORY BRANCH ACCTNO;
final = final.sort(["CATEGORY", "BRANCH", "ACCTNO"])

print(f"  Final report rows: {len(final):,}")

# ============================================================================
# STEP 11: GENERATE REPORT  (ASA carriage control, LRECL=133)
# SAS FILE PRINT with HEADER= label implies ASA carriage control.
# '1' = new page, ' ' = single space, '0' = double space.
# ============================================================================
RECORD_LEN = 133


def _put(*items) -> str:
    """Build one 133-byte record. items = (logical @column, text); ASA byte is index 0."""
    buf = [" "] * RECORD_LEN
    for pos, text in items:
        for i, ch in enumerate(text):
            if pos + i < RECORD_LEN:
                buf[pos + i] = ch
    return "".join(buf)


def _fmt_comma(value, width: int, decimals: int = 0) -> str:
    """SAS COMMAw.d: round half away from zero, comma separators, right-justified."""
    if value is None or value != value:
        return ".".rjust(width)
    quantum = Decimal(1).scaleb(-decimals)
    dec = Decimal(repr(float(value))).quantize(quantum, rounding=ROUND_HALF_UP)
    if dec == 0:
        dec = abs(dec)
    return f"{dec:,.{decimals}f}".rjust(width)


def _build_header(category: str) -> list[str]:
    """SAS HEADER=NEWPAGE block (10 lines); '1' = ASA page eject."""
    return [
        _put((0, "1"), (2, "PUBLIC BANK BERHAD - RETAIL BANKING DIVISION")),
        _put((2, "REPORT TITLE : EIBDLN1M")),
        _put((2, f"DAILY MOVEMENT IN BANK'S LOANS/OD ACCOUNTS @ {RDATE}")),
        _put((2, "NET INCREASED/(DECREASED) OF RM1 MILLION & ABOVE PER CUSTOMER")),
        _put((2, "*")),
        _put((2, f"{category:<16s}"[:16])),
        _put((2, "-" * 131)),
        _put((2, "BRH  BRH")),
        _put((2, "CODE ABBR CUSTOMER NAME"),
             (54, "ACCOUNT NO.   APPROVE LIMIT  CURRENT BALANCE"),
             (103, "PREVIOUS BAL    NET (INC/DEC)")),
        _put((2, "-" * 131)),
    ]


def _build_detail(row: dict) -> str:
    return _put(
        (2,   f"{int(row['BRANCH'] or 0):03d}"),                   # Z3.
        (7,   (row.get("BRNAME") or "")[:3]),                      # $3.
        (12,  (row.get("CUSTNAME") or "")[:40]),                   # $40.
        (54,  f"{int(row['ACCTNO'] or 0):>10d}"),                  # 10.
        (66,  _fmt_comma(row.get("LIMTBAL"), 15, 0)),              # COMMA15.0
        (83,  _fmt_comma(row.get("ACCBAL"), 15, 2)),               # COMMA15.2
        (100, _fmt_comma(row.get("PACCBAL"), 15, 2)),              # COMMA15.2
        (117, _fmt_comma(row.get("MOVEAMTS"), 15, 2)),             # COMMA15.2
    )


print("\nStep 11: Generating report...")

output_lines: list[str] = []
current_cat = None
lines_on_page = 0

for row in final.iter_rows(named=True):
    category = row["CATEGORY"] or ""
    # IF FIRST.CATEGORY THEN PUT _PAGE_  /  page overflow -> new header
    if category != current_cat or lines_on_page >= PAGE_SIZE:
        header_block = _build_header(category)
        output_lines.extend(header_block)
        current_cat = category
        lines_on_page = len(header_block)
    output_lines.append(_build_detail(row))
    lines_on_page += 1

# ============================================================================
# WRITE OUTPUT
# ============================================================================
with open(OUTPUT_FILE, "w", encoding="latin1", newline="\n") as fh:
    for ln in output_lines:
        fh.write(ln + "\n")

print(f"\n  Output written : {OUTPUT_FILE}")
print(f"  Total lines    : {len(output_lines):,}")
print("\n  --- Report Preview ---")
for ln in output_lines:
    print(ln)

del final
gc.collect()

# ============================================================================
# FTP REPORT TO DATAWAREHOUSE SERVER  (commented out in the original JCL)
# ============================================================================
# cd TEXTFILE
# cd FIN
# PUT //SAP.PBB.LN1M.DAILY(+1)  LN1M%ODD.%OMM..TXT

# ============================================================================
# STEP 12: SFTP HOST DATASET TO DATA REPORT REPOSITORY SYSTEM (DRR)
# JCL: cd BBRS-BBR/LN1M ; PUT //SAP.PBB.LN1M.DAILY(+1) LN1M%ODD.%OMM..TXT
# ============================================================================
def sftp_upload_to_drr(local_path: Path, remote_name: str) -> None:
    sftp_id, sftp_pw, host_ip, _host_key = get_sftp_info(DRR_HOST_DESC)

    ssh = paramiko.SSHClient()
    # HOST_KEY pinning is not enabled (stored format unconfirmed) - same as EIWFRMCR.py
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    print(f"  Connecting to DRR host {host_ip} as {sftp_id} ...")
    ssh.connect(hostname=host_ip, username=sftp_id, password=sftp_pw)
    sftp = ssh.open_sftp()
    try:
        try:
            sftp.chdir(DRR_REMOTE_DIR)
        except IOError:
            sys.exit(f"Aborting: Remote DRR folder '{DRR_REMOTE_DIR}' not found")
        print(f"  SFTP upload: {local_path.name} -> {DRR_REMOTE_DIR}/{remote_name}")
        sftp.put(str(local_path), remote_name)
    finally:
        sftp.close()
        ssh.close()
    print("  DRR upload complete.")


print("\nUploading report to DRR via SFTP...")
sftp_upload_to_drr(OUTPUT_FILE, REMOTE_FILE_NAME)
