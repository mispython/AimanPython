#!/usr/bin/env python3
"""
Program  : EIBDTP50.py
Purpose  : Produce reports - Top 50 Depositor (Daily RM & FCY).
           Generates three reports:
             FD11TEXT  - Top 100 Largest FD/CA/SA Individual Customers
             FD12TEXT  - Top 100 Largest FD/CA/SA Corporate Customers
             FD2TEXT   - Group of Companies Under Top 100 Corp Depositors

Activated by EIBDTP5J.py
"""

import atexit
import gc
import re
import os
import sys
import tempfile
import pyreadstat
from datetime import date
from pathlib import Path

import duckdb
import pandas as pd
import paramiko
import numpy as np
import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pandas.io.sas.sas_constants import sas_date_formats, sas_datetime_formats

# Dependency: PBBDPFMT (shared format module, already converted separately).
# Only caprod_format() and saprod_format() are imported because the SAS body
# only contains PUT(PRODUCT,CAPROD.) and PUT(PRODUCT,SAPROD.) calls. FDPROD/
# FDDENOM etc. are NOT imported - no PUT(var,FDPROD.) call exists in this program.
from PBBDPFMT import caprod_format, saprod_format

# ============================================================================
# CONTROL FILE CONFIGURATION
# ============================================================================
CTL_BATCH_DTTM    = Path("/sasdata/dwh/control/ctl_dwh_batch_dttm.sas7bdat")
SFTP_CONTROL_FILE = Path("/sasdata/dwh/control/ctl_dwh_sftp_info.sas7bdat")
BATCH_SOURCE      = "DP"          # SOURCE_SYSTEM_CD used for the report date


def get_batch_date(source_system_cd: str) -> date:
    """Read BATCH_DTTM for the given SOURCE_SYSTEM_CD from the batch control file."""
    if not CTL_BATCH_DTTM.exists():
        raise FileNotFoundError(f"Batch date control file not found: {CTL_BATCH_DTTM}")

    ctl = pd.read_sas(CTL_BATCH_DTTM, format="sas7bdat", encoding="latin1")
    ctl.columns = [str(c).upper().strip() for c in ctl.columns]
    ctl["SOURCE_SYSTEM_CD"] = ctl["SOURCE_SYSTEM_CD"].astype(str).str.strip()

    hit = ctl.loc[ctl["SOURCE_SYSTEM_CD"] == source_system_cd, "BATCH_DTTM"]
    if hit.empty:
        raise ValueError(
            f"SOURCE_SYSTEM_CD '{source_system_cd}' not found in {CTL_BATCH_DTTM}"
        )
    return pd.Timestamp(hit.iloc[0]).date()


def get_sftp_info(host_desc: str):
    """Read one SFTP configuration row from the DWH SFTP control file."""
    if not SFTP_CONTROL_FILE.exists():
        raise FileNotFoundError(f"SFTP control file not found: {SFTP_CONTROL_FILE}")

    ctl = pd.read_sas(SFTP_CONTROL_FILE, format="sas7bdat", encoding="utf-8")
    ctl.columns = [str(c).upper().strip() for c in ctl.columns]

    required = {"HOST_DESC", "SFTP_ID", "SFTP_PW", "HOST_IP"}
    missing_columns = sorted(required.difference(ctl.columns))
    if missing_columns:
        raise RuntimeError(
            "SFTP control file is missing columns: " + ", ".join(missing_columns)
        )

    descriptions = ctl["HOST_DESC"].fillna("").astype(str).str.strip()
    rows = ctl[descriptions.eq(host_desc)]
    if len(rows) != 1:
        raise RuntimeError(
            f"Expected exactly one SFTP row for '{host_desc}'; found {len(rows)}"
        )

    row = rows.iloc[0]

    # SAS character values can contain fixed-width padding.
    clean = lambda value: "".join(str(value).split()) if pd.notna(value) else ""
    sftp_id  = clean(row["SFTP_ID"])
    sftp_pw  = clean(row["SFTP_PW"])
    host_ip  = clean(row["HOST_IP"])
    host_key = clean(row["HOST_KEY"]) if "HOST_KEY" in ctl.columns else ""

    empty_values = [
        name for name, value in (
            ("SFTP_ID", sftp_id), ("SFTP_PW", sftp_pw), ("HOST_IP", host_ip)
        ) if not value
    ]
    if empty_values:
        raise RuntimeError(
            f"SFTP row for '{host_desc}' has blank values: {', '.join(empty_values)}"
        )
    return sftp_id, sftp_pw, host_ip, host_key


# ============================================================================
# STEP 1: REPORT DATE  (DP batch date from ctl_dwh_batch_dttm.sas7bdat)
# CALL SYMPUT('REPTYEAR',PUT(REPTDATE,YEAR4.));
# CALL SYMPUT('RDATE',PUT(REPTDATE,DDMMYY8.));
# ============================================================================
print("Step 1: Deriving report date from batch control (DP)...")

reptdate = get_batch_date(BATCH_SOURCE)

RDATE    = reptdate.strftime("%d/%m/%y")   # DDMMYY8.
REPTYEAR = reptdate.strftime("%Y")         # YEAR4.
REPTYY   = reptdate.strftime("%y")         # 2-digit year (file name token)
REPTMON  = reptdate.strftime("%m")         # Z2.
REPTDAY  = reptdate.strftime("%d")         # Z2.

# SELECT(DAY(REPTDATE)); WHEN(8)->1 WHEN(15)->2 WHEN(22)->3 OTHERWISE->4
# (exact-day match, NOT a range test). NOWK is computed for fidelity but is
# not referenced anywhere else in the original SAS program body.
_day = reptdate.day
if _day == 8:
    NOWK = "1"
elif _day == 15:
    NOWK = "2"
elif _day == 22:
    NOWK = "3"
else:
    NOWK = "4"

print(f"  Report date : {RDATE}")
print(f"  REPTYEAR    : {REPTYEAR}  REPTMON: {REPTMON}  REPTDAY: {REPTDAY}  NOWK: {NOWK}")

# ============================================================================
# PATH CONFIGURATION
# ============================================================================
# Production Path
INPUT_DEPOSIT_DIR   = Path("/sas/deposit/dwh/integration")
CURRENT_FILE        = INPUT_DEPOSIT_DIR / f"intg_dp_acct_current_d{REPTDAY}.sas7bdat"
FD_FILE             = INPUT_DEPOSIT_DIR / f"intg_dp_acct_fd_d{REPTDAY}.sas7bdat"
SAVING_FILE         = INPUT_DEPOSIT_DIR / f"intg_dp_acct_saving_d{REPTDAY}.sas7bdat"

# CISDP DD DSN=SAP.PBB.CISBEXT.DP / CISFD DD DSN=SAP.PBB.CRM.CISBEXT
# CISFD is the combination of the SA and FD CIS extracts.
CIS_DIR             = Path("/dwh/rsd_cis")
INPUT_CISDP_FILE    = CIS_DIR / f"cisr1ca{REPTYY}{REPTMON}{REPTDAY}.sas7bdat"
INPUT_CISFD_SA_FILE = CIS_DIR / f"cisr1sa{REPTYY}{REPTMON}{REPTDAY}.sas7bdat"
INPUT_CISFD_FD_FILE = CIS_DIR / f"cisr1fd{REPTYY}{REPTMON}{REPTDAY}.sas7bdat"

# LIST DD -> fixed filenames, no date component
INPUT_LIST_DIR      = Path("/host_pq/mis/input/lcr/listdata")
INPUT_MNI_LIST_FILE = INPUT_LIST_DIR / "cof_mni_depositor_list.sas7bdat"
INPUT_TOPDEP_FILE   = INPUT_LIST_DIR / "keep_top_dep_excl_pbb.sas7bdat"

# Temporary parquet area (created in Step 3, removed at the end of the program).
# None = system temp; set a path if the default temp area is too small.
TEMP_DIR = None

# Output directory
OUTPUT_DIR = Path("/host_pq/mis/output/report/EIBDTP5J")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUT_FD11 = OUTPUT_DIR / f"INDVTP50@{REPTDAY}{REPTMON}{REPTYY}.txt"       # FD11TEXT (Individual)
OUTPUT_FD12 = OUTPUT_DIR / f"CORPTP50@{REPTDAY}{REPTMON}{REPTYY}.txt"       # FD12TEXT (Corporate)
OUTPUT_FD2  = OUTPUT_DIR / f"SUBSTP50@{REPTDAY}{REPTMON}{REPTYY}.txt"       # FD2TEXT  (Subsidiaries)

# ============================================================================
# SFTP CONFIGURATION (DRR - Data Report Repository System)
# HOST_DESC value that identifies the DRR entry in ctl_dwh_sftp_info.sas7bdat.
# (remote folder, local file) in the same order as the active JCL RUNSFTP step.
# ============================================================================
DRR_HOST_DESC = "Data Report Repository (DRR)"
DRR_UPLOADS = [
    ("FD-BNM REPORTING/PBB/TOP DEPOSITORS",                         OUTPUT_FD11),
    ("/FD-BNM REPORTING/PBB/TOP DEPOSITORS/CORP DEPOSITORS",        OUTPUT_FD12),
    ("/FD-BNM REPORTING/PBB/TOP DEPOSITORS/RETAIL DEPOSITORS",      OUTPUT_FD2),
    ("/CPSD/CORPTP50",                                              OUTPUT_FD12),
]


# # Testing Path
# BASE_DIR = Path("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS")

# # DEPOSIT DD -> dpd_ca / dpd_fd / dpd_sa (dated filenames, latest per run)
# INPUT_DEPOSIT_DIR = BASE_DIR / "input" / "prod" / "deposit_d"

# # CISDP DD / CISFD DD -> fixed filenames, no date component
# INPUT_CIS_DIR    = Path("/stgsrcsys/host/uat/AII/EIBDARTB")
# INPUT_CISDP_FILE = INPUT_CIS_DIR / "CISDP" / "CISDP_deposit.sas7bdat"
# INPUT_CISFD_FILE = INPUT_CIS_DIR / "CISFD" / "CISFD_deposit.sas7bdat"

# # LIST DD -> fixed filenames, no date component
# INPUT_LIST_DIR      = Path("/stgsrcsys/host/uat/AII/EIBDTP50")
# INPUT_MNI_LIST_FILE = INPUT_LIST_DIR / "cof_mni_depositor_list.sas7bdat" 
# INPUT_TOPDEP_FILE   = INPUT_LIST_DIR / "keep_top_dep_excl_pbb.sas7bdat" 

# # Parquet cache directory
# CACHE_DIR = BASE_DIR / "input" / "cache" / "EIBDTP50"

# # Output directory (fixed filenames -- see note above re: GDG generations)
# OUTPUT_DIR = BASE_DIR / "output" / "EIBDTP5J"

# OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
# CACHE_DIR.mkdir(parents=True, exist_ok=True)

# OUTPUT_FD11 = build_output_file(OUTPUT_DIR, "INDVTP50", date_format="ddmmyy").with_suffix(".txt")   # FD11TEXT (Individual)
# OUTPUT_FD12 = build_output_file(OUTPUT_DIR, "CORPTP50", date_format="ddmmyy").with_suffix(".txt")   # FD12TEXT (Corporate)
# OUTPUT_FD2  = build_output_file(OUTPUT_DIR, "SUBSTP50", date_format="ddmmyy").with_suffix(".txt")   # FD2TEXT  (Subsidiaries)

# ============================================================================
# REPORT PAGE CONFIGURATION
# ============================================================================
# JCL DCB=(RECFM=FB,LRECL=133,BLKSIZE=0) -- RECFM is FB, NOT FBA, therefore
# there is NO ASA carriage-control byte reserved in column 1. Page breaks are
# emitted as a literal form-feed character on its own line instead.
PAGE_SIZE    = 60
LRECL        = 133

# ============================================================================
# HELPER: STREAM .sas7bdat -> TEMPORARY PARQUET  (memory-efficient, once per input)
# ============================================================================
# ============================================================================
# FAST .sas7bdat -> PARQUET (pyreadstat, column pruning)
# ============================================================================
PRUNED_CHUNK_ROWS = 2_000_000      # when only selected columns are read
FULL_CHUNK_ROWS   = 500_000        # when all columns are read (memory limit)
SAS_EPOCH_OFFSET  = 315_619_200    # seconds between 1960-01-01 and 1970-01-01


def _arrow_type(sas_format, readstat_type: str) -> pa.DataType:
    """Arrow type for one SAS column, following pd.read_sas date handling."""
    if readstat_type == "string":
        return pa.string()
    name = re.sub(r"\d*\.?\d*$", "", str(sas_format).upper())
    if name in sas_date_formats:
        return pa.timestamp("s")
    if name in sas_datetime_formats:
        return pa.timestamp("us")
    return pa.float64()


def _to_arrow(series, dtype: pa.DataType):
    """Convert one pyreadstat column; blank text and SAS missing become null."""
    if pa.types.is_string(dtype):
        arr = pa.array(series, type=dtype, from_pandas=True)
        return pc.if_else(pc.equal(arr, ""), pa.scalar(None, dtype), arr)

    values = series.to_numpy(dtype="float64", na_value=np.nan)
    if pa.types.is_float64(dtype):
        return pa.array(values, type=dtype, from_pandas=True)

    mask = np.isnan(values)
    filled = np.where(mask, 0.0, values)
    if dtype.unit == "s":      # SAS date (days)
        ints = filled.astype("int64") * 86_400 - SAS_EPOCH_OFFSET
    else:                      # SAS datetime (seconds)
        ints = np.round((filled - SAS_EPOCH_OFFSET) * 1_000_000).astype("int64")
    return pa.array(ints, type=dtype, mask=mask)


def sas_to_parquet(sas_path: Path, parquet_path: Path, tag: str,
                   required=None, optional=()) -> None:
    """
    Stream a .sas7bdat into Parquet.
    required=None reads all columns. Otherwise only 'required' plus any
    'optional' columns that exist are read (output names in upper case).
    """
    if not sas_path.exists():
        raise FileNotFoundError(f"[{tag}] Input file not found: {sas_path}")

    _, meta = pyreadstat.read_sas7bdat(
        str(sas_path), metadataonly=True, encoding="latin1"
    )
    actual = {c.upper(): c for c in meta.column_names}

    if required is None:
        wanted = names = list(meta.column_names)
        chunk_rows = FULL_CHUNK_ROWS
    else:
        missing = [c for c in required if c not in actual]
        if missing:
            raise KeyError(f"[{tag}] {sas_path.name} is missing columns: {missing}")
        names = [c for c in [*required, *optional] if c in actual]
        wanted = [actual[c] for c in names]
        chunk_rows = PRUNED_CHUNK_ROWS

    schema = pa.schema([
        (name, _arrow_type(meta.original_variable_types.get(col),
                           meta.readstat_variable_types[col]))
        for name, col in zip(names, wanted)
    ])

    print(f"  [{tag}] Converting {sas_path.name} "
          f"({len(wanted)} of {len(meta.column_names)} columns) ...")
    total = 0
    with pq.ParquetWriter(parquet_path, schema, compression="snappy") as writer:
        for chunk, _meta in pyreadstat.read_file_in_chunks(
            pyreadstat.read_sas7bdat,
            str(sas_path),
            chunksize=chunk_rows,
            usecols=wanted,
            encoding="latin1",
            disable_datetime_conversion=True,
        ):
            arrays = [_to_arrow(chunk[col], field.type)
                      for col, field in zip(wanted, schema)]
            writer.write_table(pa.Table.from_arrays(arrays, schema=schema))
            total += len(chunk)
            del chunk, arrays
            gc.collect()

    if total == 0:
        raise ValueError(f"[{tag}] No rows read from {sas_path}")
    print(f"  [{tag}] Done - {total:,} rows.")


# ============================================================================
# STEP 3: CONVERT ALL SAS FILES TO TEMPORARY PARQUET (ONCE EACH)
# The temporary folder is removed at the very end of the program (and also on
# an abnormal exit via atexit), so no parquet is kept after the run.
# ============================================================================
print("\nStep 3: Converting SAS files to temporary Parquet...")

TMP_DIR_OBJ = tempfile.TemporaryDirectory(dir=TEMP_DIR)
atexit.register(TMP_DIR_OBJ.cleanup)
TMP_PATH = Path(TMP_DIR_OBJ.name)

PARQUET_REGISTRY: dict = {}

# Columns used by the program. Optional ones are read only if the file has them
# (_merge_with_cis treats same-named account and CIS columns specially).
ACCT_REQUIRED = ["ACCTNO", "NAME", "CURBAL", "CUSTCODE", "PURPOSE", "ENTITY_CD"]
ACCT_OPTIONAL = ["PRODUCT", "BRANCH", "CUSTNO", "CUSTNAME", "ICNO",
                 "NEWIC", "OLDIC", "INDORG"]
CIS_REQUIRED  = ["CUSTNO", "ACCTNO", "CUSTNAME", "NEWIC", "OLDIC",
                 "INDORG", "SECCUST"]
MNI_REQUIRED  = ["DEPID", "DEPGRP", "CUSTNO", "BUSSREG"]
TOP_REQUIRED  = ["CUSTNO"]


def to_parquet_once(tag: str, sas_path: Path, required: list, optional=()) -> Path:
    """Return the temp parquet for *tag*, converting the SAS file only the first time."""
    if tag not in PARQUET_REGISTRY:
        parquet_path = TMP_PATH / f"{tag.lower()}.parquet"
        sas_to_parquet(sas_path, parquet_path, tag, required, optional)
        PARQUET_REGISTRY[tag] = parquet_path
    return PARQUET_REGISTRY[tag]


CA_CACHE       = to_parquet_once("CA",       CURRENT_FILE,        ACCT_REQUIRED, ACCT_OPTIONAL)
FD_CACHE       = to_parquet_once("FD",       FD_FILE,             ACCT_REQUIRED, ACCT_OPTIONAL)
SA_CACHE       = to_parquet_once("SA",       SAVING_FILE,         ACCT_REQUIRED, ACCT_OPTIONAL)
CISDP_CACHE    = to_parquet_once("CISDP",    INPUT_CISDP_FILE,    CIS_REQUIRED)
CISFD_SA_CACHE = to_parquet_once("CISFD_SA", INPUT_CISFD_SA_FILE, CIS_REQUIRED)
CISFD_FD_CACHE = to_parquet_once("CISFD_FD", INPUT_CISFD_FD_FILE, CIS_REQUIRED)
MNILIST_CACHE  = to_parquet_once("MNILIST",  INPUT_MNI_LIST_FILE, MNI_REQUIRED)
TOPDEP_CACHE   = to_parquet_once("TOPDEP",   INPUT_TOPDEP_FILE,   TOP_REQUIRED)

# ============================================================================
# STEP 4: BUILD CISCA / CISFD  (customer master lookups)
# DATA CISCA(KEEP=CUSTNO ACCTNO CUSTNAME ICNO NEWIC OLDIC INDORG);
#    SET CISDP.DEPOSIT; IF SECCUST='901';
#    IF (3000000000<=ACCTNO<=3999999999);
#    IF NEWIC NE '' THEN ICNO=NEWIC; ELSE ICNO=CUSTNO;
# DATA CISFD(...): SET CISFD.DEPOSIT; IF SECCUST='901';
#    IF (1000000000<=ACCTNO<=1999999999) OR (7000000000<=ACCTNO<=7999999999)
#       OR (4000000000<=ACCTNO<=6999999999);
# ============================================================================
print("\nStep 4: Building CISCA / CISFD customer lookups...")

con = duckdb.connect(database=":memory:")

cisca = con.execute(f"""
    SELECT
        CAST(CUSTNO   AS BIGINT)  AS CUSTNO,
        CAST(ACCTNO   AS BIGINT)  AS ACCTNO,
        CAST(CUSTNAME AS VARCHAR) AS CUSTNAME,
        CASE
            WHEN NEWIC IS NOT NULL AND TRIM(CAST(NEWIC AS VARCHAR)) <> ''
                THEN TRIM(CAST(NEWIC AS VARCHAR))
            ELSE CAST(CUSTNO AS VARCHAR)
        END AS ICNO,
        CAST(NEWIC  AS VARCHAR) AS NEWIC,
        CAST(OLDIC  AS VARCHAR) AS OLDIC,
        CAST(INDORG AS VARCHAR) AS INDORG
    FROM read_parquet('{CISDP_CACHE}')
    WHERE SECCUST = '901'
      AND CAST(ACCTNO AS BIGINT) BETWEEN 3000000000 AND 3999999999
""").pl()

cisfd = con.execute(f"""
    SELECT
        CAST(CUSTNO   AS BIGINT)  AS CUSTNO,
        CAST(ACCTNO   AS BIGINT)  AS ACCTNO,
        CAST(CUSTNAME AS VARCHAR) AS CUSTNAME,
        CASE
            WHEN NEWIC IS NOT NULL AND TRIM(CAST(NEWIC AS VARCHAR)) <> ''
                THEN TRIM(CAST(NEWIC AS VARCHAR))
            ELSE CAST(CUSTNO AS VARCHAR)
        END AS ICNO,
        CAST(NEWIC  AS VARCHAR) AS NEWIC,
        CAST(OLDIC  AS VARCHAR) AS OLDIC,
        CAST(INDORG AS VARCHAR) AS INDORG
    FROM (
        SELECT CUSTNO, ACCTNO, CUSTNAME, NEWIC, OLDIC, INDORG, SECCUST
        FROM read_parquet('{CISFD_SA_CACHE}')
        UNION ALL
        SELECT CUSTNO, ACCTNO, CUSTNAME, NEWIC, OLDIC, INDORG, SECCUST
        FROM read_parquet('{CISFD_FD_CACHE}')
    )
    WHERE SECCUST = '901'
      AND (
            CAST(ACCTNO AS BIGINT) BETWEEN 1000000000 AND 1999999999
         OR CAST(ACCTNO AS BIGINT) BETWEEN 7000000000 AND 7999999999
         OR CAST(ACCTNO AS BIGINT) BETWEEN 4000000000 AND 6999999999
      )
""").pl()

con.close()
gc.collect()
print(f"  CISCA rows: {len(cisca):,}   CISFD rows: {len(cisfd):,}")

# ============================================================================
# STEP 5: BUILD CA / FD / SA  (account-level datasets, filtered)
# DATA CA;  SET DEPOSIT.CURRENT; PRODCD=PUT(PRODUCT,CAPROD.);
#           IF CURBAL>0 AND PRODCD NE 'N';
# DATA FD;  SET DEPOSIT.FD;      IF CURBAL>0;
# DATA SA;  SET DEPOSIT.SAVING;  PRODCD=PUT(PRODUCT,SAPROD.);
#           IF CURBAL>0 AND PRODCD NE 'N';
# ============================================================================
print("\nStep 5: Building CA / FD / SA datasets (product format + filter)...")

# MNITB inputs are PBB only: exclude PIBB rows (null ENTITY_CD is kept, as SAS missing NE 'PIBB').
PBB_ENTITY_FILTER = "TRIM(COALESCE(CAST(ENTITY_CD AS VARCHAR), '')) <> 'PIBB'"

con = duckdb.connect(database=":memory:")
ca_raw = con.execute(f"""
    SELECT * FROM read_parquet('{CA_CACHE}')
    WHERE CAST(CURBAL AS DOUBLE) > 0 AND {PBB_ENTITY_FILTER}
""").pl()
fd_raw = con.execute(f"""
    SELECT * FROM read_parquet('{FD_CACHE}')
    WHERE CAST(CURBAL AS DOUBLE) > 0 AND {PBB_ENTITY_FILTER}
""").pl()
sa_raw = con.execute(f"""
    SELECT * FROM read_parquet('{SA_CACHE}')
    WHERE CAST(CURBAL AS DOUBLE) > 0 AND {PBB_ENTITY_FILTER}
""").pl()
con.close()
gc.collect()

def _add_prodcd(df: pl.DataFrame, fmt) -> pl.DataFrame:
    """PRODCD=PUT(PRODUCT,fmt.) then keep PRODCD NE 'N'."""
    products = df["PRODUCT"].cast(pl.Int64).drop_nulls().unique().to_list()
    mapping = {p: fmt(p) for p in products}
    return df.with_columns(
        pl.col("PRODUCT").cast(pl.Int64)
        .replace_strict(mapping, default=None, return_dtype=pl.Utf8)
        .alias("PRODCD")
    ).filter(pl.col("PRODCD") != "N")


ca = _add_prodcd(ca_raw, caprod_format)
sa = _add_prodcd(sa_raw, saprod_format)

fd = fd_raw

del ca_raw, fd_raw, sa_raw
gc.collect()
print(f"  CA rows: {len(ca):,}   FD rows: {len(fd):,}   SA rows: {len(sa):,}")

# print("\nCA Parquet columns:", pl.read_parquet(CA_CACHE).columns)
# print("\nFD Parquet columns:", pl.read_parquet(FD_CACHE).columns)
# print("\nSA Parquet columns:", pl.read_parquet(SA_CACHE).columns)

# ============================================================================
# STEP 6: MERGE CA/FD WITH CISCA, SA WITH CISFD
# PROC SORT DATA=CISCA; BY ACCTNO;  PROC SORT DATA=CA; BY ACCTNO;
# DATA CA; MERGE CA(IN=A) CISCA; BY ACCTNO;
#    IF CUSTNAME='   ' THEN CUSTNAME=NAME;  IF A;
# (Analogous logic for FD/SA with CISFD.)
# ============================================================================
print("\nStep 6: Merging account data with customer lookups...")

def _merge_with_cis(acct_df: pl.DataFrame, cis_df: pl.DataFrame, cis_wins: bool) -> pl.DataFrame:
    """
    SAS: MERGE acct(IN=A) cis; BY ACCTNO;  IF CUSTNAME='   ' THEN CUSTNAME=NAME;  IF A;

    cis_wins=True  (CA) : MERGE CA(IN=A) CISCA    -> CIS value overwrites a same-named account
                          column on matched rows; unmatched rows keep the account value.
    cis_wins=False (FD/SA): MERGE CISFD FD(IN=A)  -> account value is kept for same-named columns;
                          CIS only supplies columns the account file does not have.
    """
    cis_cols = [c for c in cis_df.columns if c != "ACCTNO"]
    common   = [c for c in cis_cols if c in acct_df.columns]

    cis_r = (
        cis_df.select(["ACCTNO"] + cis_cols)
        .with_columns(
            pl.col("ACCTNO").cast(acct_df.schema["ACCTNO"]),
            pl.lit(True).alias("_IN_CIS"),
        )
        .rename({c: f"{c}__CIS" for c in common})
    )

    merged = acct_df.join(cis_r, on="ACCTNO", how="left")

    for c in common:
        if cis_wins:
            merged = merged.with_columns(
                pl.when(pl.col("_IN_CIS"))
                  .then(pl.col(f"{c}__CIS").cast(acct_df.schema[c], strict=False))
                  .otherwise(pl.col(c))
                  .alias(c)
            )
        merged = merged.drop(f"{c}__CIS")
    merged = merged.drop("_IN_CIS")

    # IF CUSTNAME='   ' THEN CUSTNAME=NAME;
    merged = merged.with_columns(
        pl.when(pl.col("CUSTNAME").is_null() | (pl.col("CUSTNAME").str.strip_chars() == ""))
          .then(pl.col("NAME"))
          .otherwise(pl.col("CUSTNAME"))
          .alias("CUSTNAME")
    )
    return merged

ca = _merge_with_cis(ca, cisca, cis_wins=True)
fd = _merge_with_cis(fd, cisfd, cis_wins=False)
sa = _merge_with_cis(sa, cisfd, cis_wins=False)

print(f"  CA merged rows: {len(ca):,}   FD merged rows: {len(fd):,}   SA merged rows: {len(sa):,}")

# print("CA columns after merge:", ca.columns)
# print("FD columns after merge:", fd.columns)
# print("SA columns after merge:", sa.columns)

# ============================================================================
# STEP 7: SPLIT INTO IND / ORG  (CUSTCODE / PURPOSE / INDORG rules)
# DATA xxIND xxORG; SET xx;
#    xxBAL = CURBAL;
#    IF CUSTCODE IN (77,78,95,96) THEN OUTPUT xxIND;
#    ELSE DO;
#       IF PURPOSE='2' THEN DELETE;
#       IF INDORG='O' THEN OUTPUT xxORG;
#    END;
# DATA xxIND; SET xxIND; IF PURPOSE='2' THEN DO; ICNO='JOINT'; CUSTNAME=NAME; END;
# PROC SORT DATA=xxIND OUT=xxIND NODUPKEY; BY ACCTNO ICNO CUSTNAME;
# ============================================================================
print("\nStep 7: Splitting CA/FD/SA into IND / ORG branches...")

def _split_ind_org(df: pl.DataFrame, bal_col: str) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Replicate the CUSTCODE/PURPOSE/INDORG OUTPUT branching + JOINT relabel."""
    df = df.with_columns(pl.col("CURBAL").alias(bal_col))

    custcode_set = [77, 78, 95, 96]
    is_special_custcode = pl.col("CUSTCODE").cast(pl.Int64, strict=False).is_in(custcode_set)

    ind_df = df.filter(is_special_custcode)
    remainder = df.filter(~is_special_custcode)

    # ELSE DO: IF PURPOSE='2' THEN DELETE;  (drop before INDORG check)
    remainder = remainder.filter(pl.col("PURPOSE") != "2")
    # remainder = remainder.filter(pl.col("PURPOSE").fill_null("") != "2")
    org_df = remainder.filter(pl.col("INDORG") == "O")

    # DATA xxIND; SET xxIND; IF PURPOSE='2' THEN DO ICNO='JOINT'; CUSTNAME=NAME; END;
    ind_df = ind_df.with_columns([
        pl.when(pl.col("PURPOSE") == "2").then(pl.lit("JOINT")).otherwise(pl.col("ICNO")).alias("ICNO"),
        pl.when(pl.col("PURPOSE") == "2").then(pl.col("NAME")).otherwise(pl.col("CUSTNAME")).alias("CUSTNAME"),
    ])

    # PROC SORT NODUPKEY BY ACCTNO ICNO CUSTNAME
    ind_df = ind_df.sort(["ACCTNO", "ICNO", "CUSTNAME"]).unique(
        subset=["ACCTNO", "ICNO", "CUSTNAME"], keep="first"
    )

    return ind_df, org_df

caind, caorg = _split_ind_org(ca, "CABAL")
fdind, fdorg = _split_ind_org(fd, "FDBAL")
said, saorg  = _split_ind_org(sa, "SABAL")
# (variable named 'said' to avoid clashing with builtin-ish 'saind'; kept
#  distinct from function name only, logically this IS SAIND)
saind = said

del ca, fd, sa
gc.collect()

print(f"  CAIND:{len(caind):,} CAORG:{len(caorg):,}  "
      f"FDIND:{len(fdind):,} FDORG:{len(fdorg):,}  "
      f"SAIND:{len(saind):,} SAORG:{len(saorg):,}")

# ============================================================================
# REPORT HELPERS
# ============================================================================
def _fmt_comma(value, width: int, decimals: int = 2) -> str:
    """Format number with comma separators, right-justified to *width*."""
    if value is None:
        return " " * width
    try:
        v = float(value)
    except (TypeError, ValueError):
        return " " * width
    s = f"{v:,.{decimals}f}"
    return s.rjust(width)


class _PageWriter:
    """Accumulates report lines with PAGE_SIZE-line pagination.

    RECFM=FB (no trailing 'A') -> no ASA carriage-control byte is reserved.
    A literal form-feed character on its own line marks a new page instead.
    """

    def __init__(self, header_fn):
        self.header_fn = header_fn
        self.lines: list[str] = []
        self.lines_on_page = 0
        self.first_page = True

    def new_page(self, *header_args, header_fn=None):
        """Start a new page. Optionally override the header function."""
        if not self.first_page:
            self.lines.append("\f")
        self.first_page = False

        # Use provided header_fn if given, otherwise use the default
        fn = header_fn if header_fn is not None else self.header_fn
        header_lines = fn(*header_args)
        self.lines.extend(header_lines)
        self.lines_on_page = len(header_lines)

    def add_line(self, line: str):
        if self.lines_on_page >= PAGE_SIZE:
            self.lines.append("\f")
            self.lines_on_page = 0
        self.lines.append(line)
        self.lines_on_page += 1

    def write(self, path: Path):
        with open(path, "w", encoding="latin1") as fh:
            for ln in self.lines:
                fh.write(ln.ljust(LRECL if ln != "\f" else 1) + "\n")


def _summary_header(title2: str) -> list[str]:
    return [
        "PUBLIC BANK BERHAD      PROGRAM-ID: EIBDTP50",
        title2 + f" {RDATE}",
        "-" * 133,
        "Obs   DEPOSITOR                                     TOTAL BALANCE        FD BALANCE        CA BALANCE        SA BALANCE",
        "-" * 133,
    ]


def _detail_header(title2: str) -> list[str]:
    return [
        "PUBLIC BANK BERHAD      PROGRAM-ID: EIBDTP50",
        title2 + f" {RDATE}",
        "-" * 133,
        "Obs   BRANCH              CUST                                                                                   CURRENT",
        "      CODE        MNI NO  CD    DEPOSITOR                           CIS NO        NEW IC        OLD IC           BALANCE   PRODUCT",
        "-" * 133,
    ]


def _subs_header(title3: str) -> list[str]:
    return [
        "PUBLIC BANK BERHAD      PROGRAM-ID: EIBDTOP5",
        f"GROUP OF COMPANIES UNDER TOP 100 CORP DEPOSITORS @ {RDATE}",
        f"***** {title3} *****",
        "-" * LRECL,
        f"{'BRH':<7}{'MNI NO':>12}{'DEPOSITOR':<30}{'CIS NO':>12}{'CUSTCD':>8}"
        f"{'CURRENT BALANCE':>18}{'PRODUCT':>8}",
        "-" * LRECL,
    ]

# ============================================================================
# STEP 8: %MACRO PRNREC  (Top 100 summary + detail, run for IND and ORG)
# PROC SUMMARY BY ICNO CUSTNAME VAR CURBAL FDBAL CABAL SABAL SUM=;
# PROC SORT DESCENDING CURBAL; OBS=100;
# PROC PRINT DATA2 (summary Top 100); then join back to DATA1 -> PROC PRINT
# DATA3 BY ICNO CUSTNAME SUM CURBAL;
# ============================================================================
def _run_prnrec(fdind_df, caind_df, saind_df, title2_summary, title2_detail, output_path: Path):

    # Column start positions (0 - based)
    COL_OBS    = 0
    COL_BRANCH = 6
    COL_ACCTNO = 12
    COL_CUSTCD = 24
    COL_NAME   = 32
    COL_CUSTNO = 62
    COL_NEWIC  = 74
    COL_OLDIC  = 88
    COL_BAL    = 102
    COL_PROD   = 120
    grand_total = 0.0

    print(f"\n  Generating {output_path.name} ...")

    # ---- Use Pandas to concat ----
    fdind_pd = fdind_df.to_pandas()
    caind_pd = caind_df.to_pandas()
    saind_pd = saind_df.to_pandas()
    data1_pd = pd.concat([fdind_pd, caind_pd, saind_pd], ignore_index=True)
    data1 = pl.from_pandas(data1_pd)

    data1 = data1.with_columns(
        pl.when((pl.col("ICNO").is_null()) | (pl.col("ICNO").str.strip_chars() == ""))
        .then(pl.lit("XX"))
        .otherwise(pl.col("ICNO"))
        .alias("ICNO")
    )

    for col in ("CURBAL", "FDBAL", "CABAL", "SABAL"):
        if col not in data1.columns:
            data1 = data1.with_columns(pl.lit(0.0).alias(col))
        else:
            data1 = data1.with_columns(pl.col(col).fill_null(0.0))

    # PROC SUMMARY BY ICNO CUSTNAME; VAR CURBAL FDBAL CABAL SABAL; SUM=;
    data2 = (
        data1.filter(pl.col("ICNO").is_not_null())
        .group_by(["ICNO", "CUSTNAME"])
        .agg([
            pl.col("CURBAL").sum().alias("CURBAL"),
            pl.col("FDBAL").sum().alias("FDBAL"),
            pl.col("CABAL").sum().alias("CABAL"),
            pl.col("SABAL").sum().alias("SABAL"),
        ])
    )

    # PROC SORT DESCENDING CURBAL; DATA2(OBS=100);
    data2 = data2.sort("CURBAL", descending=True).head(100)

    # ---- Print Top 100 summary ----
    writer = _PageWriter(_summary_header)
    writer.new_page(title2_summary)
    for idx, row in enumerate(data2.iter_rows(named=True), start=1):
        line = (
            f"{idx:>6}"
            f"{str(row.get('CUSTNAME') or '')[:40]:<40}"
            f"{_fmt_comma(row.get('CURBAL'), 18)}"
            f"{_fmt_comma(row.get('FDBAL'), 18)}"
            f"{_fmt_comma(row.get('CABAL'), 18)}"
            f"{_fmt_comma(row.get('SABAL'), 18)}"
        )
        writer.add_line(line)

    # ---- DATA3 = MERGE DATA1(IN=A) DATA2(IN=B); BY ICNO CUSTNAME; IF A AND B; ----
    top_keys = data2.select(["ICNO", "CUSTNAME"])
    data3 = data1.join(top_keys, on=["ICNO", "CUSTNAME"], how="inner")
    data3 = data3.sort(["ICNO", "CUSTNAME"])

    writer.new_page(title2_detail, header_fn=_detail_header)
    obs_counter = 1
    current_group = None
    group_sum = 0.0
    grand_total = 0.0   # already defined above; keep it

    for row in data3.iter_rows(named=True):
        group_key = (row.get("ICNO"), row.get("CUSTNAME"))

        # If we've moved to a new group, print subtotals for the previous group
        if current_group is not None and group_key != current_group:
            # Dashed separator
            dash_under_name = "--------"
            dash_under_bal  = "----------------"
            writer.add_line(
                " " * COL_NAME + dash_under_name +
                " " * (COL_BAL - (COL_NAME + len(dash_under_name))) +
                dash_under_bal
            )
            total_str = _fmt_comma(group_sum, 18)
            writer.add_line(
                " " * COL_NAME + f"{'CUSTNAME':<30}" +
                " " * (COL_BAL - COL_NAME - 30) + total_str
            )
            writer.add_line(
                " " * COL_NAME + f"{'    ICNO':<30}" +
                " " * (COL_BAL - COL_NAME - 30) + total_str
            )
            group_sum = 0.0

        current_group = group_key

        # Build the detail line with Obs
        branch_str = f"{int(row.get('BRANCH') or 0):>6}"
        acctno_str = f"{int(row.get('ACCTNO') or 0):>12}"
        custcode_str = f"{int(row.get('CUSTCODE') or 0):>7}" if row.get('CUSTCODE') is not None else " " * 8
        custname_str = f"{str(row.get('CUSTNAME') or '')[:30]:<30}"
        custno_str = f"{int(row.get('CUSTNO') or 0):>12}" if row.get('CUSTNO') is not None else " " * 12
        newic_str = f"{str(row.get('NEWIC') or '')[:14]:>14}"
        oldic_str = f"{str(row.get('OLDIC') or '')[:14]:>14}"
        curbal_str = _fmt_comma(row.get('CURBAL'), 18)
        product_str = f"{str(row.get('PRODUCT') or '')[:8]:>8}"

        line = (
            f"{obs_counter:>3}   "
            f"{branch_str}"
            f"{acctno_str}"
            f"{custcode_str} "
            f"{custname_str}"
            f"{custno_str}"
            f"{newic_str}"
            f"{oldic_str}"
            f"{curbal_str}"
            f"  {product_str}"
        )
        writer.add_line(line)
        obs_counter += 1
        group_sum += float(row.get("CURBAL") or 0.0)
        grand_total += float(row.get("CURBAL") or 0.0)   # <-- ADD THIS

    # After the loop, print subtotals for the last group (if any)
    if current_group is not None:
        dash_under_name = "--------"
        dash_under_bal  = "----------------"
        writer.add_line(
            " " * COL_NAME + dash_under_name +
            " " * (COL_BAL - (COL_NAME + len(dash_under_name))) +
            dash_under_bal
        )
        total_str = _fmt_comma(group_sum, 18)
        writer.add_line(
            " " * COL_NAME + f"{'CUSTNAME':<30}" +
            " " * (COL_BAL - COL_NAME - 30) + total_str
        )
        writer.add_line(
            " " * COL_NAME + f"{'    ICNO':<30}" +
            " " * (COL_BAL - COL_NAME - 30) + total_str
        )

    # Grand total line
    if current_group is not None:
        total_str = _fmt_comma(grand_total, 18)
        writer.add_line(" " * COL_BAL + "================")  # 16 equals
        writer.add_line(
            " " * (COL_BAL - 4) + "TOTAL" +
            " " * (COL_BAL - (COL_BAL - 4) - 4) + total_str
        )

    writer.write(output_path)
    print(f"  Output written : {output_path}  ({len(writer.lines):,} lines)")
    return data1, data3

# ============================================================================
# STEP 9: FD11TEXT / FD12TEXT  (Individual / Corporate customers)
# ============================================================================
print("\nStep 9: Generating FD11TEXT (Individual) and FD12TEXT (Corporate)...")

data1_ind, data3_ind = _run_prnrec(
    fdind, caind, saind,
    "TOP 100 LARGEST FD/CA/SA INDIVIDUAL CUSTOMERS AS AT",
    "TOP 100 LARGEST FD/CA/SA INDIVIDUAL CUSTOMERS AS AT",
    OUTPUT_FD11,
)

data1_org, data3_org = _run_prnrec(
    fdorg, caorg, saorg,
    "TOP 100 LARGEST FD/CA/SA CORPORATE CUSTOMERS AS AT",
    "TOP 100 LARGEST FD/CA/SA CORPORATE CUSTOMERS AS AT",
    OUTPUT_FD12,
)

# ============================================================================
# STEP 10: SUBSIDIARIES REPORT (FD2TEXT)
# DATA SUBS_ALL; SET FDORG CAORG SAORG;
#    IF NEWIC NE '' THEN ICNO=NEWIC; ELSE ICNO=OLDIC;
#    IF CURCODE EQ 'MYR' THEN RMAMT=CURBAL; ELSE FCYAMT=CURBAL;
# ============================================================================
print("\nStep 10: Building SUBS_ALL and generating FD2TEXT (Subsidiaries)...")

fdorg_pd = fdorg.to_pandas()
caorg_pd = caorg.to_pandas()
saorg_pd = saorg.to_pandas()
subs_all_pd = pd.concat([fdorg_pd, caorg_pd, saorg_pd], ignore_index=True)

subs_all = pl.from_pandas(subs_all_pd).with_columns([
    pl.when((pl.col("NEWIC").is_not_null()) & (pl.col("NEWIC").str.strip_chars() != ""))
      .then(pl.col("NEWIC"))
      .otherwise(pl.col("OLDIC"))
      .alias("ICNO"),
    pl.col("CURBAL").alias("RMAMT"),
    pl.lit(None).alias("FCYAMT"),
])

# PROC SORT DATA=LIST.COF_MNI_DEPOSITOR_LIST OUT=COF_MNI_IDNO(KEEP=DEPID DEPGRP BUSSREG) NODUPKEY; BY BUSSREG;
con = duckdb.connect(database=":memory:")
mni_list = con.execute(f"SELECT * FROM read_parquet('{MNILIST_CACHE}')").pl()
topdep = con.execute(f"SELECT * FROM read_parquet('{TOPDEP_CACHE}')").pl()
con.close()
gc.collect()

cof_mni_idno = (
    mni_list.select(["DEPID", "DEPGRP", "BUSSREG"])
    .sort("BUSSREG")
    .unique(subset=["BUSSREG"], keep="first")
    .rename({"BUSSREG": "NEWIC"})
)

cof_mni_cust = (
    mni_list.select(["DEPID", "DEPGRP", "CUSTNO"])
    .sort("CUSTNO")
    .unique(subset=["CUSTNO"], keep="first")
)

# DATA MNI_IC MNI_ICX(DROP=DEPID DEPGRP);
#    MERGE SUBS_ALL(IN=A) COF_MNI_IDNO(RENAME=(BUSSREG=NEWIC)); BY NEWIC; IF A;
#    IF DEPID>0 THEN OUTPUT MNI_IC; ELSE OUTPUT MNI_ICX;
subs_all_pd = subs_all.sort("NEWIC").to_pandas()
cof_mni_idno_pd = cof_mni_idno.to_pandas()

merged_ic = subs_all_pd.merge(cof_mni_idno_pd, on="NEWIC", how="left")
mni_ic = merged_ic[merged_ic["DEPID"] > 0].copy()
mni_icx = merged_ic[~(merged_ic["DEPID"] > 0)].drop(columns=["DEPID", "DEPGRP"], errors="ignore").copy()

# DATA MNI_CUST MNI_CUSTX(DROP=DEPID);
#    MERGE MNI_ICX(IN=A) COF_MNI_CUST; BY CUSTNO; IF A;
#    IF DEPID>0 THEN OUTPUT MNI_CUST; ELSE OUTPUT MNI_CUSTX;
mni_icx_sorted = mni_icx.sort_values("CUSTNO")
cof_mni_cust_pd = cof_mni_cust.to_pandas()

merged_cust = mni_icx_sorted.merge(cof_mni_cust_pd, on="CUSTNO", how="left")
mni_cust = merged_cust[merged_cust["DEPID"] > 0].copy()
mni_custx = merged_cust[~(merged_cust["DEPID"] > 0)].drop(columns=["DEPID"], errors="ignore").copy()

# DATA MNI_ALL; SET MNI_IC MNI_CUST; PROC SORT; BY CUSTNO;
mni_all = pd.concat([mni_ic, mni_cust], ignore_index=True).sort_values("CUSTNO")

# PROC SORT DATA=LIST.KEEP_TOP_DEP_EXCL_PBB OUT=TOPDEP; BY CUSTNO;
topdep_pd = topdep.sort("CUSTNO").to_pandas()

# DATA SUBS_ALL; MERGE MNI_ALL(IN=A) TOPDEP(IN=B); BY CUSTNO; IF A AND NOT B;
merged_final = mni_all.merge(
    topdep_pd[["CUSTNO"]].assign(_IN_TOPDEP=True), on="CUSTNO", how="left"
)
subs_all_final = merged_final[merged_final["_IN_TOPDEP"].isna()].drop(columns=["_IN_TOPDEP"])
subs_all_final = subs_all_final.sort_values(["DEPID"])

del subs_all, subs_all_pd, merged_ic, mni_ic, mni_icx, mni_icx_sorted, merged_cust
del mni_cust, mni_custx, mni_all, merged_final
gc.collect()

# PROC MEANS DATA=SUBS_ALL NWAY NOPRINT; VAR DEPID; OUTPUT OUT=MAX_ID MIN=S_ID MAX=L_ID;
if len(subs_all_final) > 0:
    max_depid = int(subs_all_final["DEPID"].max())
else:
    max_depid = -1

print(f"  MAX DEPID: {max_depid}")

# PROC SORT DATA=SUBS_ALL; BY CUSTNO ACCTNO;
subs_all_final = subs_all_final.sort_values(["CUSTNO", "ACCTNO"])

# %MACRO PRNSUB; %DO I=0 %TO &MAX %BY 1; ... %END; %MEND; %PRNSUB;
subs_writer = _PageWriter(_subs_header)
last_group_name = ""

for depid in range(0, max_depid + 1):
    subset = subs_all_final[subs_all_final["DEPID"] == depid]
    if subset.empty:
        # No rows for this DEPID -- SAS would still execute PROC PRINT with
        # zero observations (header-only page) using the previous GROUP
        # symbol value carried over from the prior iteration.
        continue

    # GROUP=DEPGRP; CALL SYMPUT('GROUP',GROUP);  -> last row's DEPGRP wins
    last_group_name = str(subset["DEPGRP"].iloc[-1] or "")

    subs_writer.new_page(last_group_name)
    group_total = 0.0
    for _, row in subset.iterrows():
        branch_str = str(int(row.get("BRANCH") or 0)).rjust(6) if pd.notna(row.get("BRANCH")) else " " * 6
        acctno_str = f"{int(row.get('ACCTNO') or 0):>12d}"
        custname_str = str(row.get("CUSTNAME") or "")[:30]
        custno_str = f"{int(row.get('CUSTNO') or 0):>12d}" if pd.notna(row.get("CUSTNO")) else " " * 12
        custcode_str = str(row.get("CUSTCODE") or "")[:8].rjust(8)
        curbal_str = _fmt_comma(row.get("CURBAL"), 18)
        product_str = str(row.get("PRODUCT") or "")[:8].rjust(8)

        line = (
            f"{branch_str:<7}{acctno_str}{custname_str:<30}{custno_str}"
            f"{custcode_str}{curbal_str}{product_str}"
        )
        subs_writer.add_line(line)
        group_total += float(row.get("CURBAL") or 0.0)

    subs_writer.add_line(f"{'':<57}{'TOTAL':>12}{_fmt_comma(group_total, 18)}")

subs_writer.write(OUTPUT_FD2)
print(f"  Output written : {OUTPUT_FD2}  ({len(subs_writer.lines):,} lines)")

# ============================================================================
# TERMINAL SUMMARY OUTPUT
# ============================================================================
print("\n" + "=" * 60)
print("EIBDTP50 OUTPUT SUMMARY")
print("=" * 60)
print(f"Report date            : {RDATE}")
print(f"FD11TEXT (Individual)  : {OUTPUT_FD11}")
print(f"FD12TEXT (Corporate)   : {OUTPUT_FD12}")
print(f"FD2TEXT  (Subsidiaries): {OUTPUT_FD2}")
print(f"Top-100 Individual rows: {len(data3_ind):,}")
print(f"Top-100 Corporate rows : {len(data3_org):,}")
print(f"Subsidiary detail rows : {len(subs_all_final):,}")

# ============================================================================
# SFTP REPORTS TO DATA REPORT REPOSITORY SYSTEM (DRR)
# //*----------------------------------------------
# //* FTP REPORTS TO DATAWAREHOUSE SERVER   (disabled in source JCL - kept commented)
# //*----------------------------------------------
# //*RUNSFTP  EXEC COZBATCH
# //*cd TEXTFILE
# //*cd FIN
# //*PUT //SAP.PBB.TOP50I.DAILY(+1)  INDVTP50@%ODD.%OMM.%OYY..TXT
# //*PUT //SAP.PBB.TOP50C.DAILY(+1)  CORPTP50@%ODD.%OMM.%OYY..TXT
# //*PUT //SAP.PBB.TOP50S.DAILY(+1)  SUBSTP50@%ODD.%OMM.%OYY..TXT
# //*cd ..
# //*cd RISKMGT
# //*PUT //SAP.PBB.TOP50S.DAILY(+1)  SUBSTP50@%ODD.%OMM.%OYY..TXT
# //*cd ..
# //*cd CPSD
# //*PUT //SAP.PBB.TOP50C.DAILY(+1)  CORPTP50@%ODD.%OMM.%OYY..TXT
# //*----------------------------------------------
# //* FTP HOST DATASETS TO DATA REPORT REPOSITORY SYSTEM (DRR)   (active step)
# //*----------------------------------------------
# ============================================================================
def sftp_upload_to_drr(uploads: list) -> None:
    """Equivalent of the JCL RUNSFTP step: cd <folder> / PUT <report> for each entry."""
    sftp_id, sftp_pw, host_ip, _host_key = get_sftp_info(DRR_HOST_DESC)

    ssh = paramiko.SSHClient()
    # HOST_KEY pinning is not applied (stored format unconfirmed); AutoAddPolicy used.
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    print(f"  Connecting to DRR host {host_ip} as {sftp_id} ...")
    ssh.connect(hostname=host_ip, username=sftp_id, password=sftp_pw)
    sftp = ssh.open_sftp()
    try:
        for remote_dir, local_path in uploads:
            try:
                sftp.chdir(remote_dir)
            except IOError:
                sys.exit(f"Aborting: Remote DRR folder '{remote_dir}' not found")
            print(f"  SFTP upload: {local_path.name} -> {remote_dir}/{local_path.name}")
            sftp.put(str(local_path), local_path.name)
    finally:
        sftp.close()
        ssh.close()
    print("  DRR upload complete.")


print("\nUploading reports to DRR via SFTP...")
sftp_upload_to_drr(DRR_UPLOADS)

# ============================================================================
# DROP TEMPORARY PARQUET (all inputs are done being used)
# ============================================================================
TMP_DIR_OBJ.cleanup()
gc.collect()
print("\nEIBDTP50 complete.")
