#!/usr/bin/env python3
"""
Program : EIBDLIQP.py
Invoke  : JCL job EIBDLIQP (SAS609 step). Owns ALL physical input paths
          for this job and its two dependency programs (EIBDRLFM and
          DALWPBBD), caches every .sas7bdat input to parquet ONCE here
          then calls the dependency modules passing in the
          already-cached parquet paths - this avoids each dependency
          resolving/caching its own inputs independently, since DALWPBBD
          in particular is shared by several unrelated jobs whose input
          dates vary.
-
Dependencies:
    DALWPBBD.build_savg_curn_dept(...) -> BNM_SAVG / BNM_CURN / BNM_DEPT
    EIBDRLFM.run_eibdrlfm(...)         -> FISS / NSRS report lines,
                                           LCR.*/NLF.* persisted extracts

JCL notes reproduced as comments (not executed):
    - DD1-DD4 delete/recreate the FISS/NSRS text datasets at the start of
      each run (IEFBR14 DISP=(MOD,DELETE,DELETE) then (NEW,CATLG,DELETE)).
      This is reproduced by truncating (mode 'w') FISS/NSRS at the start
      of this run and writing every subsequent line to the same in-memory
      list, matching the DISP=MOD append-within-run behaviour.
    - RUNSFTP EXEC COZBATCH (SFTP01/SFTP02) is reproduced in Step 9: the
      NSRS text files are uploaded to the DRR server via paramiko, using
      the same remote folders and file names as the JCL PUT statements.
    - The report date comes from the DP batch date (ctl_dwh_batch_dttm).
      All parquet caches live in a temporary folder that is deleted
      before the SFTP step.
    - The second job step (EIIDLIQP, the PIBB counterpart) is a real,
      active JCL step in the same job. The "/*" lines in the JCL are
      in-stream data terminators (end of "EOB" blocks for the COZBATCH
      RUNSFTP steps), NOT a SAS block comment, so the PIBB step runs in
      production. It is reproduced below as a second execution of the
      same functions, using PIBB input paths and PIBB output targets,
      running after the PBB step.
"""

import gc
import re
import sys
import tempfile
import pyreadstat
from pathlib import Path
from datetime import date

import time
import duckdb
import pandas as pd
import polars as pl
import paramiko
import numpy as np
import pyarrow as pa
import saspy
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pandas.io.sas.sas_constants import sas_date_formats, sas_datetime_formats

from DALWPBBD import build_savg_curn_dept
from EIBDRLFM import run_eibdrlfm

# ============================================================================
# CONTROL FILES (batch date + SFTP) - DWH control library
# ============================================================================
CTL_BATCH_DTTM    = Path("/sasdata/dwh/control/ctl_dwh_batch_dttm.sas7bdat")
BATCH_SOURCE      = "DP"          # SOURCE_SYSTEM_CD used for the report date
SFTP_CONTROL_FILE = Path("/sasdata/dwh/control/ctl_dwh_sftp_info.sas7bdat")

# DRR (Data Report Repository) - folders from the JCL "CD" statements
DRR_HOST_DESC       = "Data Report Repository (DRR)"
DRR_REMOTE_DIR_PBB  = "FD-BNM REPORTING/PBB/BNM RPTG/BNM RPTG_SUB"
DRR_REMOTE_DIR_PIBB = "FD-BNM REPORTING/PIBB/BNM RPTG/BNM RPTG_SUB"


def get_batch_date(source_system_cd: str) -> date:
    """Read BATCH_DTTM for the given SOURCE_SYSTEM_CD from the control file."""
    ctl = pd.read_sas(str(CTL_BATCH_DTTM), encoding="latin1")
    ctl["SOURCE_SYSTEM_CD"] = ctl["SOURCE_SYSTEM_CD"].astype(str).str.strip()
    hit = ctl.loc[ctl["SOURCE_SYSTEM_CD"] == source_system_cd, "BATCH_DTTM"]
    if hit.empty:
        raise ValueError(
            f"SOURCE_SYSTEM_CD '{source_system_cd}' not found in {CTL_BATCH_DTTM}"
        )
    return pd.Timestamp(hit.iloc[0]).date()


def get_sftp_info(host_desc: str):
    """Read one SFTP configuration row directly from the DWH control file
    (same approach as EIWFRMCR.py)."""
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
    sftp_id = clean(row["SFTP_ID"])
    sftp_pw = clean(row["SFTP_PW"])
    host_ip = clean(row["HOST_IP"])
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


def sftp_upload_to_drr(uploads: list) -> None:
    """Upload files to the DRR server.

    uploads: list of (local_path: Path, remote_dir: str, remote_name: str).
    Equivalent of the JCL RUNSFTP steps (CD <remote_dir> / PUT <dataset> <name>).
    The remote folder is addressed by path (relative to the login directory,
    exactly as the JCL CD), so no session-level chdir state is carried between
    the PBB and PIBB uploads.
    """
    sftp_id, sftp_pw, host_ip, _host_key = get_sftp_info(DRR_HOST_DESC)

    ssh = paramiko.SSHClient()
    # HOST_KEY is blank for the DRR row in the control file, so strict host-key
    # pinning is not possible; AutoAddPolicy is used (same as EIWFRMCR.py).
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    print(f"  Connecting to DRR host {host_ip} as {sftp_id} ...")
    ssh.connect(hostname=host_ip, username=sftp_id, password=sftp_pw)
    sftp = ssh.open_sftp()
    try:
        for local_path, remote_dir, remote_name in uploads:
            try:
                sftp.stat(remote_dir)
            except IOError:
                sys.exit(f"Aborting: Remote DRR folder '{remote_dir}' not found")
            remote_path = f"{remote_dir}/{remote_name}"
            print(f"  SFTP upload: {local_path.name} -> {remote_path}")
            sftp.put(str(local_path), remote_path)
    finally:
        sftp.close()
        ssh.close()
    print("  DRR upload complete.")


# ============================================================================
# STEP 1: REPORT DATE  (DP batch date from ctl_dwh_batch_dttm)
# ============================================================================
print("Step 1: Deriving report date from DP batch date...")

REPTDATE = get_batch_date(BATCH_SOURCE)

_day = REPTDATE.day
NOWK = "1" if _day == 8 else "2" if _day == 15 else "3" if _day == 22 else "4"

REPTYEAR = REPTDATE.strftime("%Y")
REPTYY   = REPTDATE.strftime("%y")
REPTMON  = REPTDATE.strftime("%m")
REPTDAY  = REPTDATE.strftime("%d")
RDATE    = REPTDATE.strftime("%d/%m/%y")

RPYR, RPMTH, RPDAY = REPTDATE.year, REPTDATE.month, REPTDATE.day

RD_DAYS = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
if RPYR % 4 == 0:
    RD_DAYS[1] = 29

print(f"  REPTDATE: {REPTDATE}")
print(f"  RDATE   : {RDATE}")
print(f"  REPTMON/DAY/YEAR : {REPTMON}/{REPTDAY}/{REPTYEAR}   NOWK: {NOWK}")

# ============================================================================
# PATH CONFIGURATION - every physical input/output owned by THIS program
# ============================================================================
# Production Path
BASE_DIR            = Path("/sas/deposit/dwh")

# Saving / Current: single PBB-version files containing BOTH entities,
# discriminated by ENTITY_CD.
INPUT_SAVING_FILE   = BASE_DIR / "integration" / f"intg_dp_acct_saving_d{REPTDAY}.sas7bdat"
INPUT_CURRENT_FILE  = BASE_DIR / "integration" / f"intg_dp_acct_current_d{REPTDAY}.sas7bdat"

# FD: cert-level (no ENTITY_CD) + account-level (has ACCTNO + ENTITY_CD).
INPUT_FD_CERT_FILE  = BASE_DIR / "enrichment"  / f"enrh_dp_fd_cert_d{REPTDAY}.sas7bdat"
INPUT_FD_ACCT_FILE  = BASE_DIR / "integration" / f"intg_dp_acct_fd_d{REPTDAY}.sas7bdat"

# Shared PBB files (unchanged).
# INPUT_CISDP_FILE    = Path("/sas/cis/mart/enrichment") / "enrh_exdwh_cisr1.sas7bdat"
INPUT_CISDP_SA_FILE = Path("/dwh/rsd_cis") / f"cisr1sa{REPTYY}{REPTMON}{REPTDAY}.sas7bdat"
INPUT_CISDP_FD_FILE = Path("/dwh/rsd_cis") / f"cisr1fd{REPTYY}{REPTMON}{REPTDAY}.sas7bdat"
INPUT_FORATE_FILE   = Path("/exdwh/host/forate") / "foratebkp.sas7bdat"

# # Testing Path
# BASE_DIR = Path("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS")
# STG_DIR  = Path("/stgsrcsys/host/uat/AII")

# # ---- Inputs (all .sas7bdat) ------------------------------------------------
# # Saving / Current: single PBB-version files containing BOTH entities,
# # discriminated by ENTITY_CD.
# INPUT_SAVING_FILE  = STG_DIR / "MNITB" / f"intg_dp_acct_saving_d{REPTDAY}.sas7bdat"
# INPUT_CURRENT_FILE = STG_DIR / "MNITB" / f"intg_dp_acct_current_d{REPTDAY}.sas7bdat"

# # FD: cert-level (no ENTITY_CD) + account-level (has ACCTNO + ENTITY_CD).
# INPUT_FD_CERT_FILE = STG_DIR / "MNIFD" / f"enrh_dp_fd_cert_d{REPTDAY}.sas7bdat"
# INPUT_FD_ACCT_FILE = STG_DIR / "MNITB" / f"intg_dp_acct_fd_d{REPTDAY}.sas7bdat"

# # Shared PBB files (unchanged).
# INPUT_CISDP_FILE   = STG_DIR / "CIS"      / "deposit.sas7bdat"
# INPUT_FORATE_FILE  = STG_DIR / "EIBDLIQP" / "foratebkp.sas7bdat"

# ---- Parquet caches (converted once, shared by DALWPBBD + EIBDRLFM) -------
# Temporary folder: parquet is used only for fast reads during this run and is
# deleted (see _TMP.cleanup() before Step 9). Nothing is kept between runs.
TEMP_DIR = None   # None = system temp; set a path if the default temp area is too small
_TMP = tempfile.TemporaryDirectory(dir=TEMP_DIR, prefix="EIBDLIQP_")
CACHE_DIR = Path(_TMP.name)

# Raw caches (one per physical file, cached once)
SAVING_CACHE_FULL  = CACHE_DIR / "saving_full.parquet"
CURRENT_CACHE_FULL = CACHE_DIR / "current_full.parquet"
FD_CERT_CACHE      = CACHE_DIR / "fd_cert_full.parquet"
FD_ACCT_CACHE      = CACHE_DIR / "fd_acct_full.parquet"
CISDP_SA_CACHE     = CACHE_DIR / "cisdp_sa.parquet"        # raw cache: cisr1sa
CISDP_FD_CACHE     = CACHE_DIR / "cisdp_fd.parquet"        # raw cache: cisr1fd
CISDP_CACHE        = CACHE_DIR / "cisdp_deposit.parquet"   # combined SA + FD (passed to DALWPBBD)
FORATE_CACHE       = CACHE_DIR / "foratebkp.parquet"

# Entity-split caches (derived from the raw caches)
SAVING_PBB_CACHE   = CACHE_DIR / "saving_pbb.parquet"
SAVING_PIBB_CACHE  = CACHE_DIR / "saving_pibb.parquet"
CURRENT_PBB_CACHE  = CACHE_DIR / "current_pbb.parquet"
CURRENT_PIBB_CACHE = CACHE_DIR / "current_pibb.parquet"
FD_PBB_CACHE       = CACHE_DIR / "fd_pbb.parquet"
FD_PIBB_CACHE      = CACHE_DIR / "fd_pibb.parquet"

# ---- Outputs ----------------------------------------------------------------
# Production Path
BASE_OUTPUT_DIR = Path("/host_pq/mis")
OUTPUT_DIR      = BASE_OUTPUT_DIR / "output" / "report" / "EIBDLIQP"
LCR_OUTPUT_DIR  = Path("/exdwh/host/lcr") / "d_sasdata"           # SAP.PBB.LCR.SASDATA.DAILY(+1)
NLF_OUTPUT_DIR  = Path("/exdwh/host") / "d_nlf"                   # SAP.PBB.NLF.DAILY
FISS_FILE       = OUTPUT_DIR / f"PBB_FISS_TEXT_DAILY_{REPTDAY}.txt"   # SAP.PBB.FISS.TEXT.DAILY
NSRS_FILE       = OUTPUT_DIR / f"PBB_NSRS_TEXT_DAILY_{REPTDAY}.txt"   # SAP.PBB.NSRS.TEXT.DAILY

for d in (BASE_OUTPUT_DIR, OUTPUT_DIR, LCR_OUTPUT_DIR, NLF_OUTPUT_DIR):
    d.mkdir(parents=True, exist_ok=True)

# # Testing Path
# OUTPUT_DIR = BASE_DIR / "output" / "EIBDLIQP"
# OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# LCR_OUTPUT_DIR = OUTPUT_DIR / "LCR"    # SAP.PBB.LCR.SASDATA.DAILY(+1)
# NLF_OUTPUT_DIR = OUTPUT_DIR / "NLF"    # SAP.PBB.NLF.DAILY
# FISS_FILE      = OUTPUT_DIR / f"PBB_FISS_TEXT_DAILY_{REPTDAY}.txt"   # SAP.PBB.FISS.TEXT.DAILY
# NSRS_FILE      = OUTPUT_DIR / f"PBB_NSRS_TEXT_DAILY_{REPTDAY}.txt"   # SAP.PBB.NSRS.TEXT.DAILY

# for d in (LCR_OUTPUT_DIR, NLF_OUTPUT_DIR):
#     d.mkdir(parents=True, exist_ok=True)

# saspy configuration name (sascfg_personal.py). Leave None to use the default
# configuration; set it to the same name you use in your other saspy programs.
SASPY_CFGNAME = None

# ============================================================================
# PIBB (EIIDLIQP) PATH CONFIGURATION - second pass, same logic as PBB.
# CISDP.DEPOSIT and FORATE.FORATEBKP are PBB files shared by both passes,
# so they are NOT redeclared here; the existing CISDP_CACHE / FORATE_CACHE
# (and FORATE_MAP) are reused.
# ============================================================================
# Production Path
BASE_OUTPUT_DIR     = Path("/host_pq/mis")
OUTPUT_DIR_PIBB     = BASE_OUTPUT_DIR / "output" / "report" / "EIIDLIQP"
LCR_OUTPUT_DIR_PIBB  = Path("/exdwh/host/lcr") / "d_sasdata" / "pibb"       # SAP.PIBB.LCR.SASDATA.DAILY(+1)
NLF_OUTPUT_DIR_PIBB  = Path("/exdwh/host") / "d_nlf" / "pibb"               # SAP.PIBB.NLF.DAILY
FISS_FILE_PIBB      = OUTPUT_DIR / f"PIBB_FISS_TEXT_DAILY_{REPTDAY}.txt"    # SAP.PBB.FISS.TEXT.DAILY
NSRS_FILE_PIBB      = OUTPUT_DIR / f"PIBB_NSRS_TEXT_DAILY_{REPTDAY}.txt"    # SAP.PBB.NSRS.TEXT.DAILY

for d in (BASE_OUTPUT_DIR, OUTPUT_DIR_PIBB, LCR_OUTPUT_DIR_PIBB, NLF_OUTPUT_DIR_PIBB):
    d.mkdir(parents=True, exist_ok=True)

# # Testing Path
# OUTPUT_DIR_PIBB     = BASE_DIR / "output" / "EIIDLIQP"
# OUTPUT_DIR_PIBB.mkdir(parents=True, exist_ok=True)
# LCR_OUTPUT_DIR_PIBB = OUTPUT_DIR_PIBB / "LCR"   # SAP.PIBB.LCR.SASDATA.DAILY(+1)
# NLF_OUTPUT_DIR_PIBB = OUTPUT_DIR_PIBB / "NLF"   # SAP.PIBB.NLF.DAILY
# FISS_FILE_PIBB      = OUTPUT_DIR_PIBB / f"PIBB_FISS_TEXT_DAILY_{REPTDAY}.txt"
# NSRS_FILE_PIBB      = OUTPUT_DIR_PIBB / f"PIBB_NSRS_TEXT_DAILY_{REPTDAY}.txt"

# for d in (LCR_OUTPUT_DIR_PIBB, NLF_OUTPUT_DIR_PIBB):
#     d.mkdir(parents=True, exist_ok=True)

# ============================================================================
# HELPER: persist DataFrames returned by EIBDRLFM as SAS datasets (.sas7bdat)
# LCR / NLF DD equivalents: LIBNAME <libref> '<out_dir>'; DATA <libref>.<stem>;
# ============================================================================
def _persist_sas_datasets(frames: dict, out_dir: Path, libref: str) -> None:
    """Write each DataFrame as <out_dir>/<stem>.sas7bdat through saspy."""
    out_dir.mkdir(parents=True, exist_ok=True)
    sas = saspy.SASsession(**({"cfgname": SASPY_CFGNAME} if SASPY_CFGNAME else {}))
    try:
        sas.saslib(libref, path=str(out_dir))
        for stem, df in frames.items():
            started = time.perf_counter()
            pdf = df.with_columns(pl.col(pl.Utf8).fill_null("")).to_pandas()
            sas.df2sd(pdf, table=stem, libref=libref)
            if not sas.exist(table=stem, libref=libref):
                raise RuntimeError(
                    f"Failed to write SAS dataset {libref}.{stem} in {out_dir}"
                )
            print(f"  SAS dataset written: {libref}.{stem} ({len(pdf):,} rows, "
                  f"{time.perf_counter() - started:,.0f}s) -> {out_dir}")
    finally:
        sas.endsas()


# ============================================================================
# STEP 2: CACHE ALL .sas7bdat INPUTS TO PARQUET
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


def _load_cached(sas_path: Path, cache_path: Path, tag: str, required=None) -> Path:
    """Convert one input into this run's temporary Parquet folder."""
    sas_to_parquet(sas_path, cache_path, tag, required)
    return cache_path


def _build_cisdp_combined(sa_cache: Path, fd_cache: Path, out_cache: Path, tag: str) -> Path:
    """Combine the CIS savings (cisr1sa) and FD (cisr1fd) extracts into the
    single CISDP (ACCTNO, CUSTNO) dataset that DALWPBBD expects.

    One row per ACCTNO is kept (SA takes priority over FD) so the later
    DALWPBBD left join (BY ACCTNO; IF A) can never duplicate FCY rows.
    The cache folder is temporary, so the combined file is rebuilt every run.
    """
    print(f"  [{tag}] Combining {sa_cache.name} + {fd_cache.name} -> {out_cache.name} ...")
    con = duckdb.connect(database=":memory:")
    try:
        con.execute(f"""
            COPY (
                SELECT ACCTNO, CUSTNO
                FROM (
                    SELECT CAST(ACCTNO AS BIGINT)  AS ACCTNO,
                           CAST(CUSTNO AS VARCHAR) AS CUSTNO,
                           1 AS SRC
                    FROM read_parquet('{sa_cache.as_posix()}')
                    UNION ALL
                    SELECT CAST(ACCTNO AS BIGINT)  AS ACCTNO,
                           CAST(CUSTNO AS VARCHAR) AS CUSTNO,
                           2 AS SRC
                    FROM read_parquet('{fd_cache.as_posix()}')
                )
                QUALIFY ROW_NUMBER() OVER (PARTITION BY ACCTNO ORDER BY SRC) = 1
            ) TO '{out_cache.as_posix()}' (FORMAT PARQUET)
        """)
        total = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{out_cache.as_posix()}')"
        ).fetchone()[0]
    finally:
        con.close()
    print(f"  [{tag}] Done - {total:,} combined rows.")
    return out_cache


print("\nStep 2: Caching input SAS datasets to Parquet...")
# All columns: these are consumed inside DALWPBBD / EIBDRLFM
_load_cached(INPUT_SAVING_FILE,   SAVING_CACHE_FULL,  "SAVING")
_load_cached(INPUT_CURRENT_FILE,  CURRENT_CACHE_FULL, "CURRENT")
_load_cached(INPUT_FD_CERT_FILE,  FD_CERT_CACHE,      "FD-CERT")
# Pruned: only these columns are used
_load_cached(INPUT_FD_ACCT_FILE,  FD_ACCT_CACHE,      "FD-ACCT",
             ["ACCTNO", "NAME", "ENTITY_CD"])
_load_cached(INPUT_FORATE_FILE,   FORATE_CACHE,       "FORATE",
             ["CURCODE", "SPOTRATE", "REPTDATE"])
_load_cached(INPUT_CISDP_SA_FILE, CISDP_SA_CACHE,     "CISDP-SA",
             ["ACCTNO", "CUSTNO"])
_load_cached(INPUT_CISDP_FD_FILE, CISDP_FD_CACHE,     "CISDP-FD",
             ["ACCTNO", "CUSTNO"])

# ============================================================================
# STEP 2b: Split raw caches into PBB / PIBB entity-specific parquets
# ----------------------------------------------------------------------------
#  - SAVING / CURRENT: filter by ENTITY_CD ( 'PIBB' = PIBB, else PBB )
#  - FD: cert-level has no ENTITY_CD, so join to the FD account-level file
#        on ACCTNO to obtain each account's entity, then split.
# ============================================================================
print("\nStep 2b: Splitting caches by ENTITY_CD (PBB vs PIBB)...")

ENTITY_COL   = "ENTITY_CD"
PIBB_VALUE   = "PIBB"


def _split_is_fresh(src: Path, *outputs: Path) -> bool:
    if not all(p.exists() for p in outputs):
        return False
    src_mtime = src.stat().st_mtime
    return all(p.stat().st_mtime >= src_mtime for p in outputs)


def _split_by_entity(src_cache: Path, out_pbb: Path, out_pibb: Path, tag: str):
    if _split_is_fresh(src_cache, out_pbb, out_pibb):
        print(f"  [{tag}] Split fresh - skipping.")
        return
    con = duckdb.connect(database=":memory:")
    con.execute(f"""
        COPY (
            SELECT * FROM read_parquet('{src_cache.as_posix()}')
            WHERE {ENTITY_COL} IS NULL
               OR TRIM(UPPER(CAST({ENTITY_COL} AS VARCHAR))) <> '{PIBB_VALUE}'
        ) TO '{out_pbb.as_posix()}' (FORMAT PARQUET)
    """)
    con.execute(f"""
        COPY (
            SELECT * FROM read_parquet('{src_cache.as_posix()}')
            WHERE TRIM(UPPER(CAST({ENTITY_COL} AS VARCHAR))) = '{PIBB_VALUE}'
        ) TO '{out_pibb.as_posix()}' (FORMAT PARQUET)
    """)
    n_pbb  = con.execute(f"SELECT COUNT(*) FROM read_parquet('{out_pbb.as_posix()}')").fetchone()[0]
    n_pibb = con.execute(f"SELECT COUNT(*) FROM read_parquet('{out_pibb.as_posix()}')").fetchone()[0]
    con.close()
    print(f"  [{tag}] PBB rows: {n_pbb:,}   PIBB rows: {n_pibb:,}")

_split_by_entity(SAVING_CACHE_FULL,  SAVING_PBB_CACHE,  SAVING_PIBB_CACHE,  "SAVING")
_split_by_entity(CURRENT_CACHE_FULL, CURRENT_PBB_CACHE, CURRENT_PIBB_CACHE, "CURRENT")


def _split_fd_by_entity(cert_cache: Path, acct_cache: Path,
                        out_pbb: Path, out_pibb: Path):
    """FD cert-level has no ENTITY_CD; join to FD account-level (by ACCTNO)
    to obtain each account's entity, then split cert rows accordingly.
    Uses DISTINCT account numbers from the account-level file so a
    one-to-many relationship on the account side does not duplicate
    cert-level rows."""
    if _split_is_fresh(cert_cache, out_pbb, out_pibb) and \
       _split_is_fresh(acct_cache, out_pbb, out_pibb):
        print("  [FD] Split fresh - skipping.")
        return
    con = duckdb.connect(database=":memory:")
    # (filter_sql, amtind_value, out_path): 'D' for PBB, 'I' for PIBB.
    for filter_sql, amtind_value, out_path in [
        (f"({ENTITY_COL} IS NULL OR "
         f"TRIM(UPPER(CAST({ENTITY_COL} AS VARCHAR))) <> '{PIBB_VALUE}')", 'D', out_pbb),
        (f"(TRIM(UPPER(CAST({ENTITY_COL} AS VARCHAR))) = '{PIBB_VALUE}')",   'I', out_pibb),
    ]:
        con.execute(f"""
            COPY (
                SELECT c.*,
                       a.CUST_NAME,
                       CAST('{amtind_value}' AS VARCHAR) AS AMTIND
                FROM read_parquet('{cert_cache.as_posix()}') c
                INNER JOIN (
                    SELECT
                        CAST(ACCTNO AS BIGINT) AS acct_key,
                        ANY_VALUE(NAME)        AS CUST_NAME
                    FROM read_parquet('{acct_cache.as_posix()}')
                    WHERE {filter_sql}
                    GROUP BY 1
                ) a
                    ON CAST(c.ACCT_NUM AS BIGINT) = a.acct_key
            ) TO '{out_path.as_posix()}' (FORMAT PARQUET)
        """)
    n_pbb  = con.execute(f"SELECT COUNT(*) FROM read_parquet('{out_pbb.as_posix()}')").fetchone()[0]
    n_pibb = con.execute(f"SELECT COUNT(*) FROM read_parquet('{out_pibb.as_posix()}')").fetchone()[0]
    con.close()
    print(f"  [FD] PBB rows: {n_pbb:,}   PIBB rows: {n_pibb:,}")

_split_fd_by_entity(FD_CERT_CACHE, FD_ACCT_CACHE, FD_PBB_CACHE, FD_PIBB_CACHE)


# ============================================================================
# STEP 3: BUILD $FORATE LOOKUP
# PROC SORT DATA=FORATE.FORATEBKP OUT=FXRATE BY CURCODE DESCENDING REPTDATE
#   WHERE REPTDATE <= &RPTDTE; PROC SORT ... NODUPKEY BY CURCODE;
# ============================================================================
print("\nStep 3: Building $FORATE lookup...")

con = duckdb.connect(database=":memory:")
_forate_df = con.execute(f"""
    SELECT CURCODE, SPOTRATE FROM (
        SELECT
            CAST(CURCODE  AS VARCHAR) AS CURCODE,
            CAST(SPOTRATE AS DOUBLE)  AS SPOTRATE,
            (DATE '1960-01-01' + CAST(CAST(REPTDATE AS INTEGER) AS INTEGER) * INTERVAL 1 DAY) AS REPTDATE,
            ROW_NUMBER() OVER (
                PARTITION BY CURCODE
                ORDER BY CAST(REPTDATE AS INTEGER) DESC
            ) AS RN
        FROM read_parquet('{FORATE_CACHE.as_posix()}')
        WHERE (DATE '1960-01-01'
               + CAST(CAST(REPTDATE AS INTEGER) AS INTEGER) * INTERVAL 1 DAY)
              <= DATE '{REPTDATE.isoformat()}'
    ) WHERE RN = 1
""").pl()
con.close()

FORATE_MAP = dict(zip(_forate_df["CURCODE"].to_list(), _forate_df["SPOTRATE"].to_list()))
del _forate_df
print(f"  Currencies in $FORATE: {len(FORATE_MAP)}")

# ============================================================================
# STEP 4: DALWPBBD -- build BNM_SAVG / BNM_CURN / BNM_DEPT
# ============================================================================
print("\nStep 4: Running DALWPBBD (BNM_SAVG / BNM_CURN / BNM_DEPT)...")

BNM_SAVG, BNM_CURN, BNM_DEPT = build_savg_curn_dept(
    saving_cache=SAVING_PBB_CACHE,
    current_cache=CURRENT_PBB_CACHE,
    cisdp_cache=CISDP_CACHE,
)
print(f"  BNM_SAVG: {len(BNM_SAVG):,} rows   BNM_CURN: {len(BNM_CURN):,} rows")

# ============================================================================
# STEP 5: EIBDRLFM -- FISS/NSRS report + LCR/NLF extracts
# ============================================================================
print("\nStep 5: Running EIBDRLFM (FISS / NSRS / LCR / NLF)...")

report_lines = run_eibdrlfm(
    fd_cache=FD_PBB_CACHE,
    current_cache=CURRENT_PBB_CACHE,
    bnm_savg=BNM_SAVG,
    bnm_curn=BNM_CURN,
    forate_map=FORATE_MAP,
    reptdate=REPTDATE,
    rpyr=RPYR, rpmth=RPMTH, rpday=RPDAY,
    rd_days=RD_DAYS,
    reptday=REPTDAY, reptmon=REPTMON, reptyear=REPTYEAR,
)
_persist_sas_datasets(report_lines["LCR"], LCR_OUTPUT_DIR, "LCR")
_persist_sas_datasets(report_lines["NLF"], NLF_OUTPUT_DIR, "NLF")

# ============================================================================
# STEP 6: WRITE FISS / NSRS  (DD1-DD4 delete+recreate -> truncate here;
# RECFM=FB (no ASA), plain fixed/';'-delimited text)
# ============================================================================
print("\nStep 6: Writing FISS / NSRS...")

with open(FISS_FILE, "w", encoding="latin1") as fh:
    for ln in report_lines["FISS"]:
        fh.write(ln + "\n")

with open(NSRS_FILE, "w", encoding="latin1") as fh:
    for ln in report_lines["NSRS"]:
        fh.write(ln + "\n")

print(f"  FISS lines: {len(report_lines['FISS']):,}  -> {FISS_FILE}")
print(f"  NSRS lines: {len(report_lines['NSRS']):,}  -> {NSRS_FILE}")

# ============================================================================
# STEP 7 (SFTP01) is executed in Step 9 together with the PIBB upload.
# ============================================================================
print("\nEIBDLIQP (PBB) complete.")

# ============================================================================
# STEP 8: EIIDLIQP - PIBB pass (active second execution of the same logic)
# Runs strictly AFTER the PBB pass above. CISDP.DEPOSIT and
# FORATE.FORATEBKP are the PBB files, shared; their caches / FORATE_MAP
# from Steps 2-3 are reused as-is. Only SAVING / CURRENT / FD differ.
# ============================================================================
print("\n" + "=" * 70)
print("EIIDLIQP (PIBB) - starting")
print("=" * 70)

print("\nStep 8a: Using PIBB entity-split caches (from Step 2b) ...")
# in Step 2b; the PIBB pass below consumes them directly.

# Step 8b: $FORATE is identical to PBB (same FORATE.FORATEBKP) -> reuse
# FORATE_MAP built in Step 3. No re-query needed.

# ----------------------------------------------------------------------------
# Step 8c: DALWPBBD (PIBB) - BNM_SAVG / BNM_CURN / BNM_DEPT for PIBB
# ----------------------------------------------------------------------------
print("\nStep 8c: Running DALWPBBD (PIBB) ...")
BNM_SAVG_PIBB, BNM_CURN_PIBB, BNM_DEPT_PIBB = build_savg_curn_dept(
    saving_cache=SAVING_PIBB_CACHE,
    current_cache=CURRENT_PIBB_CACHE,
    cisdp_cache=CISDP_CACHE,                       # shared PBB file
)
print(f"  PIBB BNM_SAVG: {len(BNM_SAVG_PIBB):,} rows   "
      f"PIBB BNM_CURN: {len(BNM_CURN_PIBB):,} rows")

# ----------------------------------------------------------------------------
# Step 8d: EIBDRLFM (PIBB) - FISS / NSRS / LCR / NLF for PIBB
# ----------------------------------------------------------------------------
print("\nStep 8d: Running EIBDRLFM (PIBB) ...")
report_lines_pibb = run_eibdrlfm(
    fd_cache=FD_PIBB_CACHE,
    current_cache=CURRENT_PIBB_CACHE,
    bnm_savg=BNM_SAVG_PIBB,
    bnm_curn=BNM_CURN_PIBB,
    forate_map=FORATE_MAP,                         # shared from PBB pass
    reptdate=REPTDATE,
    rpyr=RPYR, rpmth=RPMTH, rpday=RPDAY,
    rd_days=RD_DAYS,
    reptday=REPTDAY, reptmon=REPTMON, reptyear=REPTYEAR,
)
_persist_sas_datasets(report_lines_pibb["LCR"], LCR_OUTPUT_DIR_PIBB, "LCR")
_persist_sas_datasets(report_lines_pibb["NLF"], NLF_OUTPUT_DIR_PIBB, "NLF")

# ----------------------------------------------------------------------------
# Step 8e: Write PIBB FISS / NSRS
# ----------------------------------------------------------------------------
print("\nStep 8e: Writing PIBB FISS / NSRS ...")
with open(FISS_FILE_PIBB, "w", encoding="latin1") as fh:
    for ln in report_lines_pibb["FISS"]:
        fh.write(ln + "\n")

with open(NSRS_FILE_PIBB, "w", encoding="latin1") as fh:
    for ln in report_lines_pibb["NSRS"]:
        fh.write(ln + "\n")

print(f"  PIBB FISS lines: {len(report_lines_pibb['FISS']):,}  -> {FISS_FILE_PIBB}")
print(f"  PIBB NSRS lines: {len(report_lines_pibb['NSRS']):,}  -> {NSRS_FILE_PIBB}")

print("\nEIIDLIQP (PIBB) complete.")

# ============================================================================
# CLEANUP: remove the temporary parquet caches (not kept between runs).
# Done before the upload so they are deleted even if the SFTP step fails.
# ============================================================================
_TMP.cleanup()
print("\nTemporary parquet caches removed.")

# ============================================================================
# STEP 9: SFTP NSRS FILES TO DATA REPORT REPOSITORY SYSTEM (DRR)
# Equivalent of the two JCL RUNSFTP (COZBATCH) steps:
#   CD "FD-BNM REPORTING/PBB/BNM RPTG/BNM RPTG_SUB"
#   PUT //SAP.PBB.NSRS.TEXT.DAILY  PBB_DAILY_NSRS_&REPTDAY..TXT
#   CD "FD-BNM REPORTING/PIBB/BNM RPTG/BNM RPTG_SUB"
#   PUT //SAP.PIBB.NSRS.TEXT.DAILY PIBB_DAILY_NSRS_&REPTDAY..TXT
# ============================================================================
print("\nStep 9: Uploading NSRS files to DRR via SFTP...")
sftp_upload_to_drr([
    (NSRS_FILE,      DRR_REMOTE_DIR_PBB,  f"PBB_DAILY_NSRS_{REPTDAY}.TXT"),
    (NSRS_FILE_PIBB, DRR_REMOTE_DIR_PIBB, f"PIBB_DAILY_NSRS_{REPTDAY}.TXT"),
])

print("\nEIBDLIQP / EIIDLIQP finished.")
