#!/usr/bin/env python3
"""
Program : EIBMLNLT.py
Purpose : Generate Loan Listing Reports for PBB (Public Bank Berhad) and PIBB
          (Public Islamic Bank Berhad)
          - Report 1: Loan Listing by FISS Purpose Code (all custcodes)
          - Report 2: Loan Listing by Construction (Sector 5001-5999) and Real
            ESTATE (8310) for Non-Individual Customers
          Outputs text data file (LNLISD/LNLISX) and RPS report file
          (LNLIST/LNLISR)
"""

import os
import gc
import math
import shutil
import sys
import tempfile
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import duckdb
import pandas as pd
import paramiko
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

# =============================================================================
# PATH CONFIGURATION
# =============================================================================
# Control files (batch date per source system / SFTP connection info)
CTL_BATCH_DTTM = Path("/sasdata/dwh/control/ctl_dwh_batch_dttm.sas7bdat")
CTL_SFTP_INFO  = Path("/sasdata/dwh/control/ctl_dwh_sftp_info.sas7bdat")
BATCH_SOURCE   = "LN"   # SOURCE_SYSTEM_CD used for the report date

# Production Path
MNILN_DIR  = Path("/sas/ln/dwh/enrichment")
STG_DIR    = Path("/sas/ln/dwh/staging")
LOAN_DIR   = Path("/dwh/dwh_m/tempsource/ln")
OUTPUT_DIR = Path("/host_pq/mis/output/report/EIBMLNLT")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Temporary parquet location (None = system temp; set a path if the default temp area is too small)
TEMP_DIR = None

# SFTP target for the TEXT flat files (ask.py: FTPELIST step -> 192.168.7.46)
ECCRIS_HOST_DESC = "eCCRIS Server (svccr001)"

# # Testing Path
# BASE_DIR = Path("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS")
# STG_DIR  = Path("/stgsrcsys/host/uat/AII")

# # LOAN carries a date suffix in its fileNAME
# INPUT_DIR      = BASE_DIR / "input" / "prod"
# PBB_LOAN_DIR   = INPUT_DIR / "loan"
# PIBB_LOAN_DIR  = INPUT_DIR / "loan"

# # LNNOTE / LNCOMM carry no date component in their fileNAMEs -> static paths
# PBB_LNNOTE_FILE  = STG_DIR / "PBB_lnnote.sas7bdat"
# PBB_LNCOMM_FILE  = STG_DIR / "PBB_lncomm.sas7bdat"
# PIBB_LNNOTE_FILE = STG_DIR / "PIBB_lnnote.sas7bdat"
# PIBB_LNCOMM_FILE = STG_DIR / "PIBB_lncomm.sas7bdat"

# # ------------------------------------------------------------------
# # Parquet cache directories (chunked SAS -> Parquet, freshness-checked)
# # ------------------------------------------------------------------
# CACHE_DIR      = BASE_DIR / "input" / "cache" / "EIBMLNLT"
# PBB_CACHE_DIR  = CACHE_DIR / "PBB"
# PIBB_CACHE_DIR = CACHE_DIR / "PIBB"

# # ------------------------------------------------------------------
# # Output directories / files (fixed fileNAMEs -- no date suffix)
# # ------------------------------------------------------------------
# OUTPUT_DIR      = BASE_DIR / "output" / "EIBMLNLT"
# PBB_OUTPUT_DIR  = OUTPUT_DIR / "PBB"
# PIBB_OUTPUT_DIR = OUTPUT_DIR / "PIBB"

# for _d in (PBB_LOAN_DIR, PIBB_LOAN_DIR, PBB_CACHE_DIR, PIBB_CACHE_DIR,
#            PBB_OUTPUT_DIR, PIBB_OUTPUT_DIR):
#     _d.mkdir(parents=True, exist_ok=True)

# PBB_LNLISD_TXT = PBB_OUTPUT_DIR / "loanlist_text.txt"   # SAP.BANK.LOANLIST.TEXT (80 char)
# PBB_LNLIST_TXT = PBB_OUTPUT_DIR / "loanlist_rps.txt"    # SAP.BANK.LOANLIST.RPS  (136 char)

# PIBB_LNLISX_TXT = PIBB_OUTPUT_DIR / "loanlist_text.txt"   # SAP.PIBB.LOANLIST.TEXT (80 char)
# PIBB_LNLISR_TXT = PIBB_OUTPUT_DIR / "loanlist_rps.txt"    # SAP.PIBB.LOANLIST.RPS  (136 char)

# =============================================================================
# CHUNK SIZE FOR STREAMING LARGE .sas7bdat FILES
# =============================================================================
CHUNK_ROWS = 500_000
ROW_LIMIT  = int(os.environ.get("ROW_LIMIT", 0))   # 0 = no limit (test mode via env)

# =============================================================================
# CONTROL FILE HELPERS  (batch date / SFTP info)
# =============================================================================
def get_batch_date(source_system_cd: str) -> date:
    """Read BATCH_DTTM for the given SOURCE_SYSTEM_CD from ctl_dwh_batch_dttm."""
    if not CTL_BATCH_DTTM.exists():
        raise FileNotFoundError(f"Batch date control file not found: {CTL_BATCH_DTTM}")

    ctl = pd.read_sas(str(CTL_BATCH_DTTM), format="sas7bdat", encoding="latin1")
    ctl.columns = [str(c).upper().strip() for c in ctl.columns]
    ctl["SOURCE_SYSTEM_CD"] = ctl["SOURCE_SYSTEM_CD"].astype(str).str.strip()

    hit = ctl.loc[ctl["SOURCE_SYSTEM_CD"] == source_system_cd, "BATCH_DTTM"]
    if hit.empty:
        raise ValueError(f"SOURCE_SYSTEM_CD '{source_system_cd}' not found in {CTL_BATCH_DTTM}")
    return pd.Timestamp(hit.iloc[0]).date()


def get_sftp_info(host_desc: str):
    """Read one SFTP configuration row from ctl_dwh_sftp_info.

    Returns (sftp_id, sftp_pw, host_ip, host_key).
    """
    if not CTL_SFTP_INFO.exists():
        raise FileNotFoundError(f"SFTP control file not found: {CTL_SFTP_INFO}")

    ctl = pd.read_sas(str(CTL_SFTP_INFO), format="sas7bdat", encoding="latin1")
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
        raise RuntimeError(f"SFTP row for '{host_desc}' has blank values: {', '.join(empty_values)}")

    return sftp_id, sftp_pw, host_ip, host_key


# =============================================================================
# REPORT DATE  (BATCH_SOURCE in ctl_dwh_batch_dttm)
# =============================================================================
REPTDATE = get_batch_date(BATCH_SOURCE)
REPTMON  = REPTDATE.strftime("%m")
REPTDAY  = REPTDATE.strftime("%d")
REPTYY   = REPTDATE.strftime("%y")

# NOWK: exact-day match exactly as the original SAS SELECT(DAY(REPTDATE)):
#   WHEN (8) WK='1'; WHEN (15) WK='2'; WHEN (22) WK='3'; OTHERWISE WK='4'
NOWK = {8: "1", 15: "2", 22: "3"}.get(REPTDATE.day, "4")

# NOTE: SDD and WK1 are computed in the original SAS WHEN block but are never
# referenced anywhere else in the program, so they are not reproduced here.
# REPTYEAR (SAS macro variable) is likewise never referenced, so it is not derived.

RDATE = REPTDATE.strftime("%d/%m/%y")   # PUT(REPTDATE, DDMMYY8.)

# PROC FORMAT VALUE BANKFMT 33='PBB' 134='PFB'  -> implemented as BANK_FMT / fmt_BANKNO() below.

# =============================================================================
# INPUT / OUTPUT FILES  (derived from the report date)
# =============================================================================
# One file each serves both banks; split by ENTITY_CD at read time.
LOAN_FILE   = LOAN_DIR / f"loan{REPTMON}{NOWK}.sas7bdat"
LNNOTE_FILE = MNILN_DIR / f"enrh_ln_note_d{REPTDAY}.sas7bdat"
# LNCOMM_FILE = MNILN_DIR / f"enrh_ln_comm_d{REPTDAY}.sas7bdat"
LNCOMM_FILE = STG_DIR / "stg_ln_comtfile.sas7bdat"   # SAS: STG.STG_LN_COMTFILE

PBB_LNLISD_TXT  = OUTPUT_DIR / f"LOANLIST_TEXT_{REPTYY}{REPTMON}{REPTDAY}.txt"    # SAP.BANK.LOANLIST.TEXT (80 char)
PBB_LNLIST_TXT  = OUTPUT_DIR / f"LOANLIST_RPS_{REPTYY}{REPTMON}{REPTDAY}.txt"     # SAP.BANK.LOANLIST.RPS  (136 char)
PIBB_LNLISX_TXT = OUTPUT_DIR / f"ILOANLIST_TEXT_{REPTYY}{REPTMON}{REPTDAY}.txt"   # SAP.PIBB.LOANLIST.TEXT (80 char)
PIBB_LNLISR_TXT = OUTPUT_DIR / f"ILOANLIST_RPS_{REPTYY}{REPTMON}{REPTDAY}.txt"    # SAP.PIBB.LOANLIST.RPS  (136 char)

# Flat TEXT files: no date, no extension - these are the TEXT datasets sent by ask.py
# as LOANLIST / ILOANLIST.
PBB_LNLISD_TXT_FLAT  = OUTPUT_DIR / "LOANLIST"
PIBB_LNLISX_TXT_FLAT = OUTPUT_DIR / "ILOANLIST"

print(f"Report date  : {RDATE}")
print(f"Report month : {REPTMON}  Week: {NOWK}")

# =============================================================================
# FORMAT HELPERS
# =============================================================================

BANK_FMT = {33: 'PBB', 134: 'PFB'}
REPORT_LINE_PREFIX = 'P001'
AMOUNT_SINGLE_SEPARATOR = '---------------'
AMOUNT_DOUBLE_SEPARATOR = '==============='
PAGE_LINE_THRESHOLD = 55


def is_nan_float(value):
    """Return True only for float NaN values."""
    return isinstance(value, float) and math.isnan(value)

def fmt_BANKNO(BANKNO):
    """PROC FORMAT BANKFMT"""
    return BANK_FMT.get(BANKNO, str(BANKNO) if BANKNO is not None else '')

def fmt_comma15_2(val):
    """COMMA15.2 right-justified in 15 chars; missing prints '.' (SAS default)"""
    if val is None or is_nan_float(val):
        return '.'.rjust(15)
    return f"{val:,.2f}".rjust(15)

def fmt_comma5_2(val):
    """COMMA5.2 right-justified in 5 chars; missing prints '.' (SAS default)"""
    if val is None or is_nan_float(val):
        return '.'.rjust(5)
    return f"{val:,.2f}".rjust(5)


def _code_text(value) -> str:
    """Default (unformatted) PUT of a code field: text as-is; an integer-valued
    number prints without a trailing '.0' (1.0 -> '1'); missing prints blank."""
    if value is None or is_nan_float(value):
        return ''
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)

def fmt_z3(val):
    """Format numeric as Z3. (zero-padded 3 digits)"""
    if val is None:
        return '000'
    return str(int(val)).zfill(3)

def place_at(line_list, col, text):
    """
    Place text into line_list (1-indexed column).
    line_list is a mutable list of characters.
    """
    col0 = col - 1
    for i, ch in enumerate(text):
        pos = col0 + i
        if pos < len(line_list):
            line_list[pos] = ch
        else:
            while len(line_list) <= pos:
                line_list.append(' ')
            line_list[pos] = ch

def make_line(width=136):
    return [' '] * width

def finalize_line(line_list, width=136):
    s = ''.join(line_list)
    return s.ljust(width)[:width]


# ============================================================================
# SAS -> TEMPORARY PARQUET HELPERS
# (converted once per run, shared by PBB and PIBB, removed at end of program)
# ============================================================================
def sas_to_parquet(sas_path: Path, parquet_path: Path, tag: str) -> None:
    """Convert a .sas7bdat to Parquet in streaming chunks (schema-locked)."""
    print(f"  [{tag}] Converting {sas_path.name} -> {parquet_path.name} ...")
    writer = None
    schema = None
    total = 0
    rows_read = 0

    try:
        for chunk in pd.read_sas(sas_path, encoding="latin1", chunksize=CHUNK_ROWS):
            if ROW_LIMIT and rows_read >= ROW_LIMIT:
                break
            if ROW_LIMIT:
                chunk = chunk.iloc[: ROW_LIMIT - rows_read]
            rows_read += len(chunk)

            table = pa.Table.from_pandas(chunk, preserve_index=False)

            if schema is None:
                # Never lock a 'null' type inferred from a chunk that happened to be
                # blank for a text column - it would null out real values in later chunks.
                fields = [
                    pa.field(f.name, pa.string()) if pa.types.is_null(f.type) else f
                    for f in table.schema
                ]
                schema = pa.schema(fields)
                table = table.cast(schema, safe=False)
                writer = pq.ParquetWriter(parquet_path, schema, compression="snappy")
            else:
                cast_arrays = []
                for field in schema:
                    col = table.column(field.name)
                    if col.type != field.type:
                        try:
                            col = col.cast(field.type, safe=False)
                        except Exception as e:
                            print(f"  [{tag}] WARNING: cannot cast '{field.name}' "
                                  f"{col.type}->{field.type}: {e} - nulling")
                            col = pa.nulls(len(col), type=field.type)
                    cast_arrays.append(col)
                table = pa.Table.from_arrays(cast_arrays, schema=schema)

            writer.write_table(table)
            total += len(chunk)
            del chunk, table
            gc.collect()
    finally:
        if writer:
            writer.close()

    if writer is None:
        raise RuntimeError(f"[{tag}] {sas_path} contains no rows - nothing to convert")
    print(f"  [{tag}] Done - {total:,} rows converted.")


def _prepare_inputs(tmp_dir: Path) -> tuple:
    """Convert LOAN, LNNOTE and LNCOMM to temporary Parquet (once each).

    Returns (loan_parquet, lnnote_parquet, lncomm_parquet).
    """
    for label, path in (("LOAN", LOAN_FILE), ("LNNOTE", LNNOTE_FILE), ("LNCOMM", LNCOMM_FILE)):
        if not path.exists():
            raise FileNotFoundError(
                f"Expected {label} file not found: {path}\n"
                f"Derived from batch date {REPTDATE} with NOWK={NOWK}."
            )

    loan_parquet   = tmp_dir / f"{LOAN_FILE.stem}.parquet"
    lnnote_parquet = tmp_dir / f"{LNNOTE_FILE.stem}.parquet"
    lncomm_parquet = tmp_dir / f"{LNCOMM_FILE.stem}.parquet"

    sas_to_parquet(LOAN_FILE, loan_parquet, "LOAN")
    sas_to_parquet(LNNOTE_FILE, lnnote_parquet, "LNNOTE")
    sas_to_parquet(LNCOMM_FILE, lncomm_parquet, "LNCOMM")
    return loan_parquet, lnnote_parquet, lncomm_parquet


# =============================================================================
# DATA PREPARATION (shared logic for both PBB and PIBB)
# =============================================================================

# def cache_inputs_to_parquet(loan_dir: Path, loan_prefix: str, lnnote_file: Path,
#                              lncomm_file: Path, cache_dir: Path, tag: str):
#     """
#     STAGE 1 — Resolve the latest LOAN file and convert all three SAS inputs
#     (LOAN / LNNOTE / LNCOMM) to Parquet, with freshness checks, before any
#     report data is built. No merging/sorting happens here.
#     Returns: wk, rdate, reptmon, reptyear, loan_cache, lnnote_cache, lncomm_cache
#     """
#     wk, rdate, reptmon, reptyear = get_report_vars()

#     print(f"\n[{tag}] Report date derived: {rdate} (REPTMON={reptmon}, NOWK={wk})")

#     print(f"[{tag}] Resolving latest LOAN file (suffix format mmwyy)...")
#     loan_path = get_latest_file(loan_dir, prefix=loan_prefix)
#     print(f"  [{tag}] LOAN file selected: {loan_path.name}")

#     loan_cache   = cache_dir / f"{loan_path.stem}.parquet"
#     lnnote_cache = cache_dir / "lnnote.parquet"
#     lncomm_cache = cache_dir / "lncomm.parquet"

#     print(f"[{tag}] Caching SAS inputs to Parquet (if needed)...")
#     ensure_parquet_cache(loan_path, loan_cache, f"{tag}-LOAN")
#     ensure_parquet_cache(lnnote_file, lnnote_cache, f"{tag}-LNNOTE")
#     ensure_parquet_cache(lncomm_file, lncomm_cache, f"{tag}-LNCOMM")

#     return wk, rdate, reptmon, reptyear, loan_cache, lnnote_cache, lncomm_cache


def build_lnnote_datasets(loan_parquet: Path, lnnote_parquet: Path,
                          lncomm_parquet: Path, entity_op: str,
                          comm_ranges: tuple):
    """
    Read the temporary Parquet files (already filtered to one bank by ENTITY_CD) and replicate:
      4. PROC SORT LNNOTE (KEEP=ACCTNO NOTENO BANKNO STATE) BY ACCTNO NOTENO
      5. PROC SORT LOAN BY ACCTNO NOTENO
      6. MERGE LOAN + LNNOTE by ACCTNO NOTENO, keep IF ACCTYPE='LN' -> LNOTE
      7. PROC SORT LNOTE BY ACCTNO COMMNO
      8. PROC SORT LNCOMM BY ACCTNO COMMNO
      9. MERGE LNOTE + LNCOMM by ACCTNO COMMNO, keep if A -> NOTE1
     10. NOTE2 = NOTE1 filtered by CUSTCD and SECTORCD rules
     11. PROC SORT NOTE1 -> LNNOTE1 BY BRANCH FISSPURP CUSTCD ACCTNO
     12. PROC SORT NOTE2 -> LNNOTE2 BY BRANCH SECTORCD CUSTCD ACCTNO

    entity_op: '<>' for PBB (ENTITY_CD != 'PIBB'), '=' for PIBB (ENTITY_CD = 'PIBB').
    Returns: lnnote1 (polars df), lnnote2 (polars df)
    comm_ranges: ((lo, hi), ...) ACCTNO ranges accepted for LNCOMM rows that have
                 no matching LNNOTE key for this bank (LNCOMM has no ENTITY_CD).
    """
    # null ENTITY_CD is treated as blank, so it stays with PBB
    entity_cond = f"TRIM(COALESCE(CAST(ENTITY_CD AS VARCHAR), '')) {entity_op} 'PIBB'"

    con = duckdb.connect()

    # LNNOTE: KEEP=ACCTNO NOTENO BANKNO STATE, sorted BY ACCTNO NOTENO
    # lnnote_df = con.execute(f"""
    #     SELECT ACCTNO, NOTENO, BANKNO, STATE
    #     FROM read_parquet('{lnnote_parquet.as_posix()}')
    #     WHERE {entity_cond}
    #     ORDER BY ACCTNO, NOTENO
    # """).pl()
    lnnote_df = con.execute(f"""
        SELECT ACCTNO, NOTENO, BANKNO, STATE
        FROM read_parquet('{lnnote_parquet.as_posix()}')
        WHERE {entity_cond}
    """).pl()

    # LOAN sorted BY ACCTNO NOTENO
    # loan_df = con.execute(f"""
    #     SELECT *
    #     FROM read_parquet('{loan_parquet.as_posix()}')
    #     WHERE {entity_cond}
    #     ORDER BY ACCTNO, NOTENO
    # """).pl()
    loan_df = con.execute(f"""
        SELECT *
        FROM read_parquet('{loan_parquet.as_posix()}')
        WHERE {entity_cond}
    """).pl()

    con.close()

    # MERGE LOAN + LNNOTE by ACCTNO NOTENO, IF ACCTYPE='LN'
    merged = loan_df.join(lnnote_df, on=['ACCTNO', 'NOTENO'], how='left', suffix='_note')

    if 'BANKNO_note' in merged.columns:
        merged = merged.with_columns([
            pl.when(pl.col('BANKNO_note').is_not_null()).then(pl.col('BANKNO_note')).otherwise(pl.col('BANKNO')).alias('BANKNO')
        ]).drop('BANKNO_note')
    if 'STATE_note' in merged.columns:
        merged = merged.with_columns([
            pl.when(pl.col('STATE_note').is_not_null()).then(pl.col('STATE_note')).otherwise(pl.col('STATE')).alias('STATE')
        ]).drop('STATE_note')

    # # Handle NAME: if it came from LNNOTE (with suffix _note), rename/coalesce
    # if 'NAME_note' in merged.columns:
    #     if 'NAME' in merged.columns:
    #         # If LOAN also has NAME, use LNNOTE's if not null, else LOAN's
    #         merged = merged.with_columns([
    #             pl.when(pl.col('NAME_note').is_not_null())
    #             .then(pl.col('NAME_note'))
    #             .otherwise(pl.col('NAME'))
    #             .alias('NAME')
    #         ]).drop('NAME_note')
    #     else:
    #         # LOAN lacks NAME, so simply rename
    #         merged = merged.rename({'NAME_note': 'NAME'})

    # Rename SECTOR -> SECTORCD and CUSTCODE -> CUSTCD if they exist
    if 'SECTOR' in merged.columns and 'SECTORCD' not in merged.columns:
        merged = merged.rename({'SECTOR': 'SECTORCD'})
    if 'CUSTCODE' in merged.columns and 'CUSTCD' not in merged.columns:
        merged = merged.rename({'CUSTCODE': 'CUSTCD'})

    # IF ACCTYPE = 'LN';
    # If the ACCTYPE column is absent from the loan parquet, LN accounts are identified
    # by the ACCTNO range (2000000000-2999999999; OD/CA accounts are 3000000000-3999999999).
    if 'ACCTYPE' in merged.columns:
        merged = merged.filter(pl.col('ACCTYPE').cast(pl.Utf8).str.strip_chars() == 'LN')
    else:
        merged = merged.filter(pl.col('ACCTNO').is_between(2000000000, 2999999999))

    # lnote = merged.filter(pl.col('ACCTYPE') == 'LN').select([
    # lnote = merged.select([
    #     'BANKNO', 'BRANCH', 'ACCTNO', 'NOTENO', 'NAME', 'BALANCE',
    #     'SECTORCD', 'CUSTCD', 'INTRATE', 'NTBRCH', 'COMMNO', 'LIABCODE',
    #     'APPRLIMT', 'FISSPURP', 'STATE'
    # ]).sort(['ACCTNO', 'COMMNO'])

    lnote = merged.select([
        'BANKNO', 'BRANCH', 'ACCTNO', 'NOTENO', 'NAME', 'BALANCE',
        'SECTORCD', 'CUSTCD', 'INTRATE', 'COMMNO', 'LIABCODE',
        'APPRLIMT', 'FISSPURP', 'STATE'
    ])
    # .sort(['ACCTNO', 'COMMNO'])

    del merged, loan_df, lnnote_df
    gc.collect()

    # con2 = duckdb.connect()
    # lncomm = con2.execute(f"""
    #     SELECT * FROM read_parquet('{lncomm_parquet.as_posix()}')
    #     WHERE {entity_cond}
    #     ORDER BY ACCTNO, COMMNO
    # """).pl()
    # con2.close()
    # LNCOMM has no ENTITY_CD. Keep a commitment when its (ACCTNO, COMMNO) exists in
    # this bank's LNNOTE (A and B), or when it has no match there (A and not B) and
    # ACCTNO falls inside this bank's account range.
    range_cond = " OR ".join(
        f"(c.ACCTNO BETWEEN {lo} AND {hi})" for lo, hi in comm_ranges
    )
    con2 = duckdb.connect()
    lncomm = con2.execute(f"""
        WITH bank_keys AS (
            SELECT DISTINCT ACCTNO, COMMNO
            FROM read_parquet('{lnnote_parquet.as_posix()}')
            WHERE {entity_cond}
        )
        SELECT c.ACCTNO, c.COMMNO, c.CCOLLTRL
        FROM read_parquet('{lncomm_parquet.as_posix()}') c
        LEFT JOIN bank_keys b
               ON c.ACCTNO = b.ACCTNO AND c.COMMNO = b.COMMNO
        WHERE b.ACCTNO IS NOT NULL
           OR ({range_cond})
    """).pl()
    con2.close()

    note1 = lnote.join(lncomm, on=['ACCTNO', 'COMMNO'], how='left', suffix='_comm')

    # for col in ['BANKNO', 'BRANCH', 'NOTENO', 'NAME', 'BALANCE', 'SECTORCD', 'CUSTCD',
    #             'INTRATE', 'NTBRCH', 'LIABCODE', 'APPRLIMT', 'FISSPURP', 'STATE']:
    for col in ['BANKNO', 'BRANCH', 'NOTENO', 'NAME', 'BALANCE', 'SECTORCD', 'CUSTCD',
                'INTRATE', 'LIABCODE', 'APPRLIMT', 'FISSPURP', 'STATE']:
        comm_col = f"{col}_comm"
        if comm_col in note1.columns:
            note1 = note1.with_columns(
                pl.when(pl.col(comm_col).is_not_null()).then(pl.col(comm_col)).otherwise(pl.col(col)).alias(col)
            ).drop(comm_col)

    # note1_cols = ['BANKNO', 'BRANCH', 'ACCTNO', 'NOTENO', 'NAME', 'APPRLIMT', 'BALANCE',
    #               'SECTORCD', 'CUSTCD', 'STATE', 'INTRATE', 'NTBRCH', 'COMMNO', 'LIABCODE',
    #               'CCOLLTRL', 'FISSPURP']
    note1_cols = ['BANKNO', 'BRANCH', 'ACCTNO', 'NOTENO', 'NAME', 'APPRLIMT', 'BALANCE',
                  'SECTORCD', 'CUSTCD', 'STATE', 'INTRATE', 'COMMNO', 'LIABCODE',
                  'CCOLLTRL', 'FISSPURP']
    note1 = note1.select([c for c in note1_cols if c in note1.columns])

    del lnote, lncomm
    gc.collect()

    # IF CUSTCD NOT IN ('77','78','95','96') AND (SUBSTR(SECTORCD,1,1)='5' OR SECTORCD='8310')
    # CUSTCD is numeric (Float64), so it is compared as a number; a missing CUSTCD is
    # never IN the list, so it is kept (as in SAS).
    note2 = note1.filter(
        (~pl.col('CUSTCD').cast(pl.Float64, strict=False).fill_null(-1.0).is_in([77.0, 78.0, 95.0, 96.0])) &
        (
            pl.col('SECTORCD').cast(pl.Utf8).str.starts_with('5') |
            (pl.col('SECTORCD').cast(pl.Utf8) == '8310')
        )
    )

    lnnote1 = note1.sort(['BRANCH', 'FISSPURP', 'CUSTCD', 'ACCTNO', 'COMMNO', 'NOTENO'])
    lnnote2 = note2.sort(['BRANCH', 'SECTORCD', 'CUSTCD', 'ACCTNO', 'COMMNO', 'NOTENO'])

    del note1, note2
    gc.collect()

    return lnnote1, lnnote2

# =============================================================================
# WRITE LNLISD / LNLISX  (text data file, 80-char fixed)
# =============================================================================

# def write_lnlisd(lnnote1: pl.DataFrame, output_path: Path):
#     """
#     Write the text data file equivalent to FILE LNLISD/LNLISX.
#     Only rows where BALANCE>0 OR APPRLIMT>0.
#     PUT @001 BRANCH 3. @004 ACCTNO 10. @014 NOTENO 5.
#         @020 APPRLIMT COMMA15.2 @040 BALANCE COMMA15.2
#     Fixed record length 80.
#     """
#     filtered = lnnote1.filter(
#         (pl.col('BALANCE') > 0) | (pl.col('APPRLIMT') > 0)
#     )

#     lines = []
#     for row in filtered.iter_rows(named=True):
#         line = [' '] * 80

#         BRANCH = str(int(row['BRANCH'])).rjust(3)[:3] if row['BRANCH'] is not None else '   '
#         ACCTNO = str(int(row['ACCTNO'])).rjust(10)[:10] if row['ACCTNO'] is not None else ' ' * 10
#         NOTENO = str(int(row['NOTENO'])).rjust(5)[:5] if row['NOTENO'] is not None else '     '

#         bal  = row['BALANCE'] if row['BALANCE'] is not None else 0.0
#         appr = row['APPRLIMT'] if row['APPRLIMT'] is not None else 0.0

#         APPRLIMT_str = fmt_comma15_2(appr)
#         BALANCE_str  = fmt_comma15_2(bal)

#         place_at(line, 1, BRANCH)
#         place_at(line, 4, ACCTNO)
#         place_at(line, 14, NOTENO)
#         place_at(line, 20, APPRLIMT_str)
#         place_at(line, 40, BALANCE_str)

#         lines.append(finalize_line(line, 80))

#     with open(output_path, 'w', encoding='ascii', errors='replace') as f:
#         for ln in lines:
#             f.write(ln + '\n')

def _fmt_int(value, width: int) -> str:
    """Numeric PUT with a w. format (e.g. 3., 10., 12.): right-justified.
    A missing value prints as '.' right-justified (SAS default)."""
    if value is None or is_nan_float(value):
        return '.'.rjust(width)
    return str(int(value)).rjust(width)[:width]


def write_lnlisd(lnnote1: pl.DataFrame, output_path: Path, is_pbb: bool):
    """
    Write the text data file equivalent to FILE LNLISD (PBB) / LNLISX (PIBB).
    PUT @001 BRANCH 3. @004 ACCTNO 10. @014 NOTENO 5.
        @020 APPRLIMT COMMA15.2 @040 BALANCE COMMA15.2
    Fixed record length 80.

    PBB : IF BALANCE > 0 OR APPRLIMT > 0; missing BALANCE/APPRLIMT set to 0.
    PIBB: every row is written; no filter and no missing-to-0 step in the original
          (missing values print as '.').
    """
    data = lnnote1
    if is_pbb:
        data = lnnote1.filter(
            (pl.col('BALANCE') > 0) | (pl.col('APPRLIMT') > 0)
        ).with_columns(
            pl.col('BALANCE').fill_null(0),
            pl.col('APPRLIMT').fill_null(0),
        )

    with open(output_path, 'w', encoding='ascii', errors='replace') as f:
        for row in data.iter_rows(named=True):
            line = make_line(80)
            place_at(line, 1,  _fmt_int(row['BRANCH'], 3))
            place_at(line, 4,  _fmt_int(row['ACCTNO'], 10))
            place_at(line, 14, _fmt_int(row['NOTENO'], 5))
            place_at(line, 20, fmt_comma15_2(row['APPRLIMT']))
            place_at(line, 40, fmt_comma15_2(row['BALANCE']))
            f.write(finalize_line(line, 80) + '\n')

# =============================================================================
# RPS REPORT GENERATION HELPERS
# =============================================================================

def make_brno(BRANCH):
    """Compute BRNO from BRANCH number (matching SAS SELECT logic)."""
    b = int(BRANCH)
    if b < 10:
        return f"BR0{b}"
    if b < 100:
        return f"BR{b}"
    return f"B{b}"

def write_newpage_fiss(f, pagecnt, BRANCH, BANKNO, rdate, is_first_BRANCH, pbb_title, line_width=136):
    """Write a new page header for FISS Purpose report. Returns updated pagecnt."""
    pagecnt += 1

    line = make_line(line_width)
    place_at(line, 1, 'E255')
    f.write(finalize_line(line, line_width) + '\n')

    if is_first_BRANCH:
        brno = make_brno(BRANCH)
        line = make_line(line_width)
        place_at(line, 1, 'P000PBBEDPPBBEDP')
        place_at(line, 133, brno)
        f.write(finalize_line(line, line_width) + '\n')

    line = make_line(line_width)
    place_at(line, 1, 'P000REPORT NO :  LOANLIST')
    place_at(line, 44, pbb_title)
    place_at(line, 122, f'PAGE NO : {pagecnt}')
    f.write(finalize_line(line, line_width) + '\n')

    BANKNO_fmt = fmt_BANKNO(BANKNO)
    BRANCH_z3  = fmt_z3(BRANCH)
    line = make_line(line_width)
    place_at(line, 1, 'P001BRANCH    :  ')
    place_at(line, 18, BANKNO_fmt)
    place_at(line, 22, BRANCH_z3)
    place_at(line, 31, f'LOAN LISTING BY FISS PURPOSE CODE (FOR ALL CUSTCODES) {rdate}')
    f.write(finalize_line(line, line_width) + '\n')

    for _ in range(2):
        line = make_line(line_width)
        place_at(line, 1, REPORT_LINE_PREFIX)
        f.write(finalize_line(line, line_width) + '\n')

    line = make_line(line_width)
    place_at(line, 1, REPORT_LINE_PREFIX)
    place_at(line, 62, 'APPROVED')
    place_at(line, 76, 'OUTSTANDING')
    place_at(line, 88, 'FISS PURPOSE')
    place_at(line, 101, 'SECTOR')
    place_at(line, 108, 'CUST')
    place_at(line, 114, 'STATE')
    place_at(line, 120, 'INT')
    place_at(line, 126, 'COLL')
    place_at(line, 131, 'COLL')
    f.write(finalize_line(line, line_width) + '\n')

    line = make_line(line_width)
    place_at(line, 1, REPORT_LINE_PREFIX)
    place_at(line, 10, 'A/C NO.')
    place_at(line, 19, 'NOTE NO.')
    place_at(line, 29, 'NAME OF CUSTOMER')
    place_at(line, 65, 'LIMIT')
    place_at(line, 80, 'BALANCE')
    place_at(line, 90, 'CODE')
    place_at(line, 101, 'CODE')
    place_at(line, 108, 'CODE')
    place_at(line, 114, 'CODE')
    place_at(line, 120, 'RATE')
    place_at(line, 126, 'NOTE')
    place_at(line, 131, 'COMM')
    f.write(finalize_line(line, line_width) + '\n')

    line = make_line(line_width)
    place_at(line, 1, REPORT_LINE_PREFIX)
    place_at(line, 5, '-' * 40)
    place_at(line, 45, '-' * 40)
    place_at(line, 85, '-' * 40)
    place_at(line, 125, '-' * 10)
    f.write(finalize_line(line, line_width) + '\n')

    for _ in range(2):
        line = make_line(line_width)
        place_at(line, 1, REPORT_LINE_PREFIX)
        f.write(finalize_line(line, line_width) + '\n')

    return pagecnt

def write_newpage_sector(f, pagecnt, BRANCH, BANKNO, rdate, is_first_BRANCH, pbb_title, line_width=136):
    """Write a new page header for Sector/Construction report. Returns updated pagecnt."""
    pagecnt += 1

    line = make_line(line_width)
    place_at(line, 1, 'E255')
    f.write(finalize_line(line, line_width) + '\n')

    if is_first_BRANCH:
        brno = make_brno(BRANCH)
        line = make_line(line_width)
        place_at(line, 1, 'P000PBBEDPPBBEDP')
        place_at(line, 133, brno)
        f.write(finalize_line(line, line_width) + '\n')

    line = make_line(line_width)
    place_at(line, 1, 'P000REPORT NO :  LOANLIST')
    place_at(line, 44, pbb_title)
    place_at(line, 122, f'PAGE NO : {pagecnt}')
    f.write(finalize_line(line, line_width) + '\n')

    BANKNO_fmt = fmt_BANKNO(BANKNO)
    BRANCH_z3  = fmt_z3(BRANCH)
    line = make_line(line_width)
    place_at(line, 1, 'P001BRANCH    :  ')
    place_at(line, 18, BANKNO_fmt)
    place_at(line, 22, BRANCH_z3)
    place_at(line, 36, 'LOAN LISTING BY CONSTRUCTION (SECTCODE 5001-5999) AND')
    f.write(finalize_line(line, line_width) + '\n')

    line = make_line(line_width)
    place_at(line, 30, f'REAL ESTATE (SECTCODE 8310) FOR NON-INDI. CUSTOMER FOR {rdate}')
    f.write(finalize_line(line, line_width) + '\n')

    line = make_line(line_width)
    place_at(line, 1, REPORT_LINE_PREFIX)
    f.write(finalize_line(line, line_width) + '\n')

    line = make_line(line_width)
    place_at(line, 1, REPORT_LINE_PREFIX)
    place_at(line, 62, 'APPROVED')
    place_at(line, 76, 'OUTSTANDING')
    place_at(line, 88, 'FISS PURPOSE')
    place_at(line, 101, 'SECTOR')
    place_at(line, 108, 'CUST')
    place_at(line, 114, 'STATE')
    place_at(line, 120, 'INT')
    place_at(line, 126, 'COLL')
    place_at(line, 131, 'COLL')
    f.write(finalize_line(line, line_width) + '\n')

    line = make_line(line_width)
    place_at(line, 1, REPORT_LINE_PREFIX)
    place_at(line, 10, 'A/C NO.')
    place_at(line, 19, 'NOTE NO.')
    place_at(line, 29, 'NAME OF CUSTOMER')
    place_at(line, 65, 'LIMIT')
    place_at(line, 80, 'BALANCE')
    place_at(line, 90, 'CODE')
    place_at(line, 101, 'CODE')
    place_at(line, 108, 'CODE')
    place_at(line, 114, 'CODE')
    place_at(line, 120, 'RATE')
    place_at(line, 126, 'NOTE')
    place_at(line, 131, 'COMM')
    f.write(finalize_line(line, line_width) + '\n')

    line = make_line(line_width)
    place_at(line, 1, REPORT_LINE_PREFIX)
    place_at(line, 5, '-' * 40)
    place_at(line, 45, '-' * 40)
    place_at(line, 85, '-' * 40)
    place_at(line, 125, '-' * 10)
    f.write(finalize_line(line, line_width) + '\n')

    for _ in range(2):
        line = make_line(line_width)
        place_at(line, 1, REPORT_LINE_PREFIX)
        f.write(finalize_line(line, line_width) + '\n')

    return pagecnt

def write_data_row(f, row, line_width=136):
    """Write a single data detail row to the RPS report file."""
    line = make_line(line_width)
    place_at(line, 1, REPORT_LINE_PREFIX)

    NAME     = str(row['NAME'])[:26] if row['NAME'] is not None else ''
    FISSPURP = str(row['FISSPURP'])[:4].rjust(4) if row['FISSPURP'] is not None else '    '
    SECTORCD = str(row['SECTORCD'])[:4].rjust(4) if row['SECTORCD'] is not None else '    '
    STATE    = str(row['STATE'])[:3].rjust(3)    if row['STATE']    is not None else '   '

    place_at(line, 5, _fmt_int(row['ACCTNO'], 12))
    place_at(line, 19, _fmt_int(row['NOTENO'], 8))
    place_at(line, 29, NAME)
    place_at(line, 55, fmt_comma15_2(row['APPRLIMT']))
    place_at(line, 72, fmt_comma15_2(row['BALANCE']))
    place_at(line, 90, FISSPURP)
    place_at(line, 101, SECTORCD)
    place_at(line, 108, _fmt_int(row['CUSTCD'], 4))
    place_at(line, 114, STATE)
    place_at(line, 120, fmt_comma5_2(row['INTRATE']))
    place_at(line, 126, _code_text(row['LIABCODE']))
    place_at(line, 131, _code_text(row['CCOLLTRL']))

    f.write(finalize_line(line, line_width) + '\n')

def write_blank_p001(f, line_width=136):
    line = make_line(line_width)
    place_at(line, 1, REPORT_LINE_PREFIX)
    f.write(finalize_line(line, line_width) + '\n')

def write_subtotal_fiss(f, FISSPURP, bnmamt, line_width=136):
    """Write subtotal lines for FISS Purpose."""
    line = make_line(line_width)
    place_at(line, 1, REPORT_LINE_PREFIX)
    place_at(line, 72, AMOUNT_SINGLE_SEPARATOR)
    f.write(finalize_line(line, line_width) + '\n')

    line = make_line(line_width)
    place_at(line, 1, REPORT_LINE_PREFIX)
    fisp_str = str(FISSPURP) if FISSPURP is not None else ''
    place_at(line, 37, f'SUBTOTAL FOR FISS PURPOSE {fisp_str}')
    place_at(line, 72, fmt_comma15_2(bnmamt))
    f.write(finalize_line(line, line_width) + '\n')

    line = make_line(line_width)
    place_at(line, 1, REPORT_LINE_PREFIX)
    place_at(line, 72, AMOUNT_DOUBLE_SEPARATOR)
    f.write(finalize_line(line, line_width) + '\n')

    write_blank_p001(f, line_width)

def write_subtotal_sector(f, SECTORCD, bnmamt, line_width=136):
    """Write subtotal lines for Sector Code."""
    line = make_line(line_width)
    place_at(line, 1, REPORT_LINE_PREFIX)
    place_at(line, 72, AMOUNT_SINGLE_SEPARATOR)
    f.write(finalize_line(line, line_width) + '\n')

    line = make_line(line_width)
    place_at(line, 1, REPORT_LINE_PREFIX)
    sect_str = str(SECTORCD) if SECTORCD is not None else ''
    place_at(line, 37, f'SUBTOTAL FOR SECTOR {sect_str}')
    place_at(line, 72, fmt_comma15_2(bnmamt))
    f.write(finalize_line(line, line_width) + '\n')

    line = make_line(line_width)
    place_at(line, 1, REPORT_LINE_PREFIX)
    place_at(line, 72, AMOUNT_DOUBLE_SEPARATOR)
    f.write(finalize_line(line, line_width) + '\n')

    write_blank_p001(f, line_width)

def write_grand_total(f, brchamt, line_width=136):
    """Write grand total lines for BRANCH."""
    line = make_line(line_width)
    place_at(line, 1, REPORT_LINE_PREFIX)
    place_at(line, 72, AMOUNT_SINGLE_SEPARATOR)
    f.write(finalize_line(line, line_width) + '\n')

    line = make_line(line_width)
    place_at(line, 1, REPORT_LINE_PREFIX)
    place_at(line, 37, 'GRAND TOTAL FOR BRANCH')
    place_at(line, 72, fmt_comma15_2(brchamt))
    f.write(finalize_line(line, line_width) + '\n')

    line = make_line(line_width)
    place_at(line, 1, REPORT_LINE_PREFIX)
    place_at(line, 72, AMOUNT_DOUBLE_SEPARATOR)
    f.write(finalize_line(line, line_width) + '\n')

    write_blank_p001(f, line_width)

# =============================================================================
# GROUPED REPORT WRITER — DECOMPOSED HELPERS
# (Kept flat / delegated to module-level helpers to satisfy SonarQube
#  Cognitive Complexity <= 15.)
# =============================================================================

def _derive_group_status(current_row, next_row, previous_BRANCH, previous_group, group_field):
    """Determine boundary flags for the current row relative to its neighbours."""
    BRANCH      = current_row['BRANCH']
    group_value = current_row[group_field]

    is_first_BRANCH = BRANCH != previous_BRANCH
    is_first_group  = is_first_BRANCH or (group_value != previous_group)
    is_last_BRANCH  = (next_row is None) or (next_row['BRANCH'] != BRANCH)
    is_last_group   = (
        (next_row is None)
        or (next_row[group_field] != group_value)
        or (next_row['BRANCH'] != BRANCH)
    )
    return BRANCH, group_value, is_first_BRANCH, is_first_group, is_last_BRANCH, is_last_group


def _start_new_page(f, pagecnt, BRANCH, BANKNO, rdate, is_first_page,
                    pbb_title, line_width, newpage_writer):
    """Call the appropriate newpage_writer and return updated (pagecnt, linecnt)."""
    pagecnt = newpage_writer(
        f, pagecnt, BRANCH, BANKNO, rdate, is_first_page, pbb_title, line_width
    )
    return pagecnt, 11


def _handle_BRANCH_open(f, BRANCH, BANKNO, rdate,
                        pbb_title, line_width, newpage_writer):
    """
    Actions taken when entering a new BRANCH: reset page/BRANCH accumulator,
    emit the first page header for this BRANCH. Returns (pagecnt, linecnt, brchamt).
    """
    brchamt = 0.0
    pagecnt, linecnt = _start_new_page(
        f, 0, BRANCH, BANKNO, rdate, True,
        pbb_title, line_width, newpage_writer
    )
    return pagecnt, linecnt, brchamt


def _handle_page_overflow(f, pagecnt, linecnt, BRANCH, BANKNO, rdate,
                          pbb_title, line_width, newpage_writer):
    """Emit a new page header when the current page is full."""
    if linecnt > PAGE_LINE_THRESHOLD:
        pagecnt, linecnt = _start_new_page(
            f, pagecnt, BRANCH, BANKNO, rdate, False,
            pbb_title, line_width, newpage_writer
        )
    return pagecnt, linecnt


def _handle_group_close(f, pagecnt, linecnt, group_value, bnmamt,
                        BRANCH, BANKNO, rdate, pbb_title, line_width,
                        newpage_writer, subtotal_writer):
    """Emit the group subtotal (4 lines), then check for page overflow."""
    subtotal_writer(f, group_value, bnmamt, line_width)
    linecnt += 4
    pagecnt, linecnt = _handle_page_overflow(
        f, pagecnt, linecnt, BRANCH, BANKNO, rdate,
        pbb_title, line_width, newpage_writer
    )
    return pagecnt, linecnt


# def _handle_BRANCH_close(f, pagecnt, linecnt, brchamt,
#                          BRANCH, BANKNO, rdate, pbb_title, line_width,
#                          newpage_writer):
#     """Emit the BRANCH grand total (4 lines), then check for page overflow."""
#     write_grand_total(f, brchamt, line_width)
#     linecnt += 4
#     pagecnt, linecnt = _handle_page_overflow(
#         f, pagecnt, linecnt, BRANCH, BANKNO, rdate,
#         pbb_title, line_width, newpage_writer
#     )
#     return pagecnt, linecnt

def _handle_BRANCH_close(f, pagecnt, linecnt, brchamt,
                         BRANCH, BANKNO, rdate, pbb_title, line_width,
                         newpage_writer):
    """Emit the BRANCH grand total (4 lines).

    The original SAS has no page-overflow check after the grand total
    (RETURN follows immediately), so none is made here either.
    """
    write_grand_total(f, brchamt, line_width)
    linecnt += 4
    return pagecnt, linecnt

# =============================================================================
# WRITE RPS REPORT — SHARED GROUPED WRITER
# =============================================================================

def _write_lnlist_grouped(rows, rdate, output_path, pbb_title, mode, line_width,
                          group_field, newpage_writer, subtotal_writer):
    """Shared writer for grouped RPS output (FISS purpose / Sector code variants)."""
    n           = len(rows)
    linecnt     = 0
    pagecnt     = 0
    brchamt     = 0.0
    bnmamt      = 0.0
    prev_BRANCH = None
    prev_group  = None

    with open(output_path, mode, encoding='ascii', errors='replace') as f:
        for idx, row in enumerate(rows):
            BALANCE  = row['BALANCE'] if row['BALANCE'] is not None else 0.0
            next_row = rows[idx + 1] if idx + 1 < n else None
            BANKNO   = row['BANKNO']

            (
                BRANCH,
                group_value,
                is_first_BRANCH,
                is_first_group,
                is_last_BRANCH,
                is_last_group,
            ) = _derive_group_status(row, next_row, prev_BRANCH, prev_group, group_field)

            if is_first_BRANCH:
                pagecnt, linecnt, brchamt = _handle_BRANCH_open(
                    f, BRANCH, BANKNO, rdate,
                    pbb_title, line_width, newpage_writer
                )

            if is_first_group:
                bnmamt = 0.0

            brchamt += BALANCE
            bnmamt  += BALANCE

            write_data_row(f, row, line_width)
            linecnt += 1

            pagecnt, linecnt = _handle_page_overflow(
                f, pagecnt, linecnt, BRANCH, BANKNO, rdate,
                pbb_title, line_width, newpage_writer
            )

            if is_last_group:
                pagecnt, linecnt = _handle_group_close(
                    f, pagecnt, linecnt, group_value, bnmamt,
                    BRANCH, BANKNO, rdate, pbb_title, line_width,
                    newpage_writer, subtotal_writer
                )

            if is_last_BRANCH:
                pagecnt, linecnt = _handle_BRANCH_close(
                    f, pagecnt, linecnt, brchamt,
                    BRANCH, BANKNO, rdate, pbb_title, line_width,
                    newpage_writer
                )

            prev_BRANCH = BRANCH
            prev_group  = group_value

# =============================================================================
# WRITE RPS REPORT - FISS PURPOSE (LNNOTE1)
# =============================================================================

def write_lnlist_fiss(lnnote1: pl.DataFrame, rdate: str, output_path: Path,
                      pbb_title: str, mode: str = 'w', line_width: int = 136):
    """
    Write LNLIST RPS report grouped by BRANCH / FISSPURP / CUSTCD / ACCTNO.
    Equivalent to the first DATA _NULL_ block.
    """
    _write_lnlist_grouped(
        rows=lnnote1.to_dicts(),
        rdate=rdate,
        output_path=output_path,
        pbb_title=pbb_title,
        mode=mode,
        line_width=line_width,
        group_field='FISSPURP',
        newpage_writer=write_newpage_fiss,
        subtotal_writer=write_subtotal_fiss
    )

# =============================================================================
# WRITE RPS REPORT - SECTOR CODE (LNNOTE2)
# =============================================================================

def write_lnlist_sector(lnnote2: pl.DataFrame, rdate: str, output_path: Path,
                        pbb_title: str, mode: str = 'a', line_width: int = 136):
    """
    Write LNLIST RPS report grouped by BRANCH / SECTORCD / CUSTCD / ACCTNO.
    Equivalent to the second DATA _NULL_ block (FILE LNLIST MOD).
    """
    _write_lnlist_grouped(
        rows=lnnote2.to_dicts(),
        rdate=rdate,
        output_path=output_path,
        pbb_title=pbb_title,
        mode=mode,
        line_width=line_width,
        group_field='SECTORCD',
        newpage_writer=write_newpage_sector,
        subtotal_writer=write_subtotal_sector
    )

# =============================================================================
# BANK CONFIGURATION
# =============================================================================
@dataclass(frozen=True)
class BankConfig:
    bank_code: str
    entity_op: str          # '<>' for PBB (ENTITY_CD != 'PIBB'), '=' for PIBB (ENTITY_CD = 'PIBB')
    comm_ranges: tuple      # ACCTNO ranges accepted for LNCOMM rows with no LNNOTE match
    bank_title: str
    lnlisd_txt: Path        # LNLISD / LNLISX  (80 char text data file)
    lnlist_txt: Path        # LNLIST / LNLISR  (136 char RPS report)
    lnlisd_flat: Path       # flat TEXT file, no date / no extension
    remote_name: str        # remote filename on the eCCRIS server


BANKS = [
    BankConfig(
        bank_code   = "PBB",
        entity_op   = "<>",
        comm_ranges = ((2000000000, 2899999999), (8000000000, 8899999999)),
        bank_title  = 'P U B L I C   B A N K   B E R H A D',
        lnlisd_txt  = PBB_LNLISD_TXT,
        lnlist_txt  = PBB_LNLIST_TXT,
        lnlisd_flat = PBB_LNLISD_TXT_FLAT,
        remote_name = "LOANLIST",
    ),
    BankConfig(
        bank_code   = "PIBB",
        entity_op   = "=",
        comm_ranges = ((2900000000, 2999999999), (8900000000, 8999999999)),
        bank_title  = 'P U B L I C   I S L A M I C   B A N K   B E R H A D',
        lnlisd_txt  = PIBB_LNLISX_TXT,
        lnlist_txt  = PIBB_LNLISR_TXT,
        lnlisd_flat = PIBB_LNLISX_TXT_FLAT,
        remote_name = "ILOANLIST",
    ),
]

# =============================================================================
# MAIN: ONE BANK
# =============================================================================

def run_bank(cfg: BankConfig, loan_parquet: Path, lnnote_parquet: Path,
             lncomm_parquet: Path) -> bool:
    """
    Process one bank (PBB / PIBB). Inputs are the temporary Parquet files.
    Returns True on success, False otherwise.
    """
    print(f"\nProcessing {cfg.bank_code} section...")

    try:
        # lnnote1, lnnote2 = build_lnnote_datasets(
        #     loan_parquet, lnnote_parquet, lncomm_parquet, cfg.entity_op
        # )
        lnnote1, lnnote2 = build_lnnote_datasets(
            loan_parquet, lnnote_parquet, lncomm_parquet,
            cfg.entity_op, cfg.comm_ranges
        )
        print(f"  LNNOTE1 records: {len(lnnote1):,}")
        print(f"  LNNOTE2 records: {len(lnnote2):,}")

        # write_lnlisd(lnnote1, cfg.lnlisd_txt)
        write_lnlisd(lnnote1, cfg.lnlisd_txt, cfg.bank_code == "PBB")
        print(f"  Written: {cfg.lnlisd_txt}")

        # Flat TEXT file (no date, no extension) = SAP.xxxx.LOANLIST.TEXT sent as LOANLIST / ILOANLIST
        shutil.copyfile(cfg.lnlisd_txt, cfg.lnlisd_flat)
        print(f"  Written flat file: {cfg.lnlisd_flat}")

        write_lnlist_fiss(lnnote1, RDATE, cfg.lnlist_txt, cfg.bank_title, mode='w')
        print(f"  Written FISS section: {cfg.lnlist_txt}")

        write_lnlist_sector(lnnote2, RDATE, cfg.lnlist_txt, cfg.bank_title, mode='a')
        print(f"  Appended Sector section: {cfg.lnlist_txt}")

        del lnnote1, lnnote2
        gc.collect()
        print(f"{cfg.bank_code} section complete.")
        return True

    except Exception as e:
        print(f"\n[ERROR] {cfg.bank_code} failed: {type(e).__name__}: {e}")
        return False


# =============================================================================
# SFTP UPLOAD OF TEXT FLAT FILES  (ask.py: FTPELIST -> 192.168.7.46)
# =============================================================================
def sftp_upload_text_files(local_files: list) -> None:
    """
    Upload the flat TEXT files to the eCCRIS server (ctl_dwh_sftp_info row
    ECCRIS_HOST_DESC).

    Equivalent of ask.py:
        PUT 'SAP.BANK.LOANLIST.TEXT'  LOANLIST
        PUT 'SAP.PIBB.LOANLIST.TEXT'  ILOANLIST
    No remote CD in the original, so files land in the login directory.

    Parameters:
        local_files: list of (local_path: Path, remote_filename: str)
    """
    sftp_id, sftp_pw, host_ip, host_key = get_sftp_info(ECCRIS_HOST_DESC)

    ssh = paramiko.SSHClient()
    # NOTE: HOST_KEY from ctl_dwh_sftp_info is blank for this host, so strict
    # host-key pinning is not possible; AutoAddPolicy is used.
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    print(f"  Connecting to {ECCRIS_HOST_DESC} {host_ip} as {sftp_id} ...")
    ssh.connect(hostname=host_ip, username=sftp_id, password=sftp_pw)
    sftp = ssh.open_sftp()

    try:
        for local_path, remote_name in local_files:
            print(f"  SFTP upload: {local_path.name} -> {remote_name}")
            sftp.put(str(local_path), remote_name)
    finally:
        sftp.close()
        ssh.close()
    print("  eCCRIS upload complete.")


# =============================================================================
# ENTRY POINT
# =============================================================================

# PLACEHOLDER: STEP01 PGM=IEFBR14 / STEP02 PGM=SPLIB136 (JCL)
#   Original JCL deletes RBP2.B033.LOANLIS1-5.RPS / RBP2.B051.LOANLIS1-5.RPS and runs
#   SPLIB136 (INFILE=SAP.BANK.LOANLIST.RPS / SAP.PIBB.LOANLIST.RPS, region files
#   RMDS.OPC.BANKCODE(KLREGION/BGREGION/JBREGION/SBREGION/PPREGION/TTREGION)) to split the RPS report
#   by region and insert RPS control characters (OUTFIL1-5, RECFM=FBA, LRECL=138).
#   SPLIB136 is a mainframe load module (RMDS.OPC.LOADLIB) with no source provided, so the
#   regional split is not reproduced here.

if __name__ == '__main__':
    results = {}

    # Temporary parquet folder: removed in the finally block once both banks are done.
    _tmp = tempfile.TemporaryDirectory(dir=TEMP_DIR, prefix="EIBMLNLT_")
    try:
        print("=== STAGE 1: Converting SAS inputs to temporary Parquet (once, shared by PBB and PIBB) ===")
        loan_pq, lnnote_pq, lncomm_pq = _prepare_inputs(Path(_tmp.name))

        print("\n=== STAGE 2: Building reports from temporary Parquet ===")
        for _cfg in BANKS:
            results[_cfg.bank_code] = run_bank(_cfg, loan_pq, lnnote_pq, lncomm_pq)
    finally:
        _tmp.cleanup()
        print("\nTemporary parquet files removed.")

    print("\n" + "=" * 70)
    print("GENERATED FILES:")
    print("=" * 70)
    for _cfg in BANKS:
        if results.get(_cfg.bank_code):
            print(f"  {_cfg.bank_code}: {_cfg.lnlisd_txt}")
            print(f"        {_cfg.lnlisd_flat}")
            print(f"        {_cfg.lnlist_txt}")
        else:
            print(f"  {_cfg.bank_code}: [FAILED]")

    # SFTP flat TEXT files to eCCRIS (only banks that succeeded)
    upload_list = [
        (_cfg.lnlisd_flat, _cfg.remote_name)
        for _cfg in BANKS if results.get(_cfg.bank_code)
    ]
    if upload_list:
        print("\nUploading flat TEXT files to eCCRIS via SFTP...")
        sftp_upload_text_files(upload_list)

    _failed = [_cfg.bank_code for _cfg in BANKS if not results.get(_cfg.bank_code)]
    if _failed:
        print(f"\n[ERROR] EIBMLNLT FAILED for: {', '.join(_failed)}")
        sys.exit(1)
    print("\nEIBMLNLT completed successfully.")
