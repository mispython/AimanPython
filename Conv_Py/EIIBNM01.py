#!/usr/bin/env python3
"""
Program : EIIBNM01.py
Purpose : All Loans / Bank Trade report for BNM/PIBB submission -- builds a
          combined loan (ALM) and bank-trade (ALMBT) book, classifies every
          facility into a PRODESC category (housing, hire purchase, OD
          corporate/retail, bank trade, etc.), then produces a family of
          PROC PRINT style summary reports (All / Retail / SME / DBE / DNBFI /
          Foreign-Entity cuts, for both loans and bank trade) plus two
          PROC TABULATE style breakdowns (by facility TYPE and by sector).

Dependency:
    %INC PGM(PBBLNFMT);  -> only PUT(SECTORCD,$FISSTYPE.) and
                             PUT(SECTORCD,$FISSGROUP.) are actually called
                             anywhere in this program's body, so only
                             format_fisstype()/format_fissgroup() are
                             imported from PBBLNFMT.py
                             
============================================================================
PHYSICAL INPUT DATASETS  (each cached to Parquet independently)
============================================================================
1. isasd_loan.sas7bdat      (JCL //ISASD DD DSN=SAP.PIBB.STORE.SASDATA,
                              member LOAN&REPTMON)
   Store-book loan master for the report month. Deterministic filename
   (fully derived from REPTMON) -- built directly, no input_date scan.

2. bnm_loan_cur.sas7bdat     (JCL //BNM DD DSN=SAP.PIBB.SASDATA,
                               member LOAN&REPTMON&NOWK)
   Current-week/-month loan master. Read TWICE in the original SAS: once
   sorted BY ACCTNO NOTENO (-> MLOAN) and once, completely independently,
   sorted BY ACCTNO COMMNO (-> LOAN2) for the ALM/ALMBT build.

3. bnm_loan_prev.sas7bdat    (BNM.LOAN&REPTMON2&NOWK -- prior month)
4. bnm_lnwof_cur.sas7bdat    (BNM.LNWOF&REPTMON&NOWK  -- write-off, current)
5. bnm_lnwod_cur.sas7bdat    (BNM.LNWOD&REPTMON&NOWK  -- write-down, current)
6. bnm_lnwof_prev.sas7bdat   (BNM.LNWOF&REPTMON2&NOWK -- write-off, prior)
7. bnm_lnwod_prev.sas7bdat   (BNM.LNWOD&REPTMON2&NOWK -- write-down, prior)
   Datasets 2-7 all share the same loan-record layout (ACCTNO, NOTENO,
   FISSPURP, PRODUCT, NOTETERM, EARNTERM, BALANCE, BAL_AFT_EIR, PAIDIND,
   APPRDATE, APPRLIM2, PRODCD, CUSTCD, AMTIND, SECTORCD, ACCTYPE, BRANCH,
   DNBFISME, NOACCT, COMMNO, EIR_ADJ, RLEASAMT, CJFEE) -- the SAS source
   never KEEPs/DROPs any of these before the MERGEs, so all are assumed to
   carry the full loan-record layout.

8. btbnm_ibtrad.sas7bdat     (JCL //BTBNM DD DSN=SAP.IBT.SASDATA,
                               member IBTRAD&REPTMON&NOWK)
   Bank-trade (bill) transactions.

9. dispay_idispaymth.sas7bdat (JCL //DISPAY DD DSN=SAP.PIBB.DISPAY,
                                 member IDISPAYMTH&REPTMON)
   Monthly disbursement/repayment feed.

10. loan_lncomm.sas7bdat     (JCL //LOAN DD DSN=SAP.PIBB.MNILN(0),
                               member LNCOMM)
    Commitment-linked utilisation. No date token in the member name (a
    fixed "(0)" generation) -- fixed filename, not date-scanned.

============================================================================
OUTPUT
============================================================================
//SASLIST DD DSN=SAP.PIBB.EIIBNM01.TEXT, DISP=(NEW,CATLG,DELETE),
   DCB=(RECFM=FB,LRECL=133,BLKSIZE=0)
RECFM=FB (NOT FBA) means this report carries NO ASA carriage-control byte
(per project convention: RECFM=FBA implies ASA control, RECFM=FB does not,
exactly as established for EIIMRM01's //TEMP DD). Page breaks are marked
with a form-feed character; PAGESIZE is not specified in the SAS source so
the project default of 60 lines/page is used.

//MFRS DD DSN=SAP.PIBB.MFRS.DETAILS, DISP=OLD is an existing SAS library
that two data-extract "members" are written into:
   MFRS.MAST_BR (KEEP=ACCTNO PRODESC NOACCT)
   MFRS.ALM_CR  (KEEP=ACCTNO NOTENO PRODESC NOACCT)
Neither member name carries a date token, so both are written as fixed-name.
"""

import re
import gc
import sys
import tempfile
from pathlib import Path
from typing import Optional
from datetime import date, datetime

import saspy
import duckdb
import pandas as pd
import paramiko
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from PBBLNFMT import format_fisstype, format_fissgroup

# ============================================================================
# CONTROL FILES  (batch date + SFTP credentials)
# ============================================================================
BATCH_DATE_CTL_FILE = Path("/sasdata/dwh/control/ctl_dwh_batch_dttm.sas7bdat")
SFTP_CONTROL_FILE   = Path("/sasdata/dwh/control/ctl_dwh_sftp_info.sas7bdat")


def get_batch_date_dwh(source_system_cd: str) -> date:
    """Return BATCH_DTTM (as a date) for the given SOURCE_SYSTEM_CD."""
    if not BATCH_DATE_CTL_FILE.exists():
        raise FileNotFoundError(f"Batch date control file not found: {BATCH_DATE_CTL_FILE}")

    ctl = pd.read_sas(BATCH_DATE_CTL_FILE, format="sas7bdat", encoding="utf-8")
    ctl.columns = [str(c).upper().strip() for c in ctl.columns]

    rows = ctl.loc[ctl["SOURCE_SYSTEM_CD"].astype(str).str.strip() == source_system_cd]
    if rows.empty:
        raise RuntimeError(
            f"SOURCE_SYSTEM_CD '{source_system_cd}' not found in {BATCH_DATE_CTL_FILE}"
        )
    return pd.to_datetime(rows.iloc[0]["BATCH_DTTM"]).date()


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
    clean = lambda v: "".join(str(v).split()) if pd.notna(v) else ""
    sftp_id, sftp_pw, host_ip = clean(row["SFTP_ID"]), clean(row["SFTP_PW"]), clean(row["HOST_IP"])
    host_key = clean(row["HOST_KEY"]) if "HOST_KEY" in ctl.columns else ""

    blanks = [n for n, v in (("SFTP_ID", sftp_id), ("SFTP_PW", sftp_pw), ("HOST_IP", host_ip)) if not v]
    if blanks:
        raise RuntimeError(f"SFTP row for '{host_desc}' has blank values: {', '.join(blanks)}")
    return sftp_id, sftp_pw, host_ip, host_key


# ============================================================================
# PATH CONFIGURATION
# ============================================================================
# Production Path
BASE_DIR         = Path("/dwh")
INPUT_BTBNM_DIR  = BASE_DIR / "ibtrade"
INPUT_DISPAY_DIR = BASE_DIR / "iln_ln"
INPUT_ISASD_DIR  = Path("/exdwh/host/ln/store_sasdata")
INPUT_BNM_DIR    = Path("/dwh/dwh_m/tempsource/ln")
INPUT_LOAN_DIR   = Path("/sas/ln/dwh/enrichment")

OUTPUT_DIR        = Path("/host_pq/mis")
OUTPUT_REPORT_DIR = OUTPUT_DIR / "output" / "report" / "EIIBNM01"
OUTPUT_REPORT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUT_MFRS_DIR = OUTPUT_DIR / "mfrs_pibb" / "details"      # //MFRS DD DSN=SAP.PIBB.MFRS.DETAILS
OUTPUT_MFRS_DIR.mkdir(parents=True, exist_ok=True)

# saspy: configuration name defined in sascfg_personal.py (None = saspy default)
SASPY_CFGNAME = None
MFRS_LIBREF   = "MFRS"

# Temporary parquet conversions are written here and deleted after each read
# (None = system temp; set a path if the default temp area is too small).
TEMP_DIR = None

CHUNK_ROWS = 500_000
PAGE_SIZE  = 60          # lines per page -- not specified in SAS -> project default

# Report date source (batch control file)
SOURCE_SYSTEM_CD = "LN"

# Entity filter for the PIBB report -- applied to every input that carries
# ENTITY_CD (INPUT_BNM_DIR files and INPUT_LOAN_DIR LNCOMM). Written against
# the alias `src` used by _read_rows().
PIBB_ENTITY_WHERE = "TRIM(CAST(src.ENTITY_CD AS VARCHAR)) = 'PIBB'"

# SFTP -> Data Report Repository (DRR)   (ask.py: PIBB branch)
DRR_HOST_DESC   = "Data Report Repository (DRR)"
DRR_REMOTE_DIR  = "/FD-BNM REPORTING/PIBB/BNM RPTG/BNM RPTG_SUB"
DRR_REMOTE_FILE = "EIIBNM01.TXT"                         # no date on the SFTP copy

# # Testing Path
# BASE_DIR = Path("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS")
# STG_DIR  = Path("/stgsrcsys/host/uat/AII")

# INPUT_BTBNM_DIR  = STG_DIR / "from_dwh"   # //BTBNM  DD DSN=SAP.IBT.SASDATA
# INPUT_DISPAY_DIR = STG_DIR / "from_dwh"   # //DISPAY DD DSN=SAP.PIBB.DISPAY
# INPUT_ISASD_DIR  = STG_DIR / "mth_bnm"    # //ISASD  DD DSN=SAP.PIBB.STORE.SASDATA
# INPUT_BNM_DIR    = STG_DIR / "mth_bnm"    # //BNM    DD DSN=SAP.PIBB.SASDATA
# INPUT_LOAN_DIR   = STG_DIR / "MNILN"      # //LOAN   DD DSN=SAP.PIBB.MNILN(0)

# CACHE_DIR = BASE_DIR / "input" / "cache" / "EIIBNM01"
# CACHE_DIR.mkdir(parents=True, exist_ok=True)

# # OUTPUT_MFRS_DIR = BASE_DIR / "output" / "MFRS"     # //MFRS DD DSN=SAP.PIBB.MFRS.DETAILS
# OUTPUT_MFRS_DIR = BASE_DIR / "input" / "cache" / "EIIBNM01" / "MFRS"     # //MFRS DD DSN=SAP.PIBB.MFRS.DETAILS
# OUTPUT_MFRS_DIR.mkdir(parents=True, exist_ok=True)
# OUTPUT_MFRS_MAST_BR_FILE = OUTPUT_MFRS_DIR / "MFRS_MAST_BR.parquet"
# OUTPUT_MFRS_ALM_CR_FILE  = OUTPUT_MFRS_DIR / "MFRS_ALM_CR.parquet"

# ============================================================================
# MACRO VARIABLE LISTS  (equivalent to SAS %LET declarations)
# ============================================================================
ODCORP = (50, 51, 52, 53, 54, 55, 56, 57, 58, 59,
          60, 61, 62, 63, 64, 65, 70, 71, 33)
# %LET ODFISS=(0311,0312,0313,0314,0315,0316); -- unquoted numeric literals,
# so SAS drops the leading zero (0311 == 311) when substituted into the IN().
ODFISS = (311, 312, 313, 314, 315, 316)
FLCORP = (180, 181, 182, 183, 184, 185, 186, 187, 188, 189, 190, 191, 192,
          193, 195, 197, 199, 851, 852, 853, 854, 855, 856, 857, 858, 859,
          860, 900, 901, 902, 903, 904, 905, 906, 907, 908, 909, 910,
          914, 915, 919, 920, 925, 950, 951,
          680, 681, 682, 683, 684, 685, 686, 687, 688, 689, 690)
HLWOF  = (423, 650, 651, 664)
REWOF  = (425, 654, 655, 656, 657, 658, 659, 660, 661, 662, 663, 665, 666, 667,
          421, 671)
STFLN  = (102, 103, 104, 105, 106, 107, 108)

# ============================================================================
# STEP 1: REPORT DATE  (from batch control file, SOURCE_SYSTEM_CD = LN)
# ============================================================================
print("Step 1: Deriving report date...")

reptdate = get_batch_date_dwh(SOURCE_SYSTEM_CD)
# If strictly "last day of previous month" is wanted instead, use:
# reptdate = reptdate.replace(day=1) - timedelta(days=1)   (and re-import timedelta)

_day = reptdate.day
# SELECT(DAY(REPTDATE)): preserved verbatim from the SAS source.
if _day == 8:
    SDD, WK, WK1, WK2, WK3 = 1, "1", "4", None, None
elif _day == 15:
    SDD, WK, WK1, WK2, WK3 = 9, "2", "1", None, None
elif _day == 22:
    SDD, WK, WK1, WK2, WK3 = 16, "3", "2", None, None
else:
    SDD, WK, WK1, WK2, WK3 = 23, "4", "3", "2", "1"

MM = reptdate.month
if WK == "1":
    MM1 = MM - 1 if MM - 1 != 0 else 12
else:
    MM1 = MM
MM2 = MM - 1 if MM - 1 != 0 else 12
SDATE = date(reptdate.year, MM, SDD)   # kept for parity (unused later)

NOWK     = WK
REPTMON  = f"{MM:02d}"
REPTMON1 = f"{MM1:02d}"   # unused later
REPTMON2 = f"{MM2:02d}"
REPTYEAR = f"{reptdate.year:04d}"
REPTYY   = reptdate.strftime("%y")                            # YY   (YEAR2.)
REPTDAY  = f"{reptdate.day:02d}"  # unused later
RDATE    = reptdate.strftime("%d/%m/%y")

# Own-copy outputs carry the month suffix (filename_mm)
OUTPUT_FILE                = OUTPUT_REPORT_DIR / f"EIIBNM01_{REPTMON}.TXT"
OUTPUT_MFRS_MAST_BR_MEMBER = "mast_br"
OUTPUT_MFRS_ALM_CR_MEMBER  = "alm_cr"
OUTPUT_MFRS_MAST_BR_FILE   = OUTPUT_MFRS_DIR / f"{OUTPUT_MFRS_MAST_BR_MEMBER}.sas7bdat"
OUTPUT_MFRS_ALM_CR_FILE    = OUTPUT_MFRS_DIR / f"{OUTPUT_MFRS_ALM_CR_MEMBER}.sas7bdat"

print(f"  Batch date ({SOURCE_SYSTEM_CD}) : {reptdate}")
print(f"  REPTMON/REPTMON2/NOWK : {REPTMON}/{REPTMON2}/{NOWK}")
print(f"  REPTYEAR              : {REPTYEAR}")
print(f"  RDATE                 : {RDATE}")

# ============================================================================
# DYNAMIC PHYSICAL INPUT FILES
# ============================================================================
# Production Path
INPUT_BTBNM_IBTRAD_FILE   = INPUT_BTBNM_DIR  / f"ibtrad{REPTMON}{NOWK}{REPTYY}.sas7bdat"
INPUT_DISPAY_FILE         = INPUT_DISPAY_DIR / f"idispaymth{REPTMON}.sas7bdat"
INPUT_ISASD_LOAN_FILE     = INPUT_ISASD_DIR  / f"iloan{REPTMON}.sas7bdat"
INPUT_BNM_LOAN_CUR_FILE   = INPUT_BNM_DIR    / f"loan{REPTMON}{NOWK}.sas7bdat"          # Discriminate by ENTITY_CD = 'PIBB'
INPUT_BNM_LOAN_PREV_FILE  = INPUT_BNM_DIR    / f"loan{REPTMON2}{NOWK}.sas7bdat"         # Discriminate by ENTITY_CD = 'PIBB'
INPUT_BNM_LNWOF_CUR_FILE  = INPUT_BNM_DIR    / f"lnwof{REPTMON}{NOWK}.sas7bdat"         # Discriminate by ENTITY_CD = 'PIBB'
INPUT_BNM_LNWOD_CUR_FILE  = INPUT_BNM_DIR    / f"lnwod{REPTMON}{NOWK}.sas7bdat"         # Discriminate by ENTITY_CD = 'PIBB'
INPUT_BNM_LNWOF_PREV_FILE = INPUT_BNM_DIR    / f"lnwof{REPTMON2}{NOWK}.sas7bdat"        # Discriminate by ENTITY_CD = 'PIBB'
INPUT_BNM_LNWOD_PREV_FILE = INPUT_BNM_DIR    / f"lnwod{REPTMON2}{NOWK}.sas7bdat"        # Discriminate by ENTITY_CD = 'PIBB'
INPUT_LOAN_LNCOMM_FILE    = INPUT_LOAN_DIR   / f"enrh_ln_comm_d{REPTDAY}.sas7bdat"      # Discriminate by ENTITY_CD = 'PIBB'

# # Testing Path
# INPUT_BTBNM_IBTRAD_FILE   = INPUT_BTBNM_DIR  / f"ibtrad08426.sas7bdat"
# INPUT_DISPAY_FILE         = INPUT_DISPAY_DIR / f"idispaymth0826.sas7bdat"
# INPUT_ISASD_LOAN_FILE     = INPUT_ISASD_DIR  / f"loan08.sas7bdat"
# INPUT_BNM_LOAN_CUR_FILE   = INPUT_BNM_DIR    / f"loan084.sas7bdat"
# INPUT_BNM_LOAN_PREV_FILE  = INPUT_BNM_DIR    / f"loan074.sas7bdat"
# INPUT_BNM_LNWOF_CUR_FILE  = INPUT_BNM_DIR    / f"lnwof084.sas7bdat"
# INPUT_BNM_LNWOF_PREV_FILE = INPUT_BNM_DIR    / f"lnwof074.sas7bdat"
# INPUT_BNM_LNWOD_CUR_FILE  = INPUT_BNM_DIR    / f"lnwod084.sas7bdat"
# INPUT_BNM_LNWOD_PREV_FILE = INPUT_BNM_DIR    / f"lnwod074.sas7bdat"
# INPUT_LOAN_LNCOMM_FILE    = INPUT_LOAN_DIR   / "ilncomm.sas7bdat"   # fixed -- no date token

# ============================================================================
# HELPER: CACHE STAMP + STREAM .sas7bdat -> PARQUET
# ============================================================================
def _sas_to_parquet(sas_path: Path, cache_path: Path, tag: str) -> None:
    print(f"  [{tag}] Converting {sas_path.name} -> {cache_path.name} ...")
    writer = None
    schema = None
    total = 0

    def _build_schema(df: "pd.DataFrame") -> pa.Schema:
        fields = []
        for col, dtype in df.dtypes.items():
            if dtype == "object":
                pa_type = pa.string()
            elif pd.api.types.is_integer_dtype(dtype):
                pa_type = pa.int64()
            elif pd.api.types.is_float_dtype(dtype):
                pa_type = pa.float64()
            else:
                pa_type = pa.from_numpy_dtype(dtype)
            fields.append(pa.field(col, pa_type))
        return pa.schema(fields)
    
    reader = pd.read_sas(sas_path, encoding="latin1", chunksize=CHUNK_ROWS)
    for chunk in reader:
        if schema is None:
            schema = _build_schema(chunk)
            writer = pq.ParquetWriter(cache_path, schema, compression="snappy")

        table = pa.Table.from_pandas(chunk, schema=schema, preserve_index=False)
        writer.write_table(table)
        total += len(chunk)
        del chunk, table
        gc.collect()

    if writer is not None:
        writer.close()
    else:
        # Source file has 0 rows -- the chunked reader yielded nothing.
        # Read once without chunksize to obtain the schema, then write a
        # zero-row parquet so downstream read_parquet() finds the file.
        empty = pd.read_sas(sas_path, encoding="latin1")
        schema = _build_schema(empty)
        empty_table = pa.Table.from_pandas(empty, schema=schema, preserve_index=False)
        pq.write_table(empty_table, cache_path)

    print(f"  [{tag}] Done - {total:,} rows cached.")


def _read_rows(parquet_path: Path, select_sql: str, where_sql: Optional[str] = None) -> list:
    """Read a Parquet file through DuckDB with explicit CASTs and return a plain
    list of dict rows. For any source column referenced by the SELECT but missing
    from the parquet, substitute NULL of the CAST's target type -- mirroring SAS's
    behaviour, where a KEEP/RENAME of a column the source does not carry simply
    yields a missing value. `where_sql` (optional) is a filter on the source
    columns, written against the alias `src`."""
    con = duckdb.connect(database=":memory:")

    src_cols = {
        row[0]
        for row in con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{parquet_path.as_posix()}') AS src"
        ).fetchall()
    }
    src_cols_upper = {c.upper() for c in src_cols}

    def _fix(m):
        col, typ, alias = m.group(1), m.group(2), m.group(3)
        if col.upper() in src_cols_upper:
            return m.group(0)
        return f"CAST(NULL AS {typ}) AS {alias}"

    fixed_sql = re.sub(
        r"CAST\(src\.(\w+) AS ([A-Z0-9]+(?:\([0-9,]+\))?)\)(?:\s+AS\s+(\w+))?",
        _fix,
        select_sql,
    )
    where_clause = f" WHERE {where_sql}" if where_sql else ""

    df = con.execute(
        f"SELECT {fixed_sql} FROM read_parquet('{parquet_path.as_posix()}') AS src{where_clause}"
    ).pl()
    con.close()
    return df.to_dicts()


def _read_sas_rows(sas_path: Path, select_sql: str, tag: str,
                   where_sql: Optional[str] = None) -> list:
    """.sas7bdat -> temporary Parquet -> DuckDB rows. The Parquet lives only
    inside this call and is removed on exit, so nothing is kept on disk."""
    if not sas_path.exists():
        raise FileNotFoundError(f"[{tag}] input not found: {sas_path}")
    with tempfile.TemporaryDirectory(dir=TEMP_DIR) as tmp:
        parquet_path = Path(tmp) / f"{sas_path.stem}.parquet"
        _sas_to_parquet(sas_path, parquet_path, tag)
        return _read_rows(parquet_path, select_sql, where_sql)


# ============================================================================
# STEP 2: COLUMN CASTS
# ============================================================================
print("\nStep 2: Casting columns...")

LOAN_SELECT = (
    "CAST(ACCTNO AS BIGINT) AS ACCTNO, CAST(NOTENO AS BIGINT) AS NOTENO, "
    "CAST(FISSPURP AS INTEGER) AS FISSPURP, CAST(PRODUCT AS INTEGER) AS PRODUCT, "
    "CAST(NOTETERM AS DOUBLE) AS NOTETERM, CAST(EARNTERM AS DOUBLE) AS EARNTERM, "
    "CAST(BALANCE AS DOUBLE) AS BALANCE, CAST(BAL_AFT_EIR AS DOUBLE) AS BAL_AFT_EIR, "
    "CAST(PAIDIND AS VARCHAR) AS PAIDIND, CAST(APPRDATE AS DOUBLE) AS APPRDATE, "
    "CAST(APPRLIM2 AS DOUBLE) AS APPRLIM2, CAST(PRODCD AS VARCHAR) AS PRODCD, "
    "CAST(CUSTCD AS VARCHAR) AS CUSTCD, CAST(AMTIND AS VARCHAR) AS AMTIND, "
    "CAST(SECTORCD AS VARCHAR) AS SECTORCD, CAST(ACCTYPE AS VARCHAR) AS ACCTYPE, "
    "CAST(BRANCH AS VARCHAR) AS BRANCH, CAST(DNBFISME AS VARCHAR) AS DNBFISME, "
    "CAST(NOACCT AS DOUBLE) AS NOACCT, CAST(COMMNO AS DOUBLE) AS COMMNO, "
    "CAST(EIR_ADJ AS DOUBLE) AS EIR_ADJ, CAST(RLEASAMT AS DOUBLE) AS RLEASAMT, "
    "CAST(CJFEE AS DOUBLE) AS CJFEE"
)

IBTRAD_SELECT = (
    "CAST(ACCTNO AS BIGINT) AS ACCTNO, CAST(SUBACCT AS VARCHAR) AS SUBACCT, "
    "CAST(DIRCTIND AS VARCHAR) AS DIRCTIND, CAST(CUSTCD AS VARCHAR) AS CUSTCD, "
    "CAST(APPRLIMT AS DOUBLE) AS APPRLIMT, "
    "CAST(APPRLIM2 AS DOUBLE) AS APPRLIM2, "
    "CAST(RETAILID AS VARCHAR) AS RETAILID, "
    "CAST(SECTORCD AS VARCHAR) AS SECTORCD, CAST(DNBFISME AS VARCHAR) AS DNBFISME, "
    "CAST(DISBURSE AS DOUBLE) AS DISBURSE, CAST(REPAID AS DOUBLE) AS REPAID, "
    "CAST(BALANCE AS DOUBLE) AS BALANCE, CAST(FISSPURP AS INTEGER) AS FISSPURP, "
    "CAST(PRODUCT AS INTEGER) AS PRODUCT, CAST(NOTETERM AS DOUBLE) AS NOTETERM, "
    "CAST(PRODCD AS VARCHAR) AS PRODCD, CAST(AMTIND AS VARCHAR) AS AMTIND, "
    "CAST(TRANSREF AS VARCHAR) AS TRANSREF"
)

DISPAY_SELECT = (
    "CAST(ACCTNO AS BIGINT) AS ACCTNO, CAST(NOTENO AS BIGINT) AS NOTENO, "
    "CAST(DISBURSE AS DOUBLE) AS DISBURSE, CAST(REPAID AS DOUBLE) AS REPAID, "
    "CAST(FISSPURP AS INTEGER) AS FISSPURP, CAST(PRODUCT AS INTEGER) AS PRODUCT, "
    "CAST(DNBFISME AS VARCHAR) AS DNBFISME, CAST(PRODCD AS VARCHAR) AS PRODCD, "
    "CAST(CUSTCD AS VARCHAR) AS CUSTCD, CAST(AMTIND AS VARCHAR) AS AMTIND, "
    "CAST(SECTORCD AS VARCHAR) AS SECTORCD, CAST(BRANCH AS VARCHAR) AS BRANCH"
)

LNCOMM_SELECT = (
    "CAST(ACCTNO AS BIGINT) AS ACCTNO, CAST(COMMNO AS DOUBLE) AS COMMNO, "
    "CAST(CUSEDAMT AS DOUBLE) AS CUSEDAMT"
)


def _qualify(select_sql: str) -> str:
    """Prefix every bare source column inside CAST(...) with `src.` so DuckDB
    binds it to the parquet source column and never to the SELECT alias of
    the same name."""
    return re.sub(r"CAST\(\s*(\w+)\s+AS\b", r"CAST(src.\1 AS", select_sql)


LOAN_SELECT   = _qualify(LOAN_SELECT)
IBTRAD_SELECT = _qualify(IBTRAD_SELECT)
DISPAY_SELECT = _qualify(DISPAY_SELECT)
LNCOMM_SELECT = _qualify(LNCOMM_SELECT)

print("\nStep 3: Converting (temporary Parquet) and loading inputs...")
# ISASD / IBTRAD / DISPAY are not entity-split here -- unchanged
isasd_loan_rows     = _read_sas_rows(INPUT_ISASD_LOAN_FILE,     LOAN_SELECT,   "ISASD_LOAN")

# PIBB report -> only ENTITY_CD = 'PIBB' rows from the BNM loan-family files
bnm_loan_cur_rows   = _read_sas_rows(INPUT_BNM_LOAN_CUR_FILE,   LOAN_SELECT,   "BNM_LOAN_CUR",
                                     where_sql=PIBB_ENTITY_WHERE)
bnm_loan_prev_rows  = _read_sas_rows(INPUT_BNM_LOAN_PREV_FILE,  LOAN_SELECT,   "BNM_LOAN_PREV",
                                     where_sql=PIBB_ENTITY_WHERE)
bnm_lnwof_cur_rows  = _read_sas_rows(INPUT_BNM_LNWOF_CUR_FILE,  LOAN_SELECT,   "BNM_LNWOF_CUR",
                                     where_sql=PIBB_ENTITY_WHERE)
bnm_lnwod_cur_rows  = _read_sas_rows(INPUT_BNM_LNWOD_CUR_FILE,  LOAN_SELECT,   "BNM_LNWOD_CUR",
                                     where_sql=PIBB_ENTITY_WHERE)
bnm_lnwof_prev_rows = _read_sas_rows(INPUT_BNM_LNWOF_PREV_FILE, LOAN_SELECT,   "BNM_LNWOF_PREV",
                                     where_sql=PIBB_ENTITY_WHERE)
bnm_lnwod_prev_rows = _read_sas_rows(INPUT_BNM_LNWOD_PREV_FILE, LOAN_SELECT,   "BNM_LNWOD_PREV",
                                     where_sql=PIBB_ENTITY_WHERE)

ibtrad_rows         = _read_sas_rows(INPUT_BTBNM_IBTRAD_FILE,   IBTRAD_SELECT, "BTBNM_IBTRAD")
dispay_raw_rows     = _read_sas_rows(INPUT_DISPAY_FILE,         DISPAY_SELECT, "DISPAY")
# PIBB program -> only ENTITY_CD = 'PIBB' commitment rows
lncomm_rows         = _read_sas_rows(INPUT_LOAN_LNCOMM_FILE,    LNCOMM_SELECT, "LNCOMM",
                                     where_sql=PIBB_ENTITY_WHERE)
print(f"  ISASD LOAN rows: {len(isasd_loan_rows):,}   BNM LOAN(cur) rows: {len(bnm_loan_cur_rows):,}")
print(f"  IBTRAD rows: {len(ibtrad_rows):,}   DISPAY rows: {len(dispay_raw_rows):,}   LNCOMM(PIBB) rows: {len(lncomm_rows):,}")

# ============================================================================
# GENERIC SAS-STYLE HELPERS
# ============================================================================
def _sort_key(v):
    """SAS missing sorts LOW -- treat None as sorting before any real value."""
    return (0,) if v is None else (1, v)


def proc_sort(rows: list, by: list, descending: Optional[set] = None) -> list:
    """PROC SORT ... BY <by>; -- descending is a set of column names sorted
    DESCENDING (e.g. {'APPRLIMT'} for `BY ACCTNO DESCENDING APPRLIMT`)."""
    descending = descending or set()

    def key(r):
        parts = []
        for b in by:
            k = _sort_key(r.get(b))
            if b in descending:
                # invert ordering for descending numeric/text keys
                k = tuple(-x if isinstance(x, (int, float)) else x for x in k)
            parts.append(k)
        return parts

    return sorted(rows, key=key)


def sas_merge(datasets: list, by: list) -> tuple:
    """Emulates a plain `MERGE ds1 ds2 ... dsN; BY <by>;`.

    Multi-row BY-group semantics (matching SAS exactly):
      * For each unique BY-group, output max(n_1, n_2, ...) rows, where
        n_i is the number of rows input i contributes to that group.
      * The k-th output row of a group combines the k-th row of each
        input within that group.
      * If an input has fewer rows in the group, its LAST row within
        the group is RETAINED for the remaining output rows (IN flag=0).
      * If an input has 0 rows in the group but had rows in a previous
        group, its LAST row overall is RETAINED (IN flag=0).
      * Columns from datasets listed LATER in `datasets` overwrite those
        from earlier ones (SAS last-dataset-wins).
      * contributed_flags[i] is True only where input i actually
        supplied a new observation for that output row (never for
        retained rows).

    Each input must already be sorted BY `by` (as PROC SORT would
    ensure). Returns (merged_rows, contributed_flags)."""
    # Index each input: BY-key -> ordered list of all its rows.
    indexed = []
    for rows in datasets:
        d = {}
        for r in rows:
            key = tuple(r[b] for b in by)
            d.setdefault(key, []).append(r)
        indexed.append(d)

    all_keys = sorted(
        set().union(*[d.keys() for d in indexed]),
        key=lambda k: [_sort_key(x) for x in k],
    )

    merged, flags = [], []

    for key in all_keys:
        per_ds = [indexed[i].get(key, []) for i in range(len(datasets))]
        n = max((len(rows) for rows in per_ds), default=0)
        if n == 0:
            continue

        for pos in range(n):
            row, flag = {}, []
            for i, rows_i in enumerate(per_ds):
                if pos < len(rows_i):
                    row.update(rows_i[pos])
                    flag.append(True)
                else:
                    # Within-group retention only -- SAS resets non-BY
                    # variables to missing when a new BY group starts, so
                    # we must NOT carry observations across groups.
                    if rows_i:
                        row.update(rows_i[-1])
                    flag.append(False)
            # SAS MERGE BY semantics: BY variables are always set to the
            # current group's values -- never retained.
            for b, kv in zip(by, key):
                row[b] = kv
            merged.append(row)
            flags.append(tuple(flag))

    return merged, flags


def proc_summary(rows: list, class_cols: list, sum_cols: list, missing: bool) -> list:
    """PROC SUMMARY NWAY [MISSING]; CLASS <class_cols>; VAR <sum_cols>;
    OUTPUT OUT=... SUM=; -- when `missing` is False, observations with any
    missing CLASS value are dropped before summarising (SAS default
    behaviour without the MISSING option). SUM ignores missing values
    within a group; a group where every contributing value is missing
    stays missing (None), matching SAS's SUM statistic."""
    groups = {}
    for r in rows:
        if not missing and any(r.get(c) is None for c in class_cols):
            continue
        key = tuple(r.get(c) for c in class_cols)
        g = groups.setdefault(key, {c: None for c in sum_cols})
        for c in sum_cols:
            v = r.get(c)
            if v is not None:
                g[c] = (g[c] or 0.0) + v
    out = []
    for key, sums in groups.items():
        rec = dict(zip(class_cols, key))
        rec.update(sums)
        out.append(rec)
    return out


# ============================================================================
# STEP 4: LOAN MASTER BUILD  (DLOAN / MLOAN / LNWOF / LNWOD / PLNWOF / PLNWOD)
# ============================================================================
print("\nStep 4: Building loan master (DLOAN/MLOAN/LNWOF/LNWOD)...")

DLOAN  = proc_sort(isasd_loan_rows, ["ACCTNO", "NOTENO"])
MLOAN  = proc_sort(bnm_loan_cur_rows, ["ACCTNO", "NOTENO"])
LNWOF  = proc_sort(bnm_lnwof_cur_rows, ["ACCTNO", "NOTENO"])
LNWOD  = proc_sort(bnm_lnwod_cur_rows, ["ACCTNO", "NOTENO"])
PLNWOF = proc_sort(bnm_lnwof_prev_rows, ["ACCTNO", "NOTENO"])
PLNWOD = proc_sort(bnm_lnwod_prev_rows, ["ACCTNO", "NOTENO"])
BNM_LOAN_PREV_SORTED = proc_sort(bnm_loan_prev_rows, ["ACCTNO", "NOTENO"])

# DEBUG
print(f"  DEBUG MLOAN distinct keys: {len(set((r['ACCTNO'], r['NOTENO']) for r in MLOAN))} of {len(MLOAN)} rows")
print(f"  DEBUG BNM_PREV distinct keys: {len(set((r['ACCTNO'], r['NOTENO']) for r in BNM_LOAN_PREV_SORTED))} of {len(BNM_LOAN_PREV_SORTED)} rows")
print(f"  DEBUG DLOAN distinct keys: {len(set((r['ACCTNO'], r['NOTENO']) for r in DLOAN))} of {len(DLOAN)} rows")

# DATA LOANDM; MERGE DLOAN(IN=A) MLOAN(IN=B); BY ACCTNO NOTENO; IF A AND NOT B;
_dm_merged, _dm_flags = sas_merge([DLOAN, MLOAN], by=["ACCTNO", "NOTENO"])
LOANDM = [r for r, (a, b) in zip(_dm_merged, _dm_flags) if a and not b]

# DATA LOAN&REPTMON&NOWK (WORK dataset -- the current-month "candidate"
# loan master, distinct from BNM.LOAN&REPTMON&NOWK read again later):
# MERGE PLNWOF PLNWOD LOANDM BNM.LOAN&REPTMON2&NOWK MLOAN LNWOF LNWOD;
loan_work, loan_work_flags = sas_merge(
    [PLNWOF, PLNWOD, LOANDM, BNM_LOAN_PREV_SORTED, MLOAN, LNWOF, LNWOD],
    by=["ACCTNO", "NOTENO"],
)

# SAS MERGE BY retains non-BY variables from datasets that didn't
# contribute for a given key. LNWOF's PRODCD is 'N' for write-offs, so
# that retained 'N' clobbers MLOAN's real PRODCD for HP accounts that are
# NOT write-offs. Restore PRODCD from MLOAN wherever MLOAN contributed
# but LNWOF did not.
_mloan_prodcd_map = {(r["ACCTNO"], r["NOTENO"]): r.get("PRODCD") for r in MLOAN}
for r, flags in zip(loan_work, loan_work_flags):
    if flags[4] and not flags[5]:     # MLOAN contributed, LNWOF did not
        key = (r["ACCTNO"], r["NOTENO"])
        if key in _mloan_prodcd_map:
            r["PRODCD"] = _mloan_prodcd_map[key]
# * IF ACCTYPE='OD' AND PRODUCT IN (150,151,152,181) THEN DELETE;  -- commented
#   out in the original SAS; preserved as dead/disabled logic, not applied.
print(f"  loan_work rows: {len(loan_work):,}")

# ============================================================================
# STEP 5: DISPAY BUILD  (disbursement / repayment feed, merged onto loan_work)
# ============================================================================
print("\nStep 5: Building DISPAY (disbursement/repayment)...")


def _sas_round2(x):
    return None if x is None else round(x, 2)


dispay_rows = []
for r in dispay_raw_rows:
    disburse = _sas_round2(r.get("DISBURSE"))
    repaid = _sas_round2(r.get("REPAID"))
    if (disburse or 0) > 0 or (repaid or 0) > 0:
        rr = dict(r)
        rr["DISBURSE"], rr["REPAID"] = disburse, repaid
        dispay_rows.append(rr)
DISPAY_raw = proc_sort(dispay_rows, ["ACCTNO", "NOTENO"])

# DATA DISPAY; MERGE LOAN&REPTMON&NOWK(IN=A) DISPAY(IN=B DROP=PRODCD);
#   BY ACCTNO NOTENO; IF A & B;
_dispay_wo_prodcd = [{k: v for k, v in r.items() if k != "PRODCD"} for r in DISPAY_raw]
_dp_merged, _dp_flags = sas_merge([loan_work, _dispay_wo_prodcd], by=["ACCTNO", "NOTENO"])
DISPAY_work = [r for r, (a, b) in zip(_dp_merged, _dp_flags) if a and b]

# DEBUG
_lw_keys = set((r["ACCTNO"], r["NOTENO"]) for r in loan_work)
_dr_disb = [r for r in DISPAY_raw if (r.get("DISBURSE") or 0) > 0]
_matched = sum(1 for r in _dr_disb if (r["ACCTNO"], r["NOTENO"]) in _lw_keys)
print(f"  DEBUG loan_work distinct keys: {len(_lw_keys)}  DISPAY_raw DISBURSE>0 matched: {_matched}/{len(_dr_disb)}")

# DEBUG
_dr_keys = set((r["ACCTNO"], r["NOTENO"]) for r in DISPAY_raw)
_lw_missing = [k for k in _dr_keys if k not in _lw_keys]
print(f"  DEBUG DISPAY_raw distinct keys: {len(_dr_keys)}  missing from loan_work: {len(_lw_missing)}")
print(f"  DEBUG sample missing keys: {_lw_missing[:5]}")
_null_noteno_dispay = sum(1 for r in DISPAY_raw if r.get("NOTENO") is None)
_null_noteno_lw     = sum(1 for r in loan_work  if r.get("NOTENO") is None)
print(f"  DEBUG NULL NOTENO: DISPAY_raw={_null_noteno_dispay}  loan_work={_null_noteno_lw}")

print(f"  DISPAY_work rows: {len(DISPAY_work):,}")

# DEBUG
print(f"  DEBUG DISPAY_raw  DISBURSE>0: {sum(1 for r in DISPAY_raw  if (r.get('DISBURSE') or 0) > 0)} of {len(DISPAY_raw)}")
print(f"  DEBUG DISPAY_work DISBURSE>0: {sum(1 for r in DISPAY_work if (r.get('DISBURSE') or 0) > 0)} of {len(DISPAY_work)}")
print(f"  DEBUG DISPAY_work DISBURSE>0 & PRODCD starts with '34': {sum(1 for r in DISPAY_work if (r.get('DISBURSE') or 0) > 0 and (r.get('PRODCD') or '').startswith('34'))}")

# DEBUG
_excluded = [r for r in DISPAY_work
             if (r.get("DISBURSE") or 0) > 0
             and not (r.get("PRODCD") or "").startswith("34")
             and r.get("PRODCD") != "54120"
             and r.get("PRODUCT") not in (698, 699, 983)]
print(f"  DEBUG excluded DISBURSE>0 count: {len(_excluded)}")

# DEBUG
from collections import Counter as _C
_mloan_prodcd_by_key = {(r["ACCTNO"], r["NOTENO"]): r.get("PRODCD") for r in MLOAN}
_excl_prodcds = _C(
    _mloan_prodcd_by_key.get((r["ACCTNO"], r["NOTENO"]), "<not in MLOAN>")
    for r in _excluded
)
print(f"  DEBUG MLOAN PRODCD for the {len(_excluded)} excluded keys: {dict(_excl_prodcds)}")
print("  DEBUG excluded (PRODCD, PRODUCT, ACCTYPE) top:")
for k, n in _C((r.get("PRODCD"), r.get("PRODUCT"), r.get("ACCTYPE")) for r in _excluded).most_common(10):
    print(f"      {k} : {n}")

# ============================================================================
# STEP 6: ALL LOAN - DISBURSEMENT, REPAYMENT, O/S
# ============================================================================
print("\nStep 6: Building ALM / ALMBT (loan level)...")

# PROC SORT DATA=LOAN.LNCOMM OUT=LNCOMM(KEEP=ACCTNO COMMNO CUSEDAMT);
#   BY ACCTNO COMMNO;
LNCOMM = proc_sort(lncomm_rows, ["ACCTNO", "COMMNO"])

# PROC SORT DATA=BNM.LOAN&REPTMON&NOWK OUT=LOAN; BY ACCTNO COMMNO;
LOAN2 = proc_sort(bnm_loan_cur_rows, ["ACCTNO", "COMMNO"])
# RENAME=(BALANCE=ORIBAL BAL_AFT_EIR=BALANCE)
LOAN2_renamed = []
for r in LOAN2:
    rr = dict(r)
    rr["ORIBAL"] = rr.pop("BALANCE")
    rr["BALANCE"] = rr.pop("BAL_AFT_EIR")
    LOAN2_renamed.append(rr)

_almbase_merged, _almbase_flags = sas_merge([LOAN2_renamed, LNCOMM], by=["ACCTNO", "COMMNO"])
_almbase = [r for r, (a, b) in zip(_almbase_merged, _almbase_flags) if a]

ALM_KEEP = ["ACCTNO", "NOTENO", "FISSPURP", "PRODUCT", "NOTETERM", "EARNTERM",
            "BALANCE", "PAIDIND", "APPRDATE", "APPRLIM2", "PRODCD", "CUSTCD",
            "AMTIND", "SECTORCD", "ACCTYPE", "BRANCH", "ORIBAL", "DNBFISME",
            "NOACCT", "COMMNO"]


def _alm_almbt_row(r: dict):
    """DATA ALM ALMBT; ... one observation's worth of the big conditional
    block; returns (kept_row_or_None, is_almbt)."""
    paidind = r.get("PAIDIND")
    if paidind in ("P", "C") and r.get("EIR_ADJ") is None:
        return None, False
    oribal = r.get("ORIBAL")
    if oribal == 0.0:
        return None, False
    balx = round(oribal, 2) if oribal is not None else None
    xind = "Y" if balx in (0.0, -0.0) else " "
    if xind == "Y":
        return None, False
    prodcd = r.get("PRODCD") or ""
    if not (prodcd[:2] == "34" or prodcd == "54120"):
        return None, False

    noacct = r.get("NOACCT")
    if r.get("ACCTYPE") == "LN":
        rlease = r.get("RLEASAMT")
        cjfee = r.get("CJFEE")
        product = r.get("PRODUCT")
        commno = r.get("COMMNO") or 0
        cusedamt = r.get("CUSEDAMT") or 0
        # SAS: `RLEASAMT ^= 0.00` is TRUE when RLEASAMT is missing
        # (missing is not equal to any number); `RLEASAMT = 0.00` is
        # TRUE only when RLEASAMT is exactly 0.  So a None RLEASAMT
        # belongs to the "!= 0" branch, not the "= 0" branch.
        rlease_is_zero = (rlease == 0.0)   # None == 0.0 -> False
        keep_noacct = (
            ((not rlease_is_zero) and paidind not in ("P", "C") and (oribal or 0) > 0 and cjfee != oribal)
            or (rlease_is_zero and paidind not in ("P", "C") and (oribal or 0) > 0 and product is not None and 600 <= product <= 699)
            or (rlease_is_zero and paidind not in ("P", "C") and (oribal or 0) > 0 and commno > 0 and cusedamt > 0)
        )
        if not keep_noacct:
            noacct = 0
    if paidind not in ("P", "C") and noacct != 0 and balx not in (0.0, -0.0) and oribal is not None:
        noacct = 1

    out = {k: r.get(k) for k in ALM_KEEP}
    out["NOACCT"] = noacct
    acctno, noteno, product = r.get("ACCTNO"), r.get("NOTENO"), r.get("PRODUCT")
    is_almbt = (
        (2850000000 <= acctno <= 2859999999 and noteno is not None and 40000 <= noteno <= 49999)
        or product == 444
    )
    return out, is_almbt


ALM_rows, ALMBT_rows = [], []
for r in _almbase:
    out, is_bt = _alm_almbt_row(r)
    if out is None:
        continue
    (ALMBT_rows if is_bt else ALM_rows).append(out)

# DATA ALM; SET ALM; BY ACCTNO COMMNO; dedup UNQ counter for PRODCD in
# ('34170','34190','34690') -- zero NOACCT once more than one such row
# appears within an (ACCTNO,COMMNO) group.
ALM_rows = proc_sort(ALM_rows, ["ACCTNO", "COMMNO"])
_unq_prodcds = {"34170", "34190", "34690"}
_unq = 0
_prev_key = None
for r in ALM_rows:
    key = (r["ACCTNO"], r["COMMNO"])
    if key != _prev_key:
        _unq = 0
        _prev_key = key
    if r.get("PRODCD") in _unq_prodcds:
        _unq += (r.get("NOACCT") or 0)
        if _unq > 1:
            r["NOACCT"] = 0

ALMBT_rows = proc_sort(ALMBT_rows, ["ACCTNO"])
_FIRST_ACCT_SENTINEL = object()   # guarantees the first row is treated as
                                   # a new ACCTNO even if ACCTNO itself is None
_prev_acct = _FIRST_ACCT_SENTINEL
for r in ALMBT_rows:
    r["NOACCT"] = 1 if r["ACCTNO"] != _prev_acct else 0
    _prev_acct = r["ACCTNO"]

# DATA ALM; SET ALM ALMBT;
ALM_all = ALM_rows + ALMBT_rows
print(f"  ALM rows: {len(ALM_rows):,}   ALMBT rows: {len(ALMBT_rows):,}")

# PROC SORT DATA=DISPAY(KEEP=...) BY ACCTNO NOTENO CUSTCD FISSPURP SECTORCD;
#   WHERE SUBSTR(PRODCD,1,2)='34' OR PRODCD='54120' OR PRODUCT IN (698,699,983);
DISPAY_KEEP = ["ACCTNO", "NOTENO", "FISSPURP", "PRODUCT", "DNBFISME", "PRODCD",
               "CUSTCD", "AMTIND", "SECTORCD", "DISBURSE", "REPAID", "BRANCH", "ACCTYPE"]
DISPAY_final = []
for r in DISPAY_work:
    prodcd = r.get("PRODCD") or ""
    if prodcd[:2] == "34" or prodcd == "54120" or r.get("PRODUCT") in (698, 699, 983):
        DISPAY_final.append({k: r.get(k) for k in DISPAY_KEEP})
DISPAY_final = proc_sort(DISPAY_final, ["ACCTNO", "NOTENO", "CUSTCD", "FISSPURP", "SECTORCD"])

# DEBUG
_hp_disb = sum(1 for r in DISPAY_final
               if ((r.get("ACCTYPE") == "LN" and r.get("PRODCD") == "34111")
                   or r.get("PRODUCT") in (698, 699, 983)))
_hp_disb_pos = sum(1 for r in DISPAY_final
                   if ((r.get("ACCTYPE") == "LN" and r.get("PRODCD") == "34111")
                       or r.get("PRODUCT") in (698, 699, 983))
                   and (r.get("DISBURSE") or 0) > 0)
print(f"  DEBUG DISPAY_final HP rows: {_hp_disb}  (with DISBURSE>0: {_hp_disb_pos})")

# DEBUG
from collections import Counter
_top_disb = Counter(
    (r.get("PRODCD"), r.get("PRODUCT"))
    for r in DISPAY_final if (r.get("DISBURSE") or 0) > 0
)
print("  DEBUG top (PRODCD,PRODUCT) among DISBURSE>0 rows in DISPAY_final:")
for k, n in _top_disb.most_common(15):
    print(f"      {k} : {n}")

# PROC SORT DATA=ALM; BY ACCTNO NOTENO;
# DATA ALM; MERGE ALM(IN=B) DISPAY(IN=A); BY ACCTNO NOTENO;
#   IF REPAID>0 THEN REPAYNO=1; IF DISBURSE>0 THEN DISBNO=1;
ALM_all = proc_sort(ALM_all, ["ACCTNO", "NOTENO"])

# DEBUG
print("  DEBUG ALM_all ACCTYPE non-null:", sum(1 for r in ALM_all if r.get("ACCTYPE") is not None), "of", len(ALM_all))
print("  DEBUG DISPAY_final ACCTYPE non-null:", sum(1 for r in DISPAY_final if r.get("ACCTYPE") is not None), "of", len(DISPAY_final))

ALM_final, _ = sas_merge([ALM_all, DISPAY_final], by=["ACCTNO", "NOTENO"])
for r in ALM_final:
    if (r.get("REPAID") or 0) > 0:
        r["REPAYNO"] = 1
    if (r.get("DISBURSE") or 0) > 0:
        r["DISBNO"] = 1
print(f"  ALM_final rows: {len(ALM_final):,}")

# DEBUG
_sample = [r.get("ACCTYPE") for r in ALM_final if r.get("ACCTYPE") is not None][:20]
print("ACCTYPE repr sample:", [repr(v) for v in _sample])
print("ACCTYPE distinct (raw):", sorted({repr(r.get("ACCTYPE")) for r in ALM_final})[:10])

# ============================================================================
# STEP 7: PRODESC CLASSIFICATION  (DATA ALM; SET ALM; ... big IF/ELSE chain)
# ============================================================================
print("\nStep 7: Classifying PRODESC...")

_HP_PRODCDS = {"34111"}
PERSONAL_LOAN_PRODUCTS = {135, 136, 138, 419, 420, 422, 424, 426, 464, 465, 468, 469, 470,
                           441, 443, 475, 477, 482, 483, 490, 491, 492, 493, 496, 497, 498,
                           652, 653, 668, 669, 672, 673, 674, 675, 693}


def _classify_prodesc(r: dict) -> str:
    acctype, prodcd, product = r.get("ACCTYPE"), r.get("PRODCD") or "", r.get("PRODUCT")
    if product in PERSONAL_LOAN_PRODUCTS:
        return "PERSONAL LOANS"
    if (acctype == "LN" and prodcd in _HP_PRODCDS) or product in (698, 699, 983):
        return "HIRE PURCHASE"
    if acctype == "LN" and prodcd == "54120":
        return "HOUSE FINANCING SOLD TO CAGAMAS"
    if (acctype == "LN" and prodcd == "34120") or product in HLWOF:
        return "HOUSING LOANS"
    if acctype == "OD" and prodcd in ("34180", "34240") and product in ODCORP:
        return "OD CORPORATE"
    if acctype == "OD" and prodcd in ("34180", "34240") and product not in ODCORP:
        return "OD RETAIL"
    if acctype == "LN" and prodcd not in ("34111", "34120", "N", "M") and product in FLCORP:
        return "OTHERS CORPORATE"
    if (acctype == "LN" and prodcd not in ("34111", "34120", "N", "M") and product not in FLCORP) or product in REWOF:
        return "OTHERS RETAIL"
    return None


for r in ALM_final:
    r["PRODESC"] = _classify_prodesc(r)
    sectorcd = r.get("SECTORCD")
    r["SECTTYPE"] = format_fisstype(sectorcd)
    r["SECTGROUP"] = format_fissgroup(sectorcd)

MEASURE_COLS = ["DISBURSE", "REPAID", "BALANCE", "DISBNO", "REPAYNO", "NOACCT"]

ALMLOAN_v1 = proc_summary(ALM_final, ["PRODESC"], MEASURE_COLS, missing=True)
ALMLOAN_v2 = [r for r in ALMLOAN_v1 if r["PRODESC"] != "HOUSE FINANCING SOLD TO CAGAMAS"]
ALMHFSC = [r for r in ALMLOAN_v1 if r["PRODESC"] == "HOUSE FINANCING SOLD TO CAGAMAS"]

# MFRS.ALM_CR is populated later (KEEP=ACCTNO NOTENO PRODESC NOACCT); collect
# the rows contributing to it as we build ALM2/ALMBTCR below.
mfrs_alm_cr_rows = []
mfrs_mast_br_rows = []

# DEBUG
missing = sorted({r.get("SECTORCD") for r in ALM_final if r.get("SECTTYPE") == "" and r.get("SECTORCD")})
print(missing[:30])

# ============================================================================
# STEP 8: BTRADE - DISBURSEMENT, REPAYMENT & O/S
# ============================================================================
print("\nStep 8: Building bank-trade (BTRAD/OVC/MAST) section...")

# *** CURRENT MTH ***
btrad_src = [r for r in ibtrad_rows if r.get("DIRCTIND") == "D" and (r.get("CUSTCD") or "").strip() not in ("", None)]
BTRAD = proc_sort(btrad_src, ["ACCTNO", "APPRLIMT"], descending={"APPRLIMT"})
BTRAD = proc_sort(BTRAD, ["ACCTNO", "CUSTCD", "RETAILID"])

BTRAD1 = proc_summary(BTRAD, ["ACCTNO", "CUSTCD", "RETAILID", "SECTORCD", "DNBFISME"],
                       ["DISBURSE", "REPAID"], missing=False)
BTRAD_bal_src = [r for r in BTRAD if (r.get("APPRLIMT") or 0) > 0]
BTRAD_bal = proc_summary(BTRAD_bal_src, ["ACCTNO", "CUSTCD", "RETAILID", "SECTORCD"],
                          ["BALANCE"], missing=False)

# DATA OVC(KEEP=ACCTNO RETAILID) MAST(KEEP=ACCTNO CUSTCD BALANCE RETAILID
#   DISBNO REPAYNO NOACCT SECTORCD DNBFISME);
#   MERGE BTRAD(IN=A) BTRAD1(IN=B); BY ACCTNO CUSTCD RETAILID SECTORCD; IF B;
# BTRAD1 also carries DNBFISME (an extra CLASS var not in this BY list);
# matched here on the 4 shared BY columns -- assumes a 1:1 relationship
# between DNBFISME and the (ACCTNO,CUSTCD,RETAILID,SECTORCD) combination,
# consistent with how the source data is populated.
_bal_by_key = {}
for r in BTRAD_bal:
    _bal_by_key[(r["ACCTNO"], r["CUSTCD"], r["RETAILID"], r["SECTORCD"])] = r

OVC_rows, MAST_rows = [], []
for r in BTRAD1:
    bal_key = (r["ACCTNO"], r["CUSTCD"], r["RETAILID"], r["SECTORCD"])
    bal_row = _bal_by_key.get(bal_key)
    balance = bal_row["BALANCE"] if bal_row else None
    disbno = 1 if (r.get("DISBURSE") or 0) > 0 else None
    repayno = 1 if (r.get("REPAID") or 0) > 0 else None
    noacct = None
    if bal_row is not None:
        rounded_bal = None if balance is None else round(balance, 2)
        if rounded_bal not in (None, 0.0) and noacct != 0:
            noacct = 1
    OVC_rows.append({"ACCTNO": r["ACCTNO"], "RETAILID": r["RETAILID"]})
    MAST_rows.append({
        "ACCTNO": r["ACCTNO"], "CUSTCD": r["CUSTCD"], "BALANCE": balance,
        "RETAILID": r["RETAILID"], "DISBNO": disbno, "REPAYNO": repayno,
        "NOACCT": noacct, "SECTORCD": r["SECTORCD"], "DNBFISME": r["DNBFISME"],
    })
OVC = proc_sort(OVC_rows, ["ACCTNO"])
MAST = proc_sort(MAST_rows, ["ACCTNO"])

# PROC SORT DATA=BTBNM.IBTRAD&REPTMON&NOWK OUT=ALMBT(KEEP=...)
#   BY ACCTNO SUBACCT TRANSREF CUSTCD FISSPURP SECTORCD;
#   WHERE SUBSTR(PRODCD,1,2) EQ '34';
ALMBT_KEEP2 = ["ACCTNO", "SUBACCT", "FISSPURP", "PRODUCT", "NOTETERM", "BALANCE",
               "APPRLIM2", "PRODCD", "CUSTCD", "AMTIND", "TRANSREF", "SECTORCD",
               "DISBURSE", "REPAID", "DNBFISME"]
ALMBT_bt = [{k: r.get(k) for k in ALMBT_KEEP2} for r in ibtrad_rows if (r.get("PRODCD") or "")[:2] == "34"]
ALMBT_bt = proc_sort(ALMBT_bt, ["ACCTNO", "SUBACCT", "TRANSREF", "CUSTCD", "FISSPURP", "SECTORCD"])

# DATA ALMBT; MERGE OVC ALMBT(IN=A); BY ACCTNO; IF A;
_ovc_merged, _ovc_flags = sas_merge([OVC, ALMBT_bt], by=["ACCTNO"])
ALMBT_bt2 = [r for r, (a, b) in zip(_ovc_merged, _ovc_flags) if b]

ALMBTX = proc_summary(ALMBT_bt2, ["ACCTNO", "TRANSREF", "CUSTCD", "FISSPURP", "SECTORCD"],
                       ["BALANCE"], missing=True)

# PROC SORT DATA=ALMBT NODUPKEYS; BY ACCTNO TRANSREF CUSTCD FISSPURP SECTORCD;
_seen_bt_keys = set()
ALMBT_bt2_dedup = []
for r in proc_sort(ALMBT_bt2, ["ACCTNO", "TRANSREF", "CUSTCD", "FISSPURP", "SECTORCD"]):
    key = (r["ACCTNO"], r["TRANSREF"], r["CUSTCD"], r["FISSPURP"], r["SECTORCD"])
    if key not in _seen_bt_keys:
        _seen_bt_keys.add(key)
        ALMBT_bt2_dedup.append(r)

# DATA ALMBT; MERGE ALMBT ALMBTX; BY ACCTNO TRANSREF CUSTCD FISSPURP SECTORCD;
ALMBT_final, _ = sas_merge([ALMBT_bt2_dedup, ALMBTX], by=["ACCTNO", "TRANSREF", "CUSTCD", "FISSPURP", "SECTORCD"])

# *** SUMMARY ***  DATA ALMBT; KEEP FISSPURP DISBURSE REPAID APPRLIM2 BALANCE
#   RETAILID AMTIND CUSTCD PRODCD SECTORCD PRODUCT PRODESC SECTTYPE SECTGROUP DNBFISME;
for r in ALMBT_final:
    r["SECTTYPE"] = format_fisstype(r.get("SECTORCD"))
    r["SECTGROUP"] = format_fissgroup(r.get("SECTORCD"))
    r["PRODESC"] = "BILLS CORPORATE" if r.get("RETAILID") == "C" else "BILLS RETAIL"

# *** NO OF A/C ***  DATA MAST(...) MFRS.MAST_BR(KEEP=ACCTNO PRODESC NOACCT);
for r in MAST:
    r["SECTTYPE"] = format_fisstype(r.get("SECTORCD"))
    r["SECTGROUP"] = format_fissgroup(r.get("SECTORCD"))
    r["PRODESC"] = "BILLS CORPORATE" if r.get("RETAILID") == "C" else "BILLS RETAIL"
    acctno = int(r["ACCTNO"]) if r.get("ACCTNO") is not None else None
    mfrs_mast_br_rows.append({"ACCTNO": acctno, "PRODESC": r["PRODESC"], "NOACCT": r["NOACCT"]})

ALMBTRD = proc_summary(ALMBT_final, ["PRODESC"], MEASURE_COLS[:3], missing=True)
MASTLOAN = proc_summary(MAST, ["PRODESC"], ["DISBNO", "REPAYNO", "NOACCT"], missing=True)
ALMBTRD, _ = sas_merge([ALMBTRD], by=["PRODESC"])  # no-op single-input merge kept for symmetry with SAS
_almbtrd_by_key = {r["PRODESC"]: r for r in ALMBTRD}
for r in MASTLOAN:
    tgt = _almbtrd_by_key.setdefault(r["PRODESC"], {"PRODESC": r["PRODESC"], "DISBURSE": None, "REPAID": None, "BALANCE": None})
    tgt.update({k: r[k] for k in ("DISBNO", "REPAYNO", "NOACCT")})
ALMBTRD = list(_almbtrd_by_key.values())

# DATA ALMLOAN ALMHFSC; SET ALMLOAN; -- (the /* */ commented SET ALMBTRD
# ALMLOAN; RUN; block above is intentionally never executed in the source
# and is preserved only as a comment there; not reproduced as live code.)
print(f"  ALMBTRD rows: {len(ALMBTRD):,}")

# ============================================================================
# STEP 9: RETAIL / COMMERCIAL RETAIL BREAKDOWN  (ALM2 / ALMBTCR)
# ============================================================================
print("\nStep 9: Building retail/commercial-retail breakdown...")


def _classify_alm2(r: dict) -> tuple:
    """DATA ALM2; SET ALM; WHERE PRODESC IN ('OD RETAIL','OTHERS RETAIL');
    returns (new_prodesc, type_label) or None if the row is filtered out."""
    prodesc = r.get("PRODESC")
    if prodesc not in ("OD RETAIL", "OTHERS RETAIL"):
        return None
    if prodesc == "OD RETAIL":
        new_desc = "PURCHASE OF RESIDENTIAL PROPERTY" if r.get("FISSPURP") in ODFISS else "TOTAL COMMERCIAL RETAILS"
        return new_desc, "CASH LINE FACILITY"
    new_desc = "STAFF FINANCING" if r.get("PRODUCT") in STFLN else "TOTAL COMMERCIAL RETAILS"
    return new_desc, "FIXED FINANCING"


ALM2 = []
for r in ALM_final:
    res = _classify_alm2(r)
    if res is None:
        continue
    rr = dict(r)
    rr["PRODESC"], rr["TYPE"] = res
    ALM2.append(rr)

ALMBTCR = []
for r in ALMBTRD:
    if r.get("PRODESC") != "BILLS RETAIL":
        continue
    rr = dict(r)
    rr["PRODESC"] = "TOTAL COMMERCIAL RETAILS"
    rr["TYPE"] = "BANK TRADE"
    ALMBTCR.append(rr)

ALMLOAN2_pre, ALM2CRF_pre = [], []
# SAS `SET ALM2 ALMBTCR;` retains non-contributed variables (notably
# ACCTNO and NOTENO, which ALMBTCR does not carry) from the last ALM2
# observation, so those retained values land in MFRS.ALM_CR for the
# bank-trade rows.  Emulate that retention here.
_last_acctno, _last_noteno = None, None
for r in (ALM2 + ALMBTCR):
    ALMLOAN2_pre.append(r)
    if r.get("ACCTNO") is not None:
        _last_acctno = r["ACCTNO"]
    if r.get("NOTENO") is not None:
        _last_noteno = r["NOTENO"]
    mfrs_alm_cr_rows.append({
        "ACCTNO": int(_last_acctno) if _last_acctno is not None else None,
        "NOTENO": int(_last_noteno) if _last_noteno is not None else None,
        "PRODESC": r.get("PRODESC"), "NOACCT": r.get("NOACCT"),
    })
    if r.get("PRODESC") == "TOTAL COMMERCIAL RETAILS":
        rr = dict(r)
        custcd = r.get("CUSTCD")
        rr["PRODESC"] = "COMMERCIAL RETAIL - IND" if custcd in ("77", "78", "95", "96") else "COMMERCIAL RETAIL - NON IND"
        ALM2CRF_pre.append(rr)

ALMLOAN2_v1 = proc_summary(ALMLOAN2_pre, ["PRODESC"], MEASURE_COLS, missing=True)
ALM2CRF_v1 = proc_summary(ALM2CRF_pre, ["PRODESC"], MEASURE_COLS, missing=True)
print(f"  ALMLOAN2 rows: {len(ALMLOAN2_v1):,}   ALM2CRF rows: {len(ALM2CRF_v1):,}")

# ============================================================================
# STEP 10: SME / DBE / DNBFI / FOREIGN-ENTITY BREAKDOWN
# ============================================================================
print("\nStep 10: Building SME/DBE/DNBFI/FBE breakdown...")

DBE_CODES = {"41", "42", "43", "44", "46", "47", "48", "49", "51", "52", "53", "54"}
FBE_CODES = {"87", "88", "89"}
SME_CODES = DBE_CODES | FBE_CODES
DNBFI_CODES = {"1", "2", "3"}


def _sme_split(rows: list) -> tuple:
    sme, dbe, dnbfi, fbe = [], [], [], []
    for r in rows:
        custcd, dnb = r.get("CUSTCD"), r.get("DNBFISME")
        if custcd in SME_CODES or dnb in DNBFI_CODES:
            sme.append(r)
        if custcd in DBE_CODES:
            dbe.append(r)
        if dnb in DNBFI_CODES:
            dnbfi.append(r)
        if custcd in FBE_CODES:
            fbe.append(r)
    return sme, dbe, dnbfi, fbe


ALMSME, DBE, DNBFI, FBE = _sme_split(ALM_final)

ALMLOAN_v3 = proc_summary(ALMSME, ["PRODESC"], MEASURE_COLS, missing=True)

ALMSMEBT_pre = [r for r in ALMBT_final if r.get("CUSTCD") in SME_CODES or r.get("DNBFISME") in DNBFI_CODES]
MASTSME_pre = [r for r in MAST if r.get("CUSTCD") in SME_CODES or r.get("DNBFISME") in DNBFI_CODES]

ALMSMEBT_sum = proc_summary(ALMSMEBT_pre, ["PRODESC", "CUSTCD", "DNBFISME"], ["DISBURSE", "REPAID", "BALANCE"], missing=True)
MASTSME_sum = proc_summary(MASTSME_pre, ["PRODESC", "CUSTCD", "DNBFISME"], ["DISBNO", "REPAYNO", "NOACCT"], missing=True)

_mastsme_by_key = {(r["PRODESC"], r["CUSTCD"], r["DNBFISME"]): r for r in MASTSME_sum}
ALMSMEBT_merged = []
for r in ALMSMEBT_sum:
    key = (r["PRODESC"], r["CUSTCD"], r["DNBFISME"])
    rr = dict(r)
    m = _mastsme_by_key.get(key, {})
    rr["DISBNO"], rr["REPAYNO"], rr["NOACCT"] = m.get("DISBNO"), m.get("REPAYNO"), m.get("NOACCT")
    ALMSMEBT_merged.append(rr)

DBEBT_pre = [r for r in ALMSMEBT_merged if r.get("CUSTCD") in DBE_CODES]
DNBFIBT_pre = [r for r in ALMSMEBT_merged if r.get("DNBFISME") in DNBFI_CODES]
FBEBT_pre = [r for r in ALMSMEBT_merged if r.get("CUSTCD") in FBE_CODES]

ALMBTRD2 = proc_summary(ALMSMEBT_merged, ["PRODESC"], MEASURE_COLS, missing=True)

ALMSME2, DBE2, DNBFI2, FBE2 = _sme_split(ALM2)

ALMBTCR2, DBEBT2 = [], []
for r in ALMSMEBT_merged:
    if r.get("PRODESC") != "BILLS RETAIL":
        continue
    rr = dict(r)
    rr["PRODESC"] = "TOTAL COMMERCIAL RETAILS"
    ALMBTCR2.append(rr)
    if r.get("CUSTCD") in DBE_CODES:
        DBEBT2.append(dict(rr))

ALMLOAN2_v2 = proc_summary(ALMSME2 + ALMBTCR2, ["PRODESC"], MEASURE_COLS, missing=True)
ALMLOAN3 = proc_summary(DBE2 + DBEBT2, ["PRODESC"], MEASURE_COLS, missing=True)
DBE_v2 = proc_summary(DBE, ["PRODESC"], MEASURE_COLS, missing=True)
DNBFI_v2 = proc_summary(DNBFI, ["PRODESC"], MEASURE_COLS, missing=True)
FBE_v2 = proc_summary(FBE, ["PRODESC"], MEASURE_COLS, missing=True)
DNBFI2_v2 = proc_summary(DNBFI2, ["PRODESC"], MEASURE_COLS, missing=True)
FBE2_v2 = proc_summary(FBE2, ["PRODESC"], MEASURE_COLS, missing=True)
DBEBT_v2 = proc_summary(DBEBT_pre, ["PRODESC"], MEASURE_COLS, missing=True)
DNBFIBT_v2 = proc_summary(DNBFIBT_pre, ["PRODESC"], MEASURE_COLS, missing=True)
FBEBT_v2 = proc_summary(FBEBT_pre, ["PRODESC"], MEASURE_COLS, missing=True)
print("  SME/DBE/DNBFI/FBE summaries built.")

# ============================================================================
# STEP 11: FACILITY / SECTOR BREAKDOWN  (feeds the two PROC TABULATE reports)
# ============================================================================
print("\nStep 11: Building facility/sector breakdown...")

ALMPROD = ALM2 + ALMBTCR

MASTSEC = proc_summary(MAST, ["SECTGROUP", "SECTTYPE"], ["NOACCT"], missing=False)
ALMBTSEC_raw = proc_summary(ALMBT_final, ["SECTGROUP", "SECTTYPE"], ["BALANCE"], missing=False)
_almbtsec_by_key = {(r["SECTGROUP"], r["SECTTYPE"]): r for r in ALMBTSEC_raw}
ALMBTSEC = []
for r in MASTSEC:
    key = (r["SECTGROUP"], r["SECTTYPE"])
    rr = dict(r)
    b = _almbtsec_by_key.get(key)
    rr["BALANCE"] = b["BALANCE"] if b else None
    rr["PRODESC"] = "TOTAL COMMERCIAL RETAILS"
    ALMBTSEC.append(rr)

ALMSEC = ALM2 + ALMBTSEC
print(f"  ALMPROD rows: {len(ALMPROD):,}   ALMSEC rows: {len(ALMSEC):,}")

# ============================================================================
# STEP 12: REPORT RENDERING
# ============================================================================
print("\nStep 12: Rendering report...")

LINE_SIZE = 132
FF = "\f"

RECORD_W   = 133        # DCB LRECL=133, RECFM=FB -> no ASA byte, full 133-byte record
OBS_W      = 6          # unformatted OBS column
PRODESC_W  = 35         # SAS: FORMAT PRODESC $35.
AMT_W      = 16         # SAS: FORMAT DISBURSE REPAID BALANCE 16.2
GAP        = 3          # SAS inter-column spacing between VAR fields
DISBNO_W, REPAYNO_W, NOACCT_W = 6, 7, 6

FAC_W, AMT2_W, ACC_W = 23, 12, 10   # PROC TABULATE box widths
SECT_SUB_W = 11                     # SECTGROUP / SECTTYPE half-columns


def _center(text: str, width: int) -> str:
    text = text[:width]
    pad = width - len(text)
    left = pad // 2
    return " " * left + text + " " * (pad - left)


def _fmt_amt(value, width=16, decimals=2) -> str:
    """SAS `FORMAT DISBURSE REPAID BALANCE 16.2;` -- a missing numeric under
    an explicit format prints as a right-justified '.'."""
    if value is None:
        return ".".rjust(width)
    s = f"{float(value):.{decimals}f}"
    return s.rjust(width) if len(s) <= width else s[-width:]


def _fmt_cnt(value, width=6) -> str:
    """DISBNO/REPAYNO/NOACCT -- unformatted numeric; missing prints as '.'."""
    if value is None:
        return ".".rjust(width)
    return f"{int(value)}".rjust(width)


def _fmt_tabulate_amt(value, width=12) -> str:
    if value is None:
        return ".".rjust(width)
    for dec in (2, 1, 0):
        s = f"{float(value):.{dec}f}"
        if len(s) <= width:
            return s.rjust(width)
    return f"{float(value):.0f}"[-width:].rjust(width)


def _box_border(*widths: int) -> str:
    return "-" * (sum(widths) + len(widths) + 1)


def _box_sep(*widths: int) -> str:
    return "|" + "+".join("-" * w for w in widths) + "|"


_TITLE1 = "PUBLIC ISLAMIC BANK BERHAD"
_TITLE3 = "REPORT ID : EIIBNM01"


class _Pager:
    """Tracks lines-on-page and emits form-feed + titles at PAGE_SIZE."""

    def __init__(self, lines: list):
        self.lines = lines
        self.on_page = 0
        self.page_no = 0

    def _title1_line(self) -> str:
        now = datetime.now()
        dt_str = f"{now.strftime('%H:%M')} {now.strftime('%A, %B')} {now.day}, {now.year}"
        prefix_w = RECORD_W - len(dt_str) - 5     # 4-digit page no. + 1 trailing space
        body = f"{_TITLE1}".ljust(prefix_w) + dt_str + f"{self.page_no:>4} "
        return body.ljust(RECORD_W)[:RECORD_W]

    def new_page(self, title2: str, header_lines: list):
        self.page_no += 1
        self.lines.append(FF)
        self.lines.append(self._title1_line())
        self.lines.append(title2.ljust(RECORD_W))
        self.lines.append(_TITLE3.ljust(RECORD_W))
        self.lines.append(" " * RECORD_W)
        self.lines.extend(header_lines)
        self.on_page = 4 + len(header_lines)

    def add(self, line: str):
        if self.on_page >= PAGE_SIZE:
            self.new_page(self._title2, self._header)
        self.lines.append(line)
        self.on_page += 1

    def start(self, title2: str, header_lines: list):
        self._title2, self._header = title2, header_lines
        self.new_page(title2, header_lines)

    # ---- PROC TABULATE box rendering (in def proc_tabulate_type) ----
    @staticmethod
    def _box_header(box_label: str, widths: tuple) -> list:
        fac_w, amt_w, acc_w = widths
        return [
            _box_border(*widths),
            f"|{box_label:<{fac_w}}|{'':<{amt_w}}|{_center('NO. OF', acc_w)}|",
            f"|{'':<{fac_w}}|{_center('AMOUNT', amt_w)}|{_center('ACCT', acc_w)}|",
            _box_sep(*widths),
        ]

    def render_box(self, title2: str, box_label: str, widths: tuple, row_blocks: list) -> None:
        """row_blocks: list of (line, separator_or_None), pre-formatted to
        fit `widths`. Reprints the box header on each new page and marks a
        page that overflows with '(Continued)'."""
        header = self._box_header(box_label, widths)
        header_len = 3 + len(header)                # TITLE1 + TITLE2 + blank + box header
        room_lines = PAGE_SIZE - header_len - 1     # reserve 1 line for closing border
        idx, n = 0, len(row_blocks)
        while True:
            self.page_no += 1
            self.lines.append(FF)
            self.lines.append(self._title1_line())
            self.lines.append(title2.ljust(RECORD_W))
            self.lines.append(" " * RECORD_W)
            self.lines.extend(header)
            printed = 0
            while idx < n:
                line, sep = row_blocks[idx]
                needed = 1 + (1 if sep else 0)
                if printed + needed > room_lines:
                    break
                self.lines.append(line.ljust(RECORD_W))
                if sep:
                    self.lines.append(sep.ljust(RECORD_W))
                printed += needed
                idx += 1
            if idx < n:
                self.lines.append(_box_border(*widths).ljust(RECORD_W))
                self.lines.append(" " * RECORD_W)
                self.lines.append("(Continued)".ljust(RECORD_W))
            else:
                break


def _pp_row(obs, prodesc, disburse, repaid, balance, disbno, repayno, noacct) -> str:
    g = " " * GAP
    line = (
        f"{obs:<{OBS_W}}"
        f"{(prodesc or ''):<{PRODESC_W}}" + g +
        _fmt_amt(disburse, AMT_W) + g +
        _fmt_amt(repaid, AMT_W) + g +
        _fmt_amt(balance, AMT_W) + g +
        _fmt_cnt(disbno, DISBNO_W) + g +
        _fmt_cnt(repayno, REPAYNO_W) + g +
        _fmt_cnt(noacct, NOACCT_W)
    )
    return line.ljust(RECORD_W)


def proc_print_prodesc(pager: _Pager, rows: list, title2: str, where=None) -> None:
    """PROC PRINT DATA=...; [WHERE ...;] SUM DISBURSE REPAID BALANCE DISBNO
    REPAYNO NOACCT; TITLE2 <title2>;"""
    data = [r for r in rows if (where is None or where(r))]
    if not data:
        return
    data.sort(key=lambda r: _sort_key(r.get("PRODESC")))
    g = " " * GAP
    header = [
        (
            f"{'Obs':<{OBS_W}}{'PRODESC':<{PRODESC_W}}" + g +
            f"{'DISBURSE':>{AMT_W}}" + g + f"{'REPAID':>{AMT_W}}" + g + f"{'BALANCE':>{AMT_W}}" + g +
            f"{'DISBNO':>{DISBNO_W}}" + g + f"{'REPAYNO':>{REPAYNO_W}}" + g + f"{'NOACCT':>{NOACCT_W}}"
        ).ljust(RECORD_W),
        " " * RECORD_W,
    ]
    pager.start(title2, header)

    totals = {c: 0.0 for c in MEASURE_COLS}
    for i, r in enumerate(data, start=1):
        pager.add(_pp_row(f"{i:>2}", r.get("PRODESC"),
                           r.get("DISBURSE"), r.get("REPAID"), r.get("BALANCE"),
                           r.get("DISBNO"), r.get("REPAYNO"), r.get("NOACCT")))
        for c in MEASURE_COLS:
            totals[c] += r.get(c) or 0.0

    sum_line = (
        " " * (OBS_W + PRODESC_W) + g +
        "=" * AMT_W + g + "=" * AMT_W + g + "=" * AMT_W + g +
        "=" * DISBNO_W + g + "=" * REPAYNO_W + g + "=" * NOACCT_W
    ).ljust(RECORD_W)
    pager.add(sum_line)
    pager.add(_pp_row("", "", totals["DISBURSE"], totals["REPAID"], totals["BALANCE"],
                       totals["DISBNO"], totals["REPAYNO"], totals["NOACCT"]))


def proc_tabulate_type(pager: _Pager, rows: list, title2: str) -> None:
    """PROC TABULATE ... TABLE TYPE=' ' ALL='GRAND TOTAL', SUM=' '*(BALANCE=
    'AMOUNT' NOACCT='NO. OF ACCT'*F=10.) / BOX='FACILITY' RTS=25;"""
    data = [r for r in rows if r.get("PRODESC") == "TOTAL COMMERCIAL RETAILS" and (r.get("BALANCE") or 0) != 0]
    groups = proc_summary(data, ["TYPE"], ["BALANCE", "NOACCT"], missing=True)
    groups.sort(key=lambda g: _sort_key(g.get("TYPE")))

    sep = _box_sep(FAC_W, AMT2_W, ACC_W)
    row_blocks, grand_bal, grand_acct = [], 0.0, 0
    for g in groups:
        line = f"|{(g.get('TYPE') or ''):<{FAC_W}}|{_fmt_tabulate_amt(g.get('BALANCE'), AMT2_W)}|{_fmt_cnt(g.get('NOACCT'), ACC_W)}|"
        row_blocks.append((line, sep))
        grand_bal += g.get("BALANCE") or 0.0
        grand_acct += int(g.get("NOACCT") or 0)

    total_line = f"|{'GRAND TOTAL':<{FAC_W}}|{_fmt_tabulate_amt(grand_bal, AMT2_W)}|{_fmt_cnt(grand_acct, ACC_W)}|"
    row_blocks.append((total_line, None))
    row_blocks.append((_box_border(FAC_W, AMT2_W, ACC_W), None))

    pager.render_box(title2, "FACILITY", (FAC_W, AMT2_W, ACC_W), row_blocks)


def proc_tabulate_sector(pager: _Pager, rows: list, title2: str) -> None:
    """PROC TABULATE ... TABLE SECTGROUP=' '*(SECTTYPE='' ALL='SUB-TOTAL')
    ALL='GRAND TOTAL', SUM=' '*(BALANCE='AMOUNT' NOACCT='NO. OF ACCT'*F=10.)
    / BOX='SECTFISS' RTS=25;"""
    data = [r for r in rows if r.get("PRODESC") == "TOTAL COMMERCIAL RETAILS" and (r.get("BALANCE") or 0) != 0]
    by_group = {}
    for r in data:
        by_group.setdefault(r.get("SECTGROUP"), []).append(r)

    full_sep  = _box_sep(FAC_W, AMT2_W, ACC_W)
    inner_sep = "|" + " " * SECT_SUB_W + "|" + "-" * SECT_SUB_W + "+" + "-" * AMT2_W + "+" + "-" * ACC_W + "|"

    row_blocks, grand_bal, grand_acct = [], 0.0, 0
    for group_key in sorted(by_group, key=_sort_key):
        subs = proc_summary(by_group[group_key], ["SECTTYPE"], ["BALANCE", "NOACCT"], missing=True)
        subs.sort(key=lambda s: _sort_key(s.get("SECTTYPE")))
        sub_bal, sub_acct = 0.0, 0
        for i, s in enumerate(subs):
            label = group_key if i == 0 else ""
            line = (f"|{(label or ''):<{SECT_SUB_W}}|{(s.get('SECTTYPE') or ''):<{SECT_SUB_W}}"
                     f"|{_fmt_tabulate_amt(s.get('BALANCE'), AMT2_W)}|{_fmt_cnt(s.get('NOACCT'), ACC_W)}|")
            row_blocks.append((line, inner_sep))
            sub_bal += s.get("BALANCE") or 0.0
            sub_acct += int(s.get("NOACCT") or 0)
        subtotal_line = f"|{'':<{SECT_SUB_W}}|{'SUB-TOTAL':<{SECT_SUB_W}}|{_fmt_tabulate_amt(sub_bal, AMT2_W)}|{_fmt_cnt(sub_acct, ACC_W)}|"
        row_blocks.append((subtotal_line, full_sep))
        grand_bal += sub_bal
        grand_acct += sub_acct

    total_line = f"|{'GRAND TOTAL':<{FAC_W}}|{_fmt_tabulate_amt(grand_bal, AMT2_W)}|{_fmt_cnt(grand_acct, ACC_W)}|"
    row_blocks.append((total_line, None))
    row_blocks.append((_box_border(FAC_W, AMT2_W, ACC_W), None))

    pager.render_box(title2, "SECTFISS", (FAC_W, AMT2_W, ACC_W), row_blocks)


report_lines: list = []
pager = _Pager(report_lines)

_T = lambda label: f'{label} AS AT {REPTMON}/{REPTYEAR}'  # noqa: E731 -- mirrors "&REPTMON/&REPTYEAR" title text

proc_print_prodesc(pager, ALMLOAN_v2, _T("ALL LOANS"), where=lambda r: r["PRODESC"] != "HOUSE FINANCING SOLD TO CAGAMAS")
proc_print_prodesc(pager, ALMHFSC, _T("ALL LOANS"), where=lambda r: r["PRODESC"] == "HOUSE FINANCING SOLD TO CAGAMAS")
proc_print_prodesc(pager, ALMLOAN2_v1, _T("RETAILS LOANS"))
proc_print_prodesc(pager, ALM2CRF_v1, _T("COMMERCIAL RETAIL LOANS"))
proc_print_prodesc(pager, ALMLOAN_v3, _T("SME LOANS"), where=lambda r: r["PRODESC"] != "HOUSE FINANCING SOLD TO CAGAMAS")
proc_print_prodesc(pager, ALMLOAN_v3, _T("SME LOANS"), where=lambda r: r["PRODESC"] == "HOUSE FINANCING SOLD TO CAGAMAS")
proc_print_prodesc(pager, ALMLOAN2_v2, _T("RETAILS SME LOANS"))
proc_print_prodesc(pager, DBE_v2, _T("OF WHICH : SME DBE"), where=lambda r: r["PRODESC"] != "HOUSE FINANCING SOLD TO CAGAMAS")
proc_print_prodesc(pager, DBE_v2, _T("OF WHICH : SME DBE"), where=lambda r: r["PRODESC"] == "HOUSE FINANCING SOLD TO CAGAMAS")
proc_print_prodesc(pager, ALMLOAN3, _T("OF WHICH : RETAILS SME DBE"))
proc_print_prodesc(pager, DNBFI_v2, _T("OF WHICH : SME DNBFI"), where=lambda r: r["PRODESC"] != "HOUSE FINANCING SOLD TO CAGAMAS")
proc_print_prodesc(pager, DNBFI_v2, _T("OF WHICH : SME DNBFI"), where=lambda r: r["PRODESC"] == "HOUSE FINANCING SOLD TO CAGAMAS")
proc_print_prodesc(pager, DNBFI2_v2, _T("OF WHICH : RETAILS SME DNBFI"))
proc_print_prodesc(pager, FBE_v2, _T("OF WHICH : SME FE"), where=lambda r: r["PRODESC"] != "HOUSE FINANCING SOLD TO CAGAMAS")
proc_print_prodesc(pager, FBE_v2, _T("OF WHICH : SME FE"), where=lambda r: r["PRODESC"] == "HOUSE FINANCING SOLD TO CAGAMAS")
proc_print_prodesc(pager, FBE2_v2, _T("OF WHICH : RETAILS SME FE"))
proc_print_prodesc(pager, ALMBTRD, _T("BANK TRADE"))
proc_print_prodesc(pager, ALMBTRD2, _T("SME BANK TRADE"))
proc_print_prodesc(pager, DBEBT_v2, _T("OF WHICH : SME DBE BANK TRADE"))
proc_print_prodesc(pager, DNBFIBT_v2, _T("OF WHICH : SME DNBFI BANK TRADE"))
proc_print_prodesc(pager, FBEBT_v2, _T("OF WHICH : SME FE BANK TRADE"))

proc_tabulate_type(pager, ALMPROD, f"TOTAL COMMERCIAL RETAIL FINANCING BY FACILITY AS AT {RDATE}")
proc_tabulate_sector(pager, ALMSEC, f"TOTAL COMMERCIAL RETAIL FINANCING BY SECTOR AS AT {RDATE}")

# ============================================================================
# STEP 13: WRITE OUTPUTS
# ============================================================================
print("\nStep 13: Writing outputs...")

with open(OUTPUT_FILE, "w", encoding="latin1") as fh:
    for ln in report_lines:
        fh.write(ln + "\n")
print(f"  SASLIST report written : {OUTPUT_FILE}  ({len(report_lines):,} lines)")

# ----------------------------------------------------------------------------
# MFRS datasets -> real .sas7bdat via saspy
# ----------------------------------------------------------------------------
def write_mfrs_datasets(datasets: list) -> None:
    """Write (member_name, polars_df, char_lengths) tuples into the MFRS SAS
    library as .sas7bdat. One SAS session is used for all members."""
    sas = saspy.SASsession(cfgname=SASPY_CFGNAME) if SASPY_CFGNAME else saspy.SASsession()
    try:
        sas.saslib(MFRS_LIBREF, path=str(OUTPUT_MFRS_DIR))
        for member, df, char_lengths in datasets:
            # SAS numerics are doubles; PRODESC is a character column
            pdf = df.with_columns(
                [pl.col(c).cast(pl.Float64) for c, t in df.schema.items() if t != pl.Utf8]
            ).to_pandas()
            sas.df2sd(pdf, table=member, libref=MFRS_LIBREF, char_lengths=char_lengths)
    finally:
        sas.endsas()


mast_br_df = pl.DataFrame(
    mfrs_mast_br_rows,
    schema={"ACCTNO": pl.Int64, "PRODESC": pl.Utf8, "NOACCT": pl.Float64},
)
alm_cr_df = pl.DataFrame(
    mfrs_alm_cr_rows,
    schema={"ACCTNO": pl.Int64, "NOTENO": pl.Int64, "PRODESC": pl.Utf8, "NOACCT": pl.Float64},
)

write_mfrs_datasets([
    (OUTPUT_MFRS_MAST_BR_MEMBER, mast_br_df, {"PRODESC": 35}),   # FORMAT PRODESC $35.
    (OUTPUT_MFRS_ALM_CR_MEMBER,  alm_cr_df,  {"PRODESC": 35}),
])
print(f"  MFRS.MAST_BR written   : {OUTPUT_MFRS_MAST_BR_FILE}  ({len(mfrs_mast_br_rows):,} rows)")
print(f"  MFRS.ALM_CR written    : {OUTPUT_MFRS_ALM_CR_FILE}  ({len(mfrs_alm_cr_rows):,} rows)")

# ============================================================================
# STEP 14: SFTP TO DATA REPORT REPOSITORY SYSTEM (DRR)
# ============================================================================
def sftp_upload_to_drr(local_file: Path, remote_name: str) -> None:
    """Equivalent of the ask.py RUNSFTP step (PIBB branch):
        cd "/FD-BNM REPORTING/PIBB/BNM RPTG/BNM RPTG_SUB"
        PUT //SAP.PIBB.EIIBNM01.TEXT  EIIBNM01.TXT
    """
    sftp_id, sftp_pw, host_ip, _host_key = get_sftp_info(DRR_HOST_DESC)

    ssh = paramiko.SSHClient()
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    print(f"  Connecting to DRR host {host_ip} as {sftp_id} ...")
    ssh.connect(hostname=host_ip, username=sftp_id, password=sftp_pw)
    sftp = ssh.open_sftp()
    try:
        try:
            sftp.chdir(DRR_REMOTE_DIR)
        except IOError:
            sys.exit(f"Aborting: Remote DRR folder '{DRR_REMOTE_DIR}' not found")
        print(f"  SFTP upload: {local_file.name} -> {DRR_REMOTE_DIR}/{remote_name}")
        sftp.put(str(local_file), remote_name)
    finally:
        sftp.close()
        ssh.close()
    print("  DRR upload complete.")


print("\nStep 14: Uploading report to DRR via SFTP...")
sftp_upload_to_drr(OUTPUT_FILE, DRR_REMOTE_FILE)

print("\nEIIBNM01 complete.")
