#!/usr/bin/env python3
"""
Program  : EIWIBT1C.py
Purpose  : Undrawn Trade Bills by Collaterals with Remaining Maturity (PIBB)

Source references (SAS DDs):
  BNM       -> SAP.IBT.SASDATA             -> IBTMAST detail file (ibtmast*.sas7bdat)
  BNMDAILY  -> SAP.IBT.SASDATA.DAILY(0)    -> IBTDTL detail file (ibtdtl*.sas7bdat)
  BTCOLL    -> SAP.PIBB.MNICOL(0)          -> NOT referenced by any DATA/PROC step in the
                                               original source
  EIWIBT1C  -> SAP.PIBB.EIWIBT1C.TEXT      -> output text report (RECFM=FB, LRECL=150)

Dependency: %INC PGM(PBBLNFMT)
  Only $BTPROD. and $BTPRODI. formats are referenced by this program
  (format_btprod / format_btprodi).

Schema:
  IBTDTL  (detail) : BRANCH, ACCTNO, TRANSREF, LIABCODE, DIRCTIND, OUTSTAND,
                      ISSDTE, EXPRDATE
  IBTMAST (master) : ACCTNO, SUBACCT, LIABCODE
                      (assumed NOT to carry BRANCH/PRODCD/OUTSTAND - those are
                      supplied purely from the BTRADIA summary on merge, matching
                      SAS's last-dataset-wins MERGE semantics.)
"""

import calendar
import gc
import sys
import tempfile
from pathlib import Path
from datetime import date, datetime
from typing import Optional

import duckdb
import pandas as pd
import paramiko
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from PBBLNFMT import format_btprod, format_btprodi

# ============================================================
# CONTROL FILE CONFIGURATION
# ============================================================
CTL_BATCH_DTTM = Path("/sasdata/dwh/control/ctl_dwh_batch_dttm.sas7bdat")
BATCH_SOURCE   = "SAS"          # SOURCE_SYSTEM_CD used for report date

PROGRAM_NAME   = "EIWIBT1C"

# ----------------------------------------------------------------------------
# RUN SCHEDULE (by REPORT DATE = batch date of BATCH_SOURCE)
#   ONLY(022) LAST(001) DAY(DAY) MONTH  -> 22nd and last day of every month
# ----------------------------------------------------------------------------
SCHEDULED_DAYS   = {22}
RUN_ON_MONTH_END = True

def get_batch_date(source_system_cd: str) -> date:
    """Read BATCH_DTTM for the given SOURCE_SYSTEM_CD from the control file."""
    ctl = pd.read_sas(str(CTL_BATCH_DTTM), encoding="latin1")
    ctl["SOURCE_SYSTEM_CD"] = ctl["SOURCE_SYSTEM_CD"].astype(str).str.strip()
    hit = ctl.loc[ctl["SOURCE_SYSTEM_CD"] == source_system_cd, "BATCH_DTTM"]
    if hit.empty:
        raise ValueError(f"SOURCE_SYSTEM_CD '{source_system_cd}' not found in {CTL_BATCH_DTTM}")
    return pd.Timestamp(hit.iloc[0]).date()


# ============================================================================
# HELPER: SCHEDULE CHECK (report-date driven)
# ============================================================================
def is_scheduled_run(report_date: date) -> bool:
    """True on the 22nd (week 3) and on the last day of the month (week 4)."""
    last_day = calendar.monthrange(report_date.year, report_date.month)[1]
    return (
        report_date.day in SCHEDULED_DAYS
        or (RUN_ON_MONTH_END and report_date.day == last_day)
    )


SFTP_CONTROL_FILE = Path("/sasdata/dwh/control/ctl_dwh_sftp_info.sas7bdat")


def get_sftp_info(host_desc: str):
    """
    Read one SFTP configuration row directly from the DWH control file
    (ctl_dwh_sftp_info.sas7bdat) for the given HOST_DESC.

    Returns (sftp_id, sftp_pw, host_ip, host_key).
    """
    if not SFTP_CONTROL_FILE.exists():
        raise FileNotFoundError(
            f"SFTP control file not found: {SFTP_CONTROL_FILE}"
        )

    ctl = pd.read_sas(str(SFTP_CONTROL_FILE), format="sas7bdat", encoding="latin1")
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


# ============================================================
# REPORT DATE DERIVATION (replaces DATA _NULL_ SET BNM.REPTDATE / CALL SYMPUT)
# ============================================================
REPTDATE  = get_batch_date(BATCH_SOURCE)
# REPTDATE  = date(2026, 6, 30)     # Testing date

if not is_scheduled_run(REPTDATE):
    print(f"{PROGRAM_NAME}: report date {REPTDATE:%d/%m/%Y} is not a scheduled "
          f"run date. Exiting without processing.")
    sys.exit(0)

REPTYEAR  = REPTDATE.strftime("%y")      # YEAR2.
REPTMON   = REPTDATE.strftime("%m")      # Z2.
REPTDAY   = REPTDATE.strftime("%d")      # Z2.
RDATE     = REPTDATE.strftime("%d/%m/%y")  # DDMMYY8.

# SAS: SELECT(DAY(REPTDATE)) WHEN 8 -> 1, 15 -> 2, 22 -> 3, OTHERWISE 4
NOWK = {8: "1", 15: "2", 22: "3"}.get(REPTDATE.day, "4")

# ============================================================
# PATH CONFIGURATION
# ============================================================
# Production Path
BASE_DIR      = Path("/dwh")
IBTMAST_INPUT = BASE_DIR / "ibtrade"
IBTDL_INPUT   = BASE_DIR / "ibtrad_d"
OUTPUT_DIR    = Path("/host_pq/mis/output/report/EIWIBT1C")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# # Testing Path
# BASE_DIR   = Path("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS")
# IBTMAST_INPUT  = Path("/stgsrcsys/host/uat/AII/from_dwh")
# IBTDL_INPUT  = Path("/stgsrcsys/host/uat/AII/from_dwh")
# OUTPUT_DIR = BASE_DIR / "output" / "EIWIBT1C"
# OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# SAS: BNM.IBTMAST&REPTMON&NOWK  and  BNMDAILY.IBTDTL&REPTYEAR&REPTMON&REPTDAY
IBTMAST_FILE = IBTMAST_INPUT / f"ibtmast{REPTMON}{NOWK}{REPTYEAR}.sas7bdat"
IBTDTL_FILE  = IBTDL_INPUT   / f"ibtdtl{REPTYEAR}{REPTMON}{REPTDAY}.sas7bdat"

# Static filename: original SAP.PIBB.EIWIBT1C.TEXT dataset name carries no date
OUTPUT_FILE = OUTPUT_DIR / f"EIWIBT1C{REPTDAY}{REPTMON}.txt"

# ------------------------------------------------------------
# SFTP CONFIGURATION (DRR - Data Report Repository System)
# From FTPIBT1C JCL (RUNSFTP step, DRR#SFTP):
#   cd "FD-BNM REPORTING/PIBB/BNM RPTG"
#   PUT //SAP.PIBB.EIWIBT1C.TEXT  EIWIBT1C%ODD.%OMM..TXT
# ------------------------------------------------------------
DRR_HOST_DESC  = "Data Report Repository (DRR)"      # HOST_DESC in ctl_dwh_sftp_info
DRR_REMOTE_DIR = "FD-BNM REPORTING/PIBB/BNM RPTG"
DRR_REMOTE_PREFIX = "EIWIBT1C"

# Earlier FTP step (commented out in the original JCL): TEXTFILE\FIN directory
# FIN_REMOTE_DIR = "TEXTFILE/FIN"
# PUT //SAP.PIBB.EIWIBT1C.TEXT  EIWIBT1C%ODD.%OMM..TXT

CHUNK_ROWS = 500_000
TEMP_DIR   = None      # None = system temp; set a path if default temp is too small

PAGE_LENGTH    = 60
LRECL          = 150
ROW_WIDTH      = 8     # RTS=8 (used for the collateral report's box width formula)
VALUE_WIDTH    = 13    # FORMAT=13.2
CODE_COL_WIDTH = 6     # width of the BOX='BNMCODE' row-label column

# ============================================================
# LOCAL PROC FORMAT EQUIVALENTS (program-specific, not in PBBLNFMT)
# ============================================================
def format_typfmt(typ: int) -> str:
    """VALUE TYPFMT"""
    mapping = {
        1: 'PBB OWN FIXED DEPOSIT, 30308 (0%)',
        2: 'DISCOUNT HOUSE/CAGAMAS, 30314 (10%)',
        3: 'FIN INST FIXED DEPOSIT/GUARANTEE, 30332 (20%)',
        4: 'STATUTORY BODIES, 30336 (20%)',
        5: 'FIRST CHARGE, 30342 (50%)',
        6: 'SHARES/UNIT TRUSTS, 30360 (100%)',
        7: 'OTHERS, 30360 (100%)',
    }
    return mapping.get(typ, '')


def format_remfmt(months: float) -> str:
    """VALUE REMFMT (detailed remaining-maturity buckets)"""
    if months <= 0.255:
        return 'UP TO 1 WK     '
    elif months <= 1:
        return '>1 WK - 1 MTH  '
    elif months <= 3:
        return '>1 MTH - 3 MTHS'
    elif months <= 6:
        return '>3 - 6 MTHS    '
    elif months <= 12:
        return '>6 MTHS - 1 YR '
    return '>1 YEAR        '


def format_remfmts(months: float) -> str:
    """VALUE REMFMTS (yearly remaining-maturity bucket)"""
    return '<1 YEAR        ' if months <= 12 else '>1 YEAR        '


# ============================================================
# %COLL MACRO EQUIVALENT
# ============================================================
def classify_collateral(liabcode: str) -> int:
    liabcode = (liabcode or '').strip()
    if liabcode in ('007', '012', '013', '014', '021', '024', '048', '049'):
        return 1
    elif liabcode in ('017', '026', '029'):
        return 2
    elif liabcode in ('006', '011', '016', '030', '018', '027', '003'):
        return 3
    elif liabcode == '025':
        return 4
    elif liabcode == '050':
        return 5
    elif liabcode in ('015', '008', '042'):
        return 6
    return 7


# ============================================================
# PRODCD RESOLUTION (DIRCTIND-driven $BTPROD./$BTPRODI. lookup)
# ============================================================
def resolve_prodcd(liabcode: str, dirctind: str) -> Optional[str]:
    liabcode = (liabcode or '').strip()
    dirctind = (dirctind or '').strip()
    if liabcode != '':
        if dirctind == 'D':
            return format_btprod(liabcode)
        elif dirctind == 'I':
            return format_btprodi(liabcode)
    return None


def compute_origmt(issdte, exprdate) -> str:
    """ORIGMT = '20' default, '10' if EXPRDATE - ISSDTE < 366 days."""
    if issdte is None or exprdate is None:
        return '20'
    issdte = _as_date(issdte)
    exprdate = _as_date(exprdate)
    days = (exprdate - issdte).days
    return '10' if days < 366 else '20'


# def _as_date(value) -> Optional[date]:
#     if value is None:
#         return None
#     if isinstance(value, datetime):
#         return value.date()
#     if isinstance(value, date):
#         return value
#     return pd.Timestamp(value).date()


def _as_date(value) -> Optional[date]:
    if value is None:
        return None

    if isinstance(value, datetime):
        return value.date()

    if isinstance(value, date):
        return value

    # SAS date conversion:
    # SAS stores date as number of days since 01/01/1960
    if isinstance(value, (int, float)):
        return (pd.Timestamp("1960-01-01") + pd.Timedelta(days=value)).date()

    return pd.Timestamp(value).date()


# ============================================================
# %DCLVAR / %REMMTH MACRO EQUIVALENT
# ============================================================
def days_in_report_month(rptyear: int, rptmonth: int) -> int:
    """RD1-RD12 retain 31, RD4/RD6/RD9/RD11=30, RD2=28 (29 if RPYR leap)."""
    if rptmonth == 2:
        return 29 if rptyear % 4 == 0 else 28
    if rptmonth in (4, 6, 9, 11):
        return 30
    return 31


def compute_remaining_maturity(matdt: Optional[date], rptdate: date) -> float:
    """Replicates %REMMTH. REMMTH = REMY*12 + REMM + REMD/RPDAYS(RPMTH)."""
    if matdt is None:
        return 0.0

    rpyr = rptdate.year
    rpmth = rptdate.month
    rpday = rptdate.day
    rpdays_rpmth = days_in_report_month(rpyr, rpmth)

    mdyr = matdt.year
    mdmth = matdt.month
    mdday = matdt.day

    # NOTE (FLAG-01): the original SAS computes MD2 (leap check on MDYR) here,
    # but never actually references the MDDAYS array afterwards - only
    # RPDAYS(RPMTH) is used below. Preserved as a documented no-op for fidelity.
    # if mdmth == 2:
    #     _md2 = 29 if mdyr % 4 == 0 else 28  # unused, mirrors SAS dead code

    if mdday > rpdays_rpmth:
        mdday = rpdays_rpmth

    remy = mdyr - rpyr
    remm = mdmth - rpmth
    remd = mdday - rpday
    return remy * 12 + remm + remd / rpdays_rpmth


# ============================================================
# STEP 0 : sas7bdat -> temporary Parquet (chunked, not kept)
# ============================================================
def sas_to_parquet(src: Path, dst: Path, chunk_rows: int = CHUNK_ROWS) -> None:
    """Chunked .sas7bdat -> Parquet. Schema is locked on the first chunk."""
    writer, schema = None, None
    try:
        for chunk in pd.read_sas(str(src), encoding="latin1", chunksize=chunk_rows):
            # Force text columns to string so an all-null first chunk doesn't lock a null type
            for col in chunk.columns[chunk.dtypes == object]:
                chunk[col] = chunk[col].astype("string")
            table = pa.Table.from_pandas(chunk, preserve_index=False)
            if writer is None:
                schema = table.schema
                writer = pq.ParquetWriter(str(dst), schema, compression="snappy")
            else:
                table = table.cast(schema)
            writer.write_table(table)
            del chunk, table
            gc.collect()
    finally:
        if writer is not None:
            writer.close()


def read_sas_via_parquet(src: Path) -> pl.DataFrame:
    """Convert src to a temporary Parquet, read it through DuckDB, then
    delete the Parquet. Nothing is kept on disk after the read."""
    if not src.exists():
        raise FileNotFoundError(f"Input file not found: {src}")
    with tempfile.TemporaryDirectory(dir=TEMP_DIR) as tmp:
        tmp_parquet = Path(tmp) / f"{src.stem}.parquet"
        sas_to_parquet(src, tmp_parquet)
        con = duckdb.connect(database=":memory:")
        try:
            df = con.execute(
                f"SELECT * FROM read_parquet('{tmp_parquet.as_posix()}')"
            ).pl()
        finally:
            con.close()
    return df


# ============================================================
# INPUT LOADERS
# ============================================================
def load_ibtdtl() -> pl.DataFrame:
    return read_sas_via_parquet(IBTDTL_FILE)


def load_ibtmast() -> pl.DataFrame:
    return read_sas_via_parquet(IBTMAST_FILE)

# ============================================================
# DATA STEP EQUIVALENTS
# ============================================================
def build_btradi(ibtdtl: pl.DataFrame) -> pl.DataFrame:
    """DATA BTRADI (both steps): PRODCD assignment + ORIGMT derivation."""
    df = ibtdtl.with_columns([
        pl.col('LIABCODE').cast(pl.Utf8).str.strip_chars(),
        pl.col('DIRCTIND').cast(pl.Utf8).str.strip_chars(),
    ])

    prodcd_vals: list[Optional[str]] = []
    origmt_vals: list[str] = []
    for row in df.iter_rows(named=True):
        prodcd_vals.append(resolve_prodcd(row['LIABCODE'], row['DIRCTIND']))
        origmt_vals.append(compute_origmt(row.get('ISSDTE'), row.get('EXPRDATE')))

    return df.with_columns([
        pl.Series('PRODCD', prodcd_vals),
        pl.Series('ORIGMT', origmt_vals),
    ])


def build_btradia(btradi: pl.DataFrame) -> pl.DataFrame:
    """PROC SUMMARY NWAY MISSING CLASS BRANCH ACCTNO PRODCD VAR OUTSTAND SUM=."""
    return (
        btradi
        .group_by(['BRANCH', 'ACCTNO', 'PRODCD', 'LIABCODE'])
        .agg(pl.col('OUTSTAND').sum().alias('OUTSTAND'))
    )


def build_btradm(ibtmast: pl.DataFrame) -> pl.DataFrame:
    """PROC SORT ... OUT=BTRADM NODUPKEYS BY ACCTNO WHERE SUBACCT='OV'."""
    return (
        ibtmast
        .with_columns([
            pl.col('SUBACCT').cast(pl.Utf8).str.strip_chars(),
        ])
        .filter(pl.col('SUBACCT') == 'OV')
        .sort('ACCTNO')
        .unique(subset=['ACCTNO'], keep='first')
    )


def build_btrade(btradm: pl.DataFrame, btradia: pl.DataFrame) -> pl.DataFrame:
    """DATA BTRADE: MERGE BTRADM(IN=A) BTRADIA; BY ACCTNO; IF A;
    Left join keeping all master rows; BTRADIA supplies BRANCH/PRODCD/OUTSTAND
    (last-dataset-wins semantics, since BTRADM carries none of these columns)."""
    return btradm.join(btradia, on='ACCTNO', how='left')


def build_loan(btrade: pl.DataFrame) -> pl.DataFrame:
    """DATA LOAN: %COLL; BNMCODE = PRODCD;"""
    typ_vals = [classify_collateral(v) for v in btrade['LIABCODE'].to_list()]
    return btrade.with_columns([
        pl.Series('TYP', typ_vals),
        pl.col('PRODCD').alias('BNMCODE'),
    ])


def build_loan2(btradi: pl.DataFrame, rptdate: date) -> pl.DataFrame:
    """DATA LOAN2(KEEP=BRANCH BNMCODE TYP REMMTH OUTSTAND LIABCODE
                        ISSDTE EXPRDATE ACCTNO);
    NOTE (FLAG-01): TYP is listed in the original KEEP= but is never assigned
    in this SAS DATA step (only DATA LOAN computes TYP via %COLL). This is
    preserved as a missing/None column for structural fidelity; it has no
    effect since Reports 2 and 3 only use BNMCODE and REMMTH."""
    remmth_vals = [
        compute_remaining_maturity(_as_date(row.get('EXPRDATE')), rptdate)
        for row in btradi.iter_rows(named=True)
    ]

    df = btradi.with_columns([
        pl.col('PRODCD').alias('BNMCODE'),
        pl.Series('REMMTH', remmth_vals),
        pl.lit(None).alias('TYP'),
    ])

    df = df.filter(
        pl.col('BNMCODE').is_not_null() & (pl.col('BNMCODE').str.strip_chars() != '')
    )
    return df.select(['BRANCH', 'BNMCODE', 'TYP', 'REMMTH', 'OUTSTAND',
                       'LIABCODE', 'ISSDTE', 'EXPRDATE', 'ACCTNO'])


# ============================================================
# REPORT RENDERING (ASA carriage control, PROC TABULATE-style crosstabs)
# ============================================================
def fmt_value(v: Optional[float]) -> str:
    if v is None:
        v = 0.0
    return f"{v:{VALUE_WIDTH}.2f}"


def fmt_box_value(v, present: bool = True) -> str:
    """Box-table numeric cell. PROC TABULATE prints a bare '0' (no decimals)
    for a BNMCODE/REMMTH combination that has no matching detail rows at all;
    a combination that does have rows keeps the 2-decimal FORMAT=13.2 even
    when the resulting sum happens to equal zero."""
    if not present:
        return '0'.rjust(VALUE_WIDTH)
    v = float(v) if v is not None else 0.0
    return f"{v:{VALUE_WIDTH}.2f}"


def center_pad(text: str, width: int) -> str:
    """Center `text` within `width`, biasing any odd leftover space to the
    right (matches the SAS PROC TABULATE header centering; Python's built-in
    str.center() biases the extra space to the left instead)."""
    pad = max(width - len(text), 0)
    left = pad // 2
    right = pad - left
    return ' ' * left + text + ' ' * right


def wrap_label(label: str, width: int) -> tuple[str, str]:
    """Mimic PROC TABULATE's automatic column-header wrap: if a label fits
    within `width` it stays on one line (bottom row only); otherwise it is
    greedily word-wrapped onto two lines, matching how SAS wraps a heading
    that is wider than the column."""
    label = label.strip()
    if len(label) <= width:
        return '', label
    line1, line2 = '', ''
    for word in label.split(' '):
        candidate = f'{line1} {word}'.strip() if line1 else word
        if len(candidate) <= width:
            line1 = candidate
        else:
            line2 = f'{line2} {word}'.strip() if line2 else word
    return line1, line2


def title_block(title3: str, rdate_str: str, page_no: int) -> list[tuple[str, str]]:
    title = f"REPORT ID: EIWIBT1C{page_no:>113}"
    return [
        ('', title),
        ('', f'PUBLIC BANK BERHAD            DATE : {rdate_str}'),
        ('', title3),
        ('', ''),
    ]


def paginate(title3: str, rdate_str: str, body_lines: list[str],
             page_length: int = PAGE_LENGTH, start_page: int = 1) -> tuple[list[tuple[str, str]], int]:
    """Paginate report lines with page-numbered headings.

    Returns the rendered lines together with the next available page number,
    so subsequent report sections can continue the page count instead of
    restarting at 1.
    """
    header_len = len(title_block(title3, rdate_str, start_page))
    lines_per_page = max(page_length - header_len, 1)

    out: list[tuple[str, str]] = []
    page_no = start_page
    for i, line in enumerate(body_lines):
        if i % lines_per_page == 0:
            out.extend(title_block(title3, rdate_str, page_no))
            page_no += 1
        out.append(('', line))
    if not body_lines:
        out.extend(title_block(title3, rdate_str, page_no))
        page_no += 1
    return out, page_no


def build_report1(loan_df: pl.DataFrame, rdate_str: str, start_page: int = 1) -> tuple[list[tuple[str, str]], int]:
    """Render the collateral report in the PROC TABULATE page-by-branch layout.

    The expected EIWIBT1C text places each branch on its own page, with BNMCODE
    down the rows and collateral type/TOTAL across the columns.  Missing detail
    rows from the master/detail merge are excluded so unmatched master accounts
    do not produce all-zero branch rows.

    Returns the rendered lines together with the next available page number.
    """
    pdf = loan_df.select(['BRANCH', 'BNMCODE', 'TYP', 'OUTSTAND']).to_pandas()
    pdf = pdf[pdf['OUTSTAND'].notna()]
    pdf['BRANCH'] = pdf['BRANCH'].astype(str).str.strip().str.replace(r'\.0$', '', regex=True)
    pdf['BNMCODE'] = pdf['BNMCODE'].fillna('').astype(str).str.strip().str.replace(r'\.0$', '', regex=True)
    pdf = pdf[pdf['BNMCODE'] != '']
    pdf['TYP_LABEL'] = pdf['TYP'].apply(format_typfmt)

    pivot = pdf.pivot_table(index=['BRANCH', 'BNMCODE'], columns='TYP_LABEL',
                             values='OUTSTAND', aggfunc='sum', fill_value=0.0)
    typ_labels = list(pivot.columns)
    if not typ_labels:
        return paginate(' REPORT ON COLLATERAL', rdate_str, [], start_page=start_page)

    # Match the narrow PROC TABULATE output used by the reference report.  The
    # current data normally has one collateral column (OTHERS), but this also
    # supports additional TYP columns if they are present.
    out: list[tuple[str, str]] = []
    page_no = start_page
    for branch in sorted(pivot.index.get_level_values('BRANCH').unique()):
        out.extend(title_block(' REPORT ON COLLATERAL', rdate_str, page_no))
        branch_table = pivot.loc[branch]
        branch_table = branch_table.reindex(sorted(branch_table.index))
        width = ROW_WIDTH + (VALUE_WIDTH + 1) * (len(typ_labels) + 1)

        out.append(('', f'BRANCH {branch}'))
        out.append(('', '-' * width))
        header1 = '|BNMCO-' + ''.join(f'|{label.strip()[:VALUE_WIDTH].center(VALUE_WIDTH)}' for label in typ_labels) + '|' + ''.center(VALUE_WIDTH) + '|'
        header2 = '|DE    ' + ''.join(f'|{"(100%)".center(VALUE_WIDTH)}' for _ in typ_labels) + '|' + 'TOTAL'.center(VALUE_WIDTH) + '|'
        out.append(('', header1))
        out.append(('', header2))
        out.append(('', '|------' + '+-------------' * (len(typ_labels) + 1) + '|'))

        totals = {label: 0.0 for label in typ_labels}
        for bnmcode, rowvals in branch_table.iterrows():
            cells = [float(rowvals[label]) for label in typ_labels]
            for label, value in zip(typ_labels, cells):
                totals[label] += value
            out.append(('', f'|{str(bnmcode).ljust(6)[:6]}' + ''.join(f'|{fmt_value(v)}' for v in cells) + f'|{fmt_value(sum(cells))}|'))

        total_values = [totals[label] for label in typ_labels]
        out.append(('', '|TOTAL ' + ''.join(f'|{fmt_value(v)}' for v in total_values) + f'|{fmt_value(sum(total_values))}|'))
        out.append(('', '-' * width))
        page_no += 1

    return out, page_no


def build_report1_grand_total(loan_df: pl.DataFrame, rdate_str: str, page_no: int) -> tuple[list[tuple[str, str]], int]:
    """GRAND TOTAL page: the same PROC TABULATE box layout as build_report1's
    per-branch pages, but summed across all branches (BRANCH is dropped from
    the CLASS statement), rendered as one final page of the collateral report.
    """
    pdf = loan_df.select(['BNMCODE', 'TYP', 'OUTSTAND']).to_pandas()
    pdf = pdf[pdf['OUTSTAND'].notna()]
    pdf['BNMCODE'] = pdf['BNMCODE'].fillna('').astype(str).str.strip().str.replace(r'\.0$', '', regex=True)
    pdf = pdf[pdf['BNMCODE'] != '']
    pdf['TYP_LABEL'] = pdf['TYP'].apply(format_typfmt)

    pivot = pdf.pivot_table(index='BNMCODE', columns='TYP_LABEL',
                             values='OUTSTAND', aggfunc='sum', fill_value=0.0)
    typ_labels = list(pivot.columns)
    if not typ_labels:
        return paginate(' REPORT ON COLLATERAL', rdate_str, [], start_page=page_no)

    pivot = pivot.reindex(sorted(pivot.index))
    header1 = '|BNMCO-' + ''.join(f'|{center_pad(label.strip()[:VALUE_WIDTH], VALUE_WIDTH)}' for label in typ_labels) + '|' + center_pad('', VALUE_WIDTH) + '|'
    header2 = '|DE    ' + ''.join(f'|{center_pad("(100%)", VALUE_WIDTH)}' for _ in typ_labels) + '|' + center_pad('TOTAL', VALUE_WIDTH) + '|'
    width = len(header1)

    out: list[tuple[str, str]] = []
    out.extend(title_block(' REPORT ON COLLATERAL', rdate_str, page_no))
    out.append(('', 'GRAND TOTAL'))
    out.append(('', '-' * width))
    out.append(('', header1))
    out.append(('', header2))
    out.append(('', '|------' + '+-------------' * (len(typ_labels) + 1) + '|'))

    totals = {label: 0.0 for label in typ_labels}
    for bnmcode, rowvals in pivot.iterrows():
        cells = [float(rowvals[label]) for label in typ_labels]
        for label, value in zip(typ_labels, cells):
            totals[label] += value
        out.append(('', f'|{str(bnmcode).ljust(6)[:6]}' + ''.join(f'|{fmt_value(v)}' for v in cells) + f'|{fmt_value(sum(cells))}|'))

    total_values = [totals[label] for label in typ_labels]
    out.append(('', '|TOTAL ' + ''.join(f'|{fmt_value(v)}' for v in total_values) + f'|{fmt_value(sum(total_values))}|'))
    out.append(('', '-' * width))

    return out, page_no + 1


def build_two_way_report(loan2_df: pl.DataFrame, bucket_fn, bucket_labels: list[str],
                          title3: str, rdate_str: str, start_page: int = 1) -> tuple[list[tuple[str, str]], int]:
    """PROC TABULATE: CLASS BNMCODE REMMTH; VAR OUTSTAND;
    TABLE (BNMCODE=' ' ALL='TOTAL'),(REMMTH=' ' ALL='TOTAL')*OUTSTAND=' '*SUM=' '
          / BOX='BNMCODE' RTS=8;

    Rendered as the bordered BOX='BNMCODE' layout. A column heading wraps onto
    a second line only when it is wider than VALUE_WIDTH (matching PROC
    TABULATE's automatic header wrap) - so the row-label header prints as a
    single 'BNMCO-' line when every column fits on one line, or as the
    'BNMCO-' / 'DE' pair when at least one column needs to wrap.
    """
    pdf = loan2_df.select(['BNMCODE', 'REMMTH', 'OUTSTAND']).to_pandas()
    pdf['BNMCODE'] = pdf['BNMCODE'].fillna('').astype(str).str.strip()
    pdf['__BUCKET__'] = pdf['REMMTH'].apply(bucket_fn)

    pivot = pdf.pivot_table(index='BNMCODE', columns='__BUCKET__',
                             values='OUTSTAND', aggfunc='sum', fill_value=0.0)
    counts = pdf.pivot_table(index='BNMCODE', columns='__BUCKET__',
                              values='OUTSTAND', aggfunc='count', fill_value=0)
    for b in bucket_labels:
        if b not in pivot.columns:
            pivot[b] = 0.0
        if b not in counts.columns:
            counts[b] = 0
    pivot = pivot[bucket_labels]
    counts = counts[bucket_labels]
    pivot['TOTAL'] = pivot.sum(axis=1)
    counts['TOTAL'] = counts.sum(axis=1)
    grand_total = pivot.sum(axis=0)
    grand_total_counts = counts.sum(axis=0)

    wrapped = [wrap_label(label, VALUE_WIDTH) for label in bucket_labels]
    needs_two_lines = any(top for top, _ in wrapped)

    top_cells = [center_pad(top, VALUE_WIDTH) for top, _ in wrapped] + [center_pad('', VALUE_WIDTH)]
    bottom_cells = [center_pad(bottom, VALUE_WIDTH) for _, bottom in wrapped] + [center_pad('TOTAL', VALUE_WIDTH)]

    if needs_two_lines:
        header_lines = [
            '|BNMCO-' + ''.join(f'|{c}' for c in top_cells) + '|',
            '|DE    ' + ''.join(f'|{c}' for c in bottom_cells) + '|',
        ]
    else:
        header_lines = ['|BNMCO-' + ''.join(f'|{c}' for c in bottom_cells) + '|']

    sep = '|' + '-' * CODE_COL_WIDTH + '+' + '+'.join('-' * VALUE_WIDTH for _ in bottom_cells) + '|'
    border = '-' * len(sep)

    body: list[str] = [border] + header_lines + [sep]

    for bnmcode in sorted(pivot.index):
        rowvals = pivot.loc[bnmcode]
        rowcounts = counts.loc[bnmcode]
        label = (bnmcode or '(blank)').ljust(CODE_COL_WIDTH)[:CODE_COL_WIDTH]
        cells = '|'.join(
            fmt_box_value(rowvals[c], present=bool(rowcounts[c]))
            for c in bucket_labels + ['TOTAL']
        )
        body.append(f'|{label}|{cells}|')

    total_cells = '|'.join(
        fmt_box_value(grand_total[c], present=bool(grand_total_counts[c]))
        for c in bucket_labels + ['TOTAL']
    )
    body.append(f'|TOTAL |{total_cells}|')
    body.append(border)

    return paginate(title3, rdate_str, body, start_page=start_page)


# ============================================================
# OUTPUT WRITER (ASA carriage control)
# ============================================================
def write_report(output_path: Path, all_lines: list[tuple[str, str]]) -> None:
    with open(output_path, 'w', encoding='latin1', newline='') as f:
        for ctrl, text in all_lines:
            line = f"{ctrl}{text}"
            line = line[:LRECL] if len(line) > LRECL else line.ljust(LRECL)
            f.write(line + '\n')


# ============================================================
# SFTP UPLOAD TO DRR
# ============================================================
def drr_remote_filename() -> str:
    """EIWIBT1C%ODD.%OMM..TXT -> EIWIBT1C + DD + MM + .TXT
    (day and month taken from the SAS batch date, REPTDAY / REPTMON)."""
    return f"{DRR_REMOTE_PREFIX}{REPTDAY}{REPTMON}.TXT"


def sftp_upload_to_drr(local_path: Path, remote_name: str) -> None:
    """Upload the report text file to the DRR server.

    Equivalent of the JCL RUNSFTP step (lzopts notrim, mode=text): the file is
    already written as fixed 150-byte records, so it is uploaded as-is and
    trailing blanks are preserved.
    """
    if not local_path.exists():
        raise FileNotFoundError(f"Output file to upload not found: {local_path}")

    sftp_id, sftp_pw, host_ip, _host_key = get_sftp_info(DRR_HOST_DESC)

    ssh = paramiko.SSHClient()
    # HOST_KEY in ctl_dwh_sftp_info is blank for the DRR row, so host-key
    # pinning is not possible; the missing-key policy is auto-add.
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    print(f"  Connecting to DRR host {host_ip} as {sftp_id} ...")
    ssh.connect(hostname=host_ip, username=sftp_id, password=sftp_pw, timeout=30)
    try:
        sftp = ssh.open_sftp()
        try:
            try:
                sftp.chdir(DRR_REMOTE_DIR)
            except IOError:
                raise RuntimeError(
                    f"Remote DRR folder '{DRR_REMOTE_DIR}' not found"
                )

            print(f"  SFTP upload: {local_path.name} -> {DRR_REMOTE_DIR}/{remote_name}")
            sftp.put(str(local_path), remote_name)

            local_size = local_path.stat().st_size
            remote_size = sftp.stat(remote_name).st_size
            if remote_size != local_size:
                raise RuntimeError(
                    f"Upload size mismatch for {remote_name}: "
                    f"local={local_size}, remote={remote_size}"
                )
        finally:
            sftp.close()
    finally:
        ssh.close()
    print("  DRR upload complete.")


# ============================================================
# MAIN
# ============================================================
def main() -> None:
    rptdate = REPTDATE
    rdate_str = RDATE

    ibtdtl = load_ibtdtl()
    ibtmast = load_ibtmast()

    # print("\n===== IBTDTL Columns =====")
    # print(ibtdtl.columns)

    # print("\n===== IBTMAST Columns =====")
    # print(ibtmast.columns)
    
    btradi = build_btradi(ibtdtl)

    # print("\n===== DATE DEBUG =====")
    # for row in btradi.head(10).iter_rows(named=True):
    #     print(
    #         row["ISSDTE"],
    #         type(row["ISSDTE"]),
    #         row["EXPRDATE"],
    #         type(row["EXPRDATE"])
    #     )

    btradia = build_btradia(btradi)
    btradm = build_btradm(ibtmast)
    btrade = build_btrade(btradm, btradia)
    loan = build_loan(btrade)
    loan2 = build_loan2(btradi, rptdate)

    # print("\n===== REMMTH DEBUG =====")
    # print(
    #     loan2.select(
    #         [
    #             "BNMCODE",
    #             "EXPRDATE",
    #             "REMMTH"
    #         ]
    #     ).head(20)
    # )

    report1_lines, next_page = build_report1(loan, rdate_str, start_page=1)
    grand_total_lines, next_page = build_report1_grand_total(loan, rdate_str, next_page)
    report2_lines, next_page = build_two_way_report(
        loan2, format_remfmt,
        ['UP TO 1 WK     ', '>1 WK - 1 MTH  ', '>1 MTH - 3 MTHS',
         '>3 - 6 MTHS    ', '>6 MTHS - 1 YR ', '>1 YEAR        '],
        ' REPORT ON REMAINING MATURITY', rdate_str, start_page=next_page,
    )
    report3_lines, next_page = build_two_way_report(
        loan2, format_remfmts,
        ['<1 YEAR        ', '>1 YEAR        '],
        ' REPORT ON REMAINING MATURITY', rdate_str, start_page=next_page,
    )

    all_lines = report1_lines + grand_total_lines + report2_lines + report3_lines

    # Filename: original SAP.PIBB.EIWIBT1C.TEXT dataset name
    output_path = OUTPUT_FILE
    write_report(output_path, all_lines)

    print(f"Output written to: {output_path}")
    # print()
    # for ctrl, text in all_lines:
    #     print(text)

    # FTPIBT1C: send SAP.PIBB.EIWIBT1C.TEXT to DRR
    print("\nUploading report to DRR via SFTP...")
    sftp_upload_to_drr(output_path, drr_remote_filename())

if __name__ == "__main__":
    main()
