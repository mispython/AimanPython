#!/usr/bin/env python3
"""
Program : EIIWKAPE.py
Purpose : Weekly (Daily) KAPITI Stock Report - Specified & Non-Specified
          RENTAS Securities from Trading Book, for Public Islamic Bank
          Berhad (PIBB). Produces the variance report between KAPITI and
          WALKER, and the Rev Repo report, then dispatches PIBELQ's
          per-day detail Eligible Liabilities report (DAY A - DAY I).

Dependency:
    %INC PGM(PIBELQ);  -> converted separately as PIBELQ.py
    from PIBELQ import build_elw1, prtel, prteli

Dependency note (PBBELF):
    PIBELQ.py (not this program) uses PBBELF.EL_DEFINITIONS /
    ELI_DEFINITIONS as the EL/ELI item catalogue. This program does not
    reference PBBELF directly, so it is not imported here.

============================================================================
PHYSICAL INPUT DATASETS USED BY THIS PROGRAM
============================================================================
1. BNMK REP4X  (SAS libref BNMK -> SAP.PIBB.DKAPITI.SASDATA)
   File     : rep4x<REPTYEAR><REPTMON><WK>.sas7bdat
   Path     : INPUT_BNMK_REP4X_DIR
   Used in  : Step 5 - build REP4 (BNMCODE remap 3723...->3523...,
              filtered UTREF IN ('DLG','IDLG'), UTSTY NOT IN ('BMN','CB1'))

2. BNMK REP2   (SAS libref BNMK -> SAP.PIBB.DKAPITI.SASDATA)
   File     : rep2<REPTMON><WK>.sas7bdat
   Path     : INPUT_BNMK_REP2_DIR
   Used in  : Step 6 - build REP2 (union with REP4, BNMCODG derivation) ->
              feeds the RENTAS securities report (Step 7)
              Step 9 - raw REP0 (Rev Repo at purchase proceeds report),
              read independently from the *unmodified* dataset (SAS SET
              BNMK.REP2&REPTMON&WK directly, not the reworked work.REP2)
              NOTE: this is the SAME physical dataset that PIBELQ.py reads
              as rep2<REPTMON><NOWK> since NOWK == WK in this program.

3. BNMS ELSCD  (SAS libref BNMS -> SAP.PIBB.RDAL1)
   File     : elscd<REPTMON><WK>.sas7bdat
   Path     : INPUT_BNMS_ELSCD_DIR
   Used in  : Step 8 - WALW variance source (union with BNM ELW)

4. BNM ELW     (SAS libref BNM  -> SAP.PIBB.D&TOYYYY)
   File     : elw<REPTMON><WK>.sas7bdat
   Path     : INPUT_BNM_ELW_DIR
   Used in  : Step 8 - WALW variance source (union with BNMS ELSCD)

------------------------------------------------------------------------
NON-FILE / DERIVED INPUTS
------------------------------------------------------------------------
- LOAN.REPTDATE and BNMK.REPTDATE: no reptdate.parquet/.sas7bdat exists.
  Both are derived from REPTDATE.py's get_reptdate_values() (see Steps 1-2).
- ELG.GOLD&REPTMON&NOWK: a single-row work dataset built inline by this
  program (Step 4) - not a physical file - and passed to PIBELQ.prtel /
  prteli as gold_df.
"""

import gc
import sys
import tempfile
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd
import paramiko
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from PIBELQ import build_elw1, prtel, prteli

# NOTE: %INC PGM stated in JCL, but PBB.PROGRAM library holds SAS source
# code (compiled macros), not data - it has no python equivalent to import.

# ============================================================================
# CONTROL FILE CONFIGURATION
# ============================================================================
CTL_DIR        = Path("/sasdata/dwh/control")
CTL_BATCH_DTTM = CTL_DIR / "ctl_dwh_batch_dttm.sas7bdat"   # all dates
CTL_SFTP_INFO  = CTL_DIR / "ctl_dwh_sftp_info.sas7bdat"    # all SFTP info
BATCH_SOURCE   = "SAS"                                     # SOURCE_SYSTEM_CD used for report date

PROGRAM_NAME   = "EIIWKAPE"

# ----------------------------------------------------------------------------
# RUN SCHEDULE (by REPORT DATE = batch date of BATCH_SOURCE)
#   ONLY(003) DAY(DAY) MONTH(JANUARY APRIL JULY OCTOBER)
#   ONLY(004) DAY(DAY) MONTH(JUNE)
#   ONLY(011) DAY(DAY) MONTH            -> every month
#   ONLY(018) DAY(DAY) MONTH            -> every month
#   ONLY(025) DAY(DAY) MONTH(NOVEMBER)
# Key = day of month, value = set of months (1-12) the program may run.
# ----------------------------------------------------------------------------
ALL_MONTHS = set(range(1, 13))
RUN_SCHEDULE = {
    3:  {1, 4, 7, 10},
    4:  {6},
    11: ALL_MONTHS,
    18: ALL_MONTHS,
    25: {11},
}

# ============================================================================
# PATH CONFIGURATION (each physical input kept independent)
# ============================================================================
# Production Path       KENA KONFEMKAN D%TOYYYY
BASE_DIR    = Path("/exdwh/host")
INPUT_BNMK_REP4X_DIR = BASE_DIR / "kapiti/pibb_sasdata_dly"     # bnmk_rep4x
INPUT_BNMK_REP2_DIR  = BASE_DIR / "kapiti/pibb_sasdata_dly"     # bnmk_rep2    (also used by PIBELQ)
INPUT_BNMK_TBL1_DIR  = BASE_DIR / "kapiti/pibb_sasdata_dly"     # bnmk_tbl1    (used by PIBELQ)
INPUT_BNMS_ELSCD_DIR = Path("/host/mis/input/rdal/pibb")        # bnms_elscd

ELW_PATH             = Path("/host_pq/mis/input/year")
# INPUT_BNM_ELW_DIR    = ELW_PATH / f"{REPTYEAR}" / "pibb"    # bnm_elw      (also used by PIBELQ)
# INPUT_BNMB_ELW_DIR   = ELW_PATH / f"{REPTYEAR}" / "pbb"     # bnmb_elw     (used by PIBELQ)

OUTPUT_DIR      = Path("/host_pq/mis/output/report/EIIWKAPE")
OUTPUT_NSRS_DIR = OUTPUT_DIR / "nsrs"

# # Testing Path
# BASE_DIR = Path("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS")
# STG_DIR  = Path("/stgsrcsys/host/uat/AII/KAPE/EII")

# INPUT_BNMK_REP4X_DIR = STG_DIR / "BNMK"                 # bnmk_rep4x
# INPUT_BNMK_REP2_DIR  = STG_DIR / "BNMK"                 # bnmk_rep2
# INPUT_BNMK_TBL1_DIR  = STG_DIR / "BNMK"                 # bnmk_tbl1
# INPUT_BNMS_ELSCD_DIR = STG_DIR / "BNMS"                 # bnms_elscd
# INPUT_BNM_ELW_DIR    = STG_DIR / "BNM"                  # bnm_elw
# INPUT_BNMB_ELW_DIR   = STG_DIR / "BNMB"                 # bnmb_elw

# # INPUT_BNMK_REP4X_DIR = STG_DIR / "BNMK" / "rep4x2026081.sas7bdat"
# # INPUT_BNMK_REP2_DIR  = STG_DIR / "BNMK" / "rep2081.sas7bdat"
# # INPUT_BNMS_ELSCD_DIR = STG_DIR / "BNMS" / "elscd081.sas7bdat"
# # INPUT_BNM_ELW_DIR    = STG_DIR / "BNM"  / "elw081.sas7bdat"

# OUTPUT_DIR      = BASE_DIR / "output" / "EIIWKAPE"
# OUTPUT_NSRS_DIR = BASE_DIR / "output" / "EIIWKAPE" / "nsrs"

# # Output file names (no date: the JCL names carry none)
# OUTPUT_FILE      = OUTPUT_DIR / "EIIWKAPD.txt"
# OUTPUT_NSRS_FILE = OUTPUT_NSRS_DIR / "EIIWKAPD.txt"

# Temporary parquet area (deleted when the program ends; None = system temp)
TEMP_DIR = None

for _d in (OUTPUT_DIR, OUTPUT_NSRS_DIR):
    _d.mkdir(parents=True, exist_ok=True)

# ============================================================================
# SFTP CONFIGURATION (credentials come from ctl_dwh_sftp_info.sas7bdat)
# ============================================================================
SFTP_HOST_DESC  = "Data Report Repository (DRR)"      # HOST_DESC in the control file
SFTP_REMOTE_DIR = "FD-BNM REPORTING/PIBB/BNM RPTG"

# ============================================================================
# GLOBAL CONFIGURATION
# ============================================================================
CHUNK_ROWS = 500_000
PAGE_SIZE = 60

_TMP    = tempfile.TemporaryDirectory(prefix="EIIWKAPE_", dir=TEMP_DIR)
TMP_DIR = Path(_TMP.name)

# ============================================================================
# HELPER: BATCH DATE FROM CONTROL FILE
# ============================================================================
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
    """True when report_date's day-of-month / month is in RUN_SCHEDULE."""
    months = RUN_SCHEDULE.get(report_date.day)
    return months is not None and report_date.month in months


# ============================================================================
# HELPER: SFTP INFO FROM CONTROL FILE + UPLOAD
# ============================================================================
def get_sftp_info(host_desc: str) -> dict:
    """Read SFTP_ID / SFTP_PW / HOST_IP for the given HOST_DESC from the control file."""
    ctl = pd.read_sas(str(CTL_SFTP_INFO), encoding="latin1")
    for col in ("SFTP_ID", "SFTP_PW", "HOST_IP", "HOST_DESC"):
        ctl[col] = ctl[col].fillna("").astype(str).str.strip()
    hit = ctl.loc[ctl["HOST_DESC"] == host_desc]
    if hit.empty:
        raise ValueError(f"HOST_DESC '{host_desc}' not found in {CTL_SFTP_INFO}")
    row = hit.iloc[0]
    return {"user": row["SFTP_ID"], "password": row["SFTP_PW"], "host": row["HOST_IP"]}


def sftp_put(host_desc: str, remote_dir: str, local_path: Path,
             remote_name: str, port: int = 22) -> None:
    """Upload local_path to remote_dir/remote_name on the host identified by host_desc."""
    info = get_sftp_info(host_desc)
    transport = paramiko.Transport((info["host"], port))
    try:
        transport.connect(username=info["user"], password=info["password"])
        sftp = paramiko.SFTPClient.from_transport(transport)
        try:
            sftp.chdir(remote_dir)
            sftp.put(str(local_path), remote_name)
        finally:
            sftp.close()
    finally:
        transport.close()


# ============================================================================
# HELPER: STREAM .sas7bdat -> TEMPORARY PARQUET (schema locked on first chunk)
# ============================================================================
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
        if writer is None:
            # Source has no rows: still write the schema so read_parquet works
            empty = pd.read_sas(str(src), encoding="latin1")
            for col in empty.columns[empty.dtypes == object]:
                empty[col] = empty[col].astype("string")
            table = pa.Table.from_pandas(empty, preserve_index=False)
            writer = pq.ParquetWriter(str(dst), table.schema, compression="snappy")
            writer.write_table(table)
    finally:
        if writer is not None:
            writer.close()


def convert_input(sas_path: Path, tag: str) -> Path:
    """Convert one .sas7bdat input to a temporary parquet file and return its path."""
    if not sas_path.exists():
        raise FileNotFoundError(f"[{tag}] input not found: {sas_path}")
    dst = TMP_DIR / f"{tag}.parquet"
    print(f"  [{tag}] Converting {sas_path.name} -> temporary parquet ...")
    sas_to_parquet(sas_path, dst)
    return dst


# ============================================================================
# STEP 1: REPORT DATE  (LOAN.REPTDATE equivalent -> batch date, source SAS)
# DATA REPTDAT1; SET LOAN.REPTDATE; SDESC='PUBLIC ISLAMIC BANK BERHAD'; ...
# ============================================================================
print("Step 1: Deriving report date (REPTDAT1)...")

REPTDATE = get_batch_date(BATCH_SOURCE)

if not is_scheduled_run(REPTDATE):
    print(f"{PROGRAM_NAME}: report date {REPTDATE:%d/%m/%Y} is not a scheduled "
          f"run date. Exiting without processing.")
    _TMP.cleanup()
    sys.exit(0)

REPTDAY = f"{REPTDATE.day:02d}"            # Z2.  (01, 16, 23, 30)
SDESC   = "PUBLIC ISLAMIC BANK BERHAD"
RDATE   = REPTDATE.strftime("%d/%m/%y")   # DDMMYY8.
RYEAR   = REPTDATE.strftime("%Y")          # YEAR4.
MTHNAM  = REPTDATE.strftime("%B").upper()  # MONNAME.  (see flag 2)

print(f"  SDESC  : {SDESC}")
print(f"  RDATE  : {RDATE}")
print(f"  RYEAR  : {RYEAR}")
print(f"  MTHNAM : {MTHNAM}")

# ============================================================================
# STEP 2: WEEK / MONTH DERIVATION  (BNMK.REPTDATE equivalent -> same batch date)
# DATA REPTDATE; SET BNMK.REPTDATE; MM=MONTH(SXDATE);
#   custom week buckets (1-8='4', 9-15='1', 16-22='2', else='3');
#   IF WK='4' THEN roll back one month (and one year if January).
# ============================================================================
print("\nStep 2: Deriving week/month bucket (REPTDATE)...")

SXDATE = REPTDATE
_day = SXDATE.day
if 1 <= _day <= 8:
    WK = "4"
elif 9 <= _day <= 15:
    WK = "1"
elif 16 <= _day <= 22:
    WK = "2"
else:
    WK = "3"

MM = SXDATE.month
if WK == "4":
    MM1 = MM - 1
    if MM1 == 0:
        MM1 = 12
    MM = MM1
    if MM == 12:
        # SXDATE = MDY(1,1,YEAR(SXDATE)) - 1  ->  31-Dec of prior year
        SXDATE = date(SXDATE.year, 1, 1) - timedelta(days=1)

NOWK     = WK                       # CALL SYMPUT('NOWK', WK) -- identical to WK
REPTMON  = f"{MM:02d}"              # Z2.
RPDATE   = SXDATE.strftime("%d/%m/%y")
REPTYEAR = SXDATE.strftime("%Y")    # YEAR4.

print(f"  WK / NOWK : {WK}")
print(f"  REPTMON   : {REPTMON}")
print(f"  REPTYEAR  : {REPTYEAR}")
print(f"  RPDATE    : {RPDATE}")

INPUT_BNM_ELW_DIR    = ELW_PATH / f"{REPTYEAR}" / "pibb"    # bnm_elw      (also used by PIBELQ)
INPUT_BNMB_ELW_DIR   = ELW_PATH / f"{REPTYEAR}" / "pbb"     # bnmb_elw     (used by PIBELQ)

# ============================================================================
# STEP 3: OUTPUT FILE NAMES 
# SASLIST DSN=SAP.PIBB.EIIWKAPD (catalogued, no date suffix in local name)
# ============================================================================
OUTPUT_FILE      = OUTPUT_DIR / f"EIIWKAPD_{REPTYEAR}{REPTMON}{REPTDAY}.txt"
OUTPUT_NSRS_FILE = OUTPUT_NSRS_DIR / f"EIIWKAPD_{REPTYEAR}{REPTMON}{REPTDAY}.txt"

# PUT //SAP.PIBB.EIIWKAPD  EIIWKAPD_MTH.TXT   (if NOWK='4')
# PUT //SAP.PIBB.EIIWKAPD  EIIWKAPD_WK&NOWK..TXT  (otherwise)
SFTP_REMOTE_NAME = f"EIIWKAPD_MTH{REPTMON}.TXT" if NOWK == "4" else f"EIIWKAPD_WK{NOWK}.TXT"

print(f"  Output file        : {OUTPUT_FILE.name}")
print(f"  NSRS copy          : {OUTPUT_NSRS_FILE.name}")
print(f"  SFTP remote name   : {SFTP_REMOTE_NAME}")

# ============================================================================
# ASA REPORT HELPERS
# ============================================================================
def _new_buf(width: int = 132) -> list:
    return [" "] * width


def _put(buf: list, col: int, text: str) -> None:
    start = col - 1
    for i, ch in enumerate(str(text)):
        if 0 <= start + i < len(buf):
            buf[start + i] = ch


def _line(buf: list, asa: str = " ") -> str:
    return asa + "".join(buf)


def _fmt_comma(value, width: int, decimals: int = 2) -> str:
    if value is None:
        return " " * width
    try:
        v = float(value)
    except (TypeError, ValueError):
        return " " * width
    s = f"{v:,.{decimals}f}"
    return s.rjust(width)[:width]


def _title_lines(*titles: str) -> list[str]:
    lines = []
    for i, t in enumerate(titles):
        buf = _new_buf()
        _put(buf, 1, t)
        lines.append(_line(buf, "1" if i == 0 else " "))
    return lines


def _render_pivot_report(
    df: pl.DataFrame,
    title_lines: list[str],
    row_col: str,
    all_label: str,
    class_col: str,
    value_specs: list[tuple],
    rts: int,
) -> list[str]:
    """
    Generic emulation of PROC TABULATE: rows = distinct row_col values plus
    an ALL/grand-total row, columns = distinct class_col values, each
    showing one or more summed value columns (COMMA-formatted).
    """
    # If there is no data, return nothing (no titles, no headers)
    if df.is_empty():
        return []
    
    lines = list(title_lines)

    class_vals = sorted(df[class_col].drop_nulls().unique().to_list())
    hdr = _new_buf()
    pos = rts + 1
    col_starts = {}
    for cv in class_vals:
        for (col, label, width, dec) in value_specs:
            col_starts[(cv, col)] = pos
            seg = cv if len(value_specs) == 1 else f"{cv[:width - len(label) - 1]} {label}"
            _put(hdr, pos, seg[:width].rjust(width))
            pos += width
    lines.append(_line(hdr))
    lines.append(" " + "-" * (pos - 2))

    grand = {}
    row_vals = sorted(df[row_col].drop_nulls().unique().to_list())
    for rv in row_vals:
        buf = _new_buf()
        _put(buf, 1, str(rv)[:rts])
        sub = df.filter(pl.col(row_col) == rv)
        for cv in class_vals:
            cell = sub.filter(pl.col(class_col) == cv)
            for (col, label, width, dec) in value_specs:
                val = float(cell[col].sum()) if len(cell) else 0.0
                grand[(cv, col)] = grand.get((cv, col), 0.0) + val
                _put(buf, col_starts[(cv, col)], _fmt_comma(val, width, dec))
        lines.append(_line(buf))

    buf = _new_buf()
    _put(buf, 1, all_label[:rts])
    for cv in class_vals:
        for (col, label, width, dec) in value_specs:
            _put(buf, col_starts[(cv, col)], _fmt_comma(grand.get((cv, col), 0.0), width, dec))
    lines.append(_line(buf))
    return lines


def _paginate_simple(lines: list[str], page_size: int, header_lines: list[str]) -> list[str]:
    """
    Paginate a list of lines where only the header lines (titles + column headers)
    need to be repeated on every page. No group reprinting.
    Ensures that the total number of lines per page NEVER exceeds page_size.
    """
    if not lines:
        return []

    # Separate header from data
    header_count = len(header_lines)
    data_lines = lines[header_count:]
    if not data_lines:
        return lines

    result = []
    page_buffer = []
    # Start the first page with the header lines
    page_buffer = header_lines.copy()
    # We will iterate over data lines and add them to page_buffer
    for line in data_lines:
        # Check if adding this line would exceed page_size
        if len(page_buffer) + 1 > page_size:
            # Flush current page
            result.extend(page_buffer)
            # Start a new page with the header and this line
            page_buffer = header_lines.copy()
            page_buffer.append(line)
        else:
            page_buffer.append(line)
    # Flush the last page
    if page_buffer:
        result.extend(page_buffer)
    return result


def _paginate_with_groups(lines: list[str], page_size: int, header_lines: list[str]) -> list[str]:
    """
    Paginate a list of lines that contains groups (FMTNAME printed only on first row).
    On each new page, reprint the header lines, and if the group continues,
    reprint the FMTNAME for that group at the top of the new page.
    Strictly enforces page_size lines per page.
    """
    if not lines:
        return []

    header_count = len(header_lines)
    data_lines = lines[header_count:]
    if not data_lines:
        return lines

    # Pre-scan data_lines to find group starts (lines with non-space at column 1)
    group_starts = []   # list of (index, fmtname)
    current_fmt = None
    for idx, line in enumerate(data_lines):
        if len(line) > 0 and line[0] != ' ':
            current_fmt = line[:7].strip()
            group_starts.append((idx, current_fmt))

    result = []
    page_buffer = header_lines.copy()
    # We'll build pages line by line, remembering the current group for reprint
    current_group_fmt = None
    # We need to know if we are at the start of a page to reprint group if needed
    # We'll keep a flag that indicates we are at the beginning of a page (after header)
    at_page_start = True

    for idx, line in enumerate(data_lines):
        # Check if this line is a group start
        is_group_start = (len(line) > 0 and line[0] != ' ')
        if is_group_start:
            current_group_fmt = line[:7].strip()

        # Check if adding this line would exceed page_size
        if len(page_buffer) + 1 > page_size:
            # Flush current page
            result.extend(page_buffer)
            # Start a new page with header
            page_buffer = header_lines.copy()
            at_page_start = True
            # If this line is NOT a group start and we have a current group, we need to reprint the group header
            if not is_group_start and current_group_fmt is not None:
                # Create a group header line
                buf = _new_buf()
                _put(buf, 1, current_group_fmt)
                group_line = _line(buf, " ")
                # Add the group header to the new page (it counts as one line)
                page_buffer.append(group_line)
            # Now add the current line
            page_buffer.append(line)
            at_page_start = False
        else:
            page_buffer.append(line)
            at_page_start = False

    # Flush last page
    if page_buffer:
        result.extend(page_buffer)
    return result


# ============================================================================
# STEP 4: ELG.GOLD&REPTMON&NOWK  (work dataset, single seed row - not a
# physical file, see module docstring)
# DATA ELG.GOLD&REPTMON&NOWK; ELDAY='DAYI'; BNMCODE='4929995000000Y';
#      AMOUNT=0.00;
# ============================================================================
print("\nStep 4: Building GOLD seed dataset...")

gold_df = pl.DataFrame({
    "ELDAY": ["DAYI"],
    "BNMCODE": ["4929995000000Y"],
    "AMOUNT": [0.00],
})

print("\nStep 5: Building REP4...")

rep4_cache = convert_input(
    INPUT_BNMK_REP4X_DIR / f"rep4x{REPTYEAR}{REPTMON}{WK}.sas7bdat", "bnmk_rep4x"
)

# con = duckdb.connect(database=":memory:")
# rep4 = con.execute(f"""
#     SELECT
#         CASE WHEN BNMCODE = '3723000000000Y' THEN '3523000000000Y' ELSE BNMCODE END AS BNMCODE,
#         CAST(UTSTY   AS VARCHAR) AS UTSTY,
#         CAST(UTREF   AS VARCHAR) AS UTREF,
#         CAST(ELDAY   AS VARCHAR) AS ELDAY,
#         CAST(AMOUNT  AS DOUBLE)  AS AMOUNT,
#         CAST(NETAMT  AS DOUBLE)  AS NETAMT,
#         CAST(COSTDED AS DOUBLE)  AS COSTDED
#     FROM read_parquet('{rep4_cache.as_posix()}')
#     WHERE UTREF IN ('DLG','IDLG')
#       AND UTSTY NOT IN ('BMN','CB1')
# """).pl()
# con.close()

con = duckdb.connect(database=":memory:")
rep4_raw = con.execute(f"""
    SELECT
        CASE WHEN BNMCODE = '3723000000000Y' THEN '3523000000000Y' ELSE BNMCODE END AS BNMCODE,
        CAST(UTSTY   AS VARCHAR) AS UTSTY,
        CAST(UTREF   AS VARCHAR) AS UTREF,
        CAST(ELDAY   AS VARCHAR) AS ELDAY,
        CAST(AMOUNT  AS DOUBLE)  AS AMOUNT
    FROM read_parquet('{rep4_cache.as_posix()}')
    WHERE UTREF IN ('DLG','IDLG')
      AND UTSTY NOT IN ('BMN','CB1')
""").pl()
con.close()

# Add missing columns that REP2_base has (NETAMT, COSTDED) with null/0.0
rep4 = rep4_raw.with_columns([
    pl.lit(None).cast(pl.Float64).alias("NETAMT"),   # or pl.lit(0.0)
    pl.lit(None).cast(pl.Float64).alias("COSTDED"),
])

print(f"  REP4 rows: {len(rep4):,}")

# ============================================================================
# STEP 6: REP2  (INPUT: BNMK REP2 - see module docstring item 2)
# DATA REP2; SET BNMK.REP2&REPTMON&WK REP4; remap codes; build BNMCODG;
# PROC SORT BY BNMCODG omitted -- the pivot renderer groups by row_col
# directly, so a pre-sort is unnecessary.
# ============================================================================
print("\nStep 6: Building REP2 (union with REP4, remap, BNMCODG)...")

rep2_cache = convert_input(
    INPUT_BNMK_REP2_DIR / f"rep2{REPTMON}{WK}.sas7bdat", "bnmk_rep2"
)

con = duckdb.connect(database=":memory:")
rep2_base = con.execute(f"""
    SELECT
        CAST(BNMCODE AS VARCHAR) AS BNMCODE,
        CAST(UTSTY   AS VARCHAR) AS UTSTY,
        CAST(UTREF   AS VARCHAR) AS UTREF,
        CAST(ELDAY   AS VARCHAR) AS ELDAY,
        CAST(AMOUNT  AS DOUBLE)  AS AMOUNT,
        CAST(NETAMT  AS DOUBLE)  AS NETAMT,
        CAST(COSTDED AS DOUBLE)  AS COSTDED
    FROM read_parquet('{rep2_cache.as_posix()}')
""").pl()
con.close()

rep2 = pl.concat([rep2_base, rep4.select(rep2_base.columns)], how="vertical")

_is_repo = pl.col("BNMCODE") == "3250000000000Y"
rep2 = rep2.with_columns([
    pl.when(_is_repo).then(pl.lit("REV")).otherwise(pl.col("UTSTY")).alias("UTSTY"),
    pl.when(_is_repo).then(pl.lit("REPO ")).otherwise(pl.col("UTREF")).alias("UTREF"),
    pl.when(_is_repo).then(pl.col("NETAMT")).otherwise(pl.col("AMOUNT")).alias("AMOUNT"),
])
rep2 = rep2.with_columns(
    pl.when(pl.col("BNMCODE") == "3752000000000Y")
    .then(pl.lit("3552000000000Y"))
    .otherwise(pl.col("BNMCODE"))
    .alias("BNMCODE")
)
rep2 = rep2.with_columns(
    (pl.col("BNMCODE") + "-" + pl.col("UTSTY") + " " + pl.col("UTREF").str.slice(0, 5)).alias("BNMCODG")
)
print(f"  REP2 rows: {len(rep2):,}")

# ============================================================================
# STEP 7: RENTAS SECURITIES REPORT  (PROC TABULATE #1)
# ============================================================================
print("\nStep 7: Rendering RENTAS securities report...")

title1 = _title_lines(
    f"PUBLIC BANK BERHAD -REPORT DATE {RDATE}",
    "SPECIFIED & NON-SPECIFIED RENTAS SECURITIES FROM TRADING BOOK",
    f"(DAILY KAPITI STOCK REPORT) WEEK {WK} {MTHNAM} {RYEAR}",
)
report1_lines = _render_pivot_report(
    rep2, title1,
    row_col="BNMCODG", all_label="TOTAL RM MARKETABLE SECURITIES",
    class_col="ELDAY", value_specs=[("AMOUNT", "", 16, 2)], rts=30,
)

# ============================================================================
# STEP 8: VARIANCE REPORT  (INPUT: BNMS ELSCD + BNM ELW - see module
# docstring items 3 & 4; PROC SUMMARY REPOV / WALW, MERGE, TABULATE #2)
# ============================================================================
print("\nStep 8: Building variance report (KAPITI vs WALKER)...")

repov = rep2.group_by(["BNMCODE", "ELDAY"]).agg(pl.col("AMOUNT").sum().alias("AMOUNT"))

elscd_cache = convert_input(
    INPUT_BNMS_ELSCD_DIR / f"elscd{REPTMON}{WK}.sas7bdat", "bnms_elscd"
)

elw_cache = convert_input(
    INPUT_BNM_ELW_DIR / f"elw{REPTMON}{WK}.sas7bdat", "bnm_elw"
)

con = duckdb.connect(database=":memory:")
walw_base = con.execute(f"""
    SELECT CAST(BNMCODE AS VARCHAR) BNMCODE, CAST(ELDAY AS VARCHAR) ELDAY,
           CAST(AMOUNT AS DOUBLE) AMOUNT
    FROM read_parquet('{elscd_cache.as_posix()}')
    UNION ALL
    SELECT CAST(BNMCODE AS VARCHAR) BNMCODE, CAST(ELDAY AS VARCHAR) ELDAY,
           CAST(AMOUNT AS DOUBLE) AMOUNT
    FROM read_parquet('{elw_cache.as_posix()}')
""").pl()
con.close()

walw = walw_base.group_by(["BNMCODE", "ELDAY"]).agg(pl.col("AMOUNT").sum().alias("WALWAMT"))

# MERGE REPOV(IN=A) WALW(IN=B); BY BNMCODE ELDAY; IF A;  -> left join, keep REPOV
variance_df = repov.join(walw, on=["BNMCODE", "ELDAY"], how="left").with_columns(
    pl.col("WALWAMT").fill_null(0.0)
).with_columns(
    (pl.col("AMOUNT") - pl.col("WALWAMT")).alias("VARIANC")
)

title2 = _title_lines("VARIANCE BETWEEN KAPITI AND WALKER")
report2_lines = _render_pivot_report(
    variance_df, title2,
    row_col="BNMCODE", all_label="TOTAL ",
    class_col="ELDAY",
    value_specs=[
        ("AMOUNT", "KAPITI", 16, 2),
        ("WALWAMT", "WALKER", 16, 2),
        ("VARIANC", "VARIANCE", 16, 2),
    ],
    rts=34,
)

# ============================================================================
# STEP 9: REV REPO AT PURCHASE PROCEEDS REPORT  (REP0, TABULATE #3)
# DATA REP0; SET BNMK.REP2&REPTMON&WK;  -- raw physical REP2 (same input
# as Step 6 item 2), read directly rather than from the reworked work.REP2,
# since SAS re-reads the physical dataset here instead of reusing work.REP2.
# ============================================================================
print("\nStep 9: Building Rev Repo report...")

rep0 = rep2_base.filter(pl.col("BNMCODE") == "3250000000000Y").with_columns(
    (pl.col("BNMCODE") + "-" + pl.col("UTSTY") + " " + pl.col("UTREF").str.slice(0, 5)).alias("BNMCODG")
)

title3 = _title_lines("REV REPO AT PURCHASE PROCEEDS")
report3_lines = _render_pivot_report(
    rep0, title3,
    row_col="BNMCODG", all_label="TOTAL ",
    class_col="ELDAY",
    value_specs=[
        ("AMOUNT", "AMOUNT", 16, 2),
        ("COSTDED", "(-) PURC PROC.", 16, 2),
        ("NETAMT", "MARKET SEC ", 16, 2),
    ],
    rts=30,
)

del rep2_base, repov, walw_base, walw
gc.collect()

# ============================================================================
# STEP 10: PIBELQ DAILY EL DETAIL REPORTS  (%PRTEL DAYA..DAYH, %PRTELI DAYI)
# Consumes: BNMK REP2 / BNMK TBL1 / BNM ELW / BNMB ELW - all documented
# in PIBELQ.py's own module docstring, kept as separate physical inputs.
# ============================================================================
print("\nStep 10: Rendering PIBELQ daily EL detail reports...")

# Inputs owned by this program and handed to PIBELQ (%INC equivalent).
# BNMK REP2 and BNM ELW are the same physical files as Steps 6 and 8
# (NOWK == WK), so their temporary parquet files are reused.
tbl1_cache = convert_input(
    INPUT_BNMK_TBL1_DIR / f"tbl1{REPTMON}{NOWK}.sas7bdat", "bnmk_tbl1"
)
bnmb_elw_cache = convert_input(
    INPUT_BNMB_ELW_DIR / f"elw{REPTMON}{NOWK}.sas7bdat", "bnmb_elw"
)

elw1 = build_elw1(SDESC, bnm_elw_pq=elw_cache, bnmb_elw_pq=bnmb_elw_cache)

pibelq_lines: list[str] = []
for day_code in ("DAYA", "DAYB", "DAYC", "DAYD", "DAYE", "DAYF", "DAYG", "DAYH"):
    pibelq_lines.extend(
        prtel(
            day_code,
            sdesc=SDESC, rdate=RDATE,
            gold_df=gold_df, rep4_df=rep4, elw1=elw1,
            rep2_pq=rep2_cache, tbl1_pq=tbl1_cache,
        )
    )

pibelq_lines.extend(
    prteli(
        "DAYI",
        nowk=NOWK, rdate=RDATE,
        gold_df=gold_df, rep4_df=rep4, elw1=elw1,
        rep2_pq=rep2_cache, tbl1_pq=tbl1_cache,
    )
)

del elw1, gold_df, rep4, rep2, rep0, variance_df
gc.collect()

# ============================================================================
# STEP 11: PAGINATE (only if needed) AND WRITE OUTPUT
# ============================================================================
print("\nStep 11: Paginating and writing output...")

def extract_header_lines(block_lines: list[str]) -> list[str]:
    """Extract the header lines (titles, column header, dashed line)."""
    header = []
    for line in block_lines:
        header.append(line)
        if "---" in line:  # dashed line indicates end of header
            break
    return header

def paginate_block(block: list[str], page_size: int, with_groups: bool = False) -> list[str]:
    """
    Paginate a single block of lines (either pivot or detail).
    If the block fits on one page, return it unchanged (faster).
    """
    if not block:
        return []
    header = extract_header_lines(block)
    header_count = len(header)
    total_lines = len(block)
    # If the whole block fits on one page, no need to paginate
    if total_lines <= page_size:
        return block

    data_lines = block[header_count:]
    if not data_lines:
        return block

    if with_groups:
        # Use group-aware pagination
        return _paginate_with_groups(block, page_size, header)
    else:
        return _paginate_simple(block, page_size, header)

# Paginate pivot reports (no groups)
paginated_reports = []
for report_lines in [report1_lines, report2_lines, report3_lines]:
    if report_lines:
        paginated_reports.extend(paginate_block(report_lines, PAGE_SIZE, with_groups=False))

# Split pibelq_lines into day blocks, including the bank name
detail_positions = [
    idx for idx, line in enumerate(pibelq_lines)
    if "DETAIL TOTAL ELIGIBLE LIABILITIES ITEMS FOR : DAY" in line
]

day_blocks = []
for k, pos in enumerate(detail_positions):
    block_start = pos
    if pos > 0 and pibelq_lines[pos - 1].strip().startswith("PUBLIC ISLAMIC BANK BERHAD"):
        block_start = pos - 1

    if k + 1 < len(detail_positions):
        next_pos = detail_positions[k + 1]
        if next_pos > 0 and pibelq_lines[next_pos - 1].strip().startswith("PUBLIC ISLAMIC BANK BERHAD"):
            block_end = next_pos - 1
        else:
            block_end = next_pos
    else:
        block_end = len(pibelq_lines)

    day_blocks.append(pibelq_lines[block_start:block_end])

# Paginate each day block with group reprinting
paginated_pibelq = []
for block in day_blocks:
    paginated_pibelq.extend(paginate_block(block, PAGE_SIZE, with_groups=True))

# Combine all reports
all_lines = paginated_reports + paginated_pibelq

# Write output
with open(OUTPUT_FILE, "w", encoding="latin1") as fh:
    for ln in all_lines:
        fh.write(ln[:133].ljust(133) + "\n")

print(f"  Output written : {OUTPUT_FILE}")
print(f"  Total lines    : {len(all_lines):,}")

# ============================================================================
# STEP 12: COPY OUTPUT FOR NSRS  (PROC IEBGENER copy of the SASLIST output)
# ============================================================================
print("\nStep 12: Copying output for NSRS...")

with open(OUTPUT_FILE, "rb") as src, open(OUTPUT_NSRS_FILE, "wb") as dst:
    dst.write(src.read())

print(f"  NSRS copy written : {OUTPUT_NSRS_FILE}")

# ============================================================================
# STEP 13: SFTP THE REPORT TO THE DATA REPORT REPOSITORY (DRR)
# RUNSFTP step -- cd "FD-BNM REPORTING/PIBB/BNM RPTG"; PUT EIIWKAPD -> remote name
# ============================================================================
print("\nStep 13: Transferring output via SFTP...")

sftp_put(SFTP_HOST_DESC, SFTP_REMOTE_DIR, OUTPUT_FILE, SFTP_REMOTE_NAME)

print(f"  Host        : {SFTP_HOST_DESC}")
print(f"  Remote dir  : {SFTP_REMOTE_DIR}")
print(f"  Remote name : {SFTP_REMOTE_NAME}")

# Remove temporary parquet files
_TMP.cleanup()

print("\nEIIWKAPE complete.")
