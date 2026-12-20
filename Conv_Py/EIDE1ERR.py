"""
Program : EIDE1ERR.py
Purpose : Validation Error Report (IBM vs DETICA)
          Compares record counts between DETICA and IBM HOST
          datasets and generates a formatted validation report.
"""

import sys
from pathlib import Path
from datetime import datetime, timedelta

import duckdb
import polars as pl
import pandas as pd

# ------------------------------------------------------------------
# NOTE ON REMOVED IMPORT:
#   from GET_BATCH_DATE import get_batch_date_dwh
#
# GET_BATCH_DATE is NOT imported directly because importing it also
# executes its unrelated top-level dependencies (sas7bdat library,
# requests/HTTPBasicAuth for Azure DevOps), which are not installed
# on this server and are not needed by this program. Only the
# function actually used here â€” get_batch_date_dwh() â€” is reproduced
# below, using a library this program already imports (pandas). This
# keeps batch-date-driven behaviour identical to the original design.
# ------------------------------------------------------------------

BATCH_DATE_CTL_FILE = Path("/sasdata/dwh/control/ctl_dwh_batch_dttm.sas7bdat")


def get_batch_date_dwh(source_system_cd: str) -> str:
    """
    Return the batch date string ("YYYY-MM-DD HH:MM:SS") for the given
    SOURCE_SYSTEM_CD, read directly from the DWH batch control file.

    Original GET_BATCH_DATE.get_batch_date_dwh() also fell back to an
    Azure DevOps variable group lookup (via `requests`) whenever the
    local read failed for ANY reason (missing file, bad row, schema
    mismatch, etc.). That fallback is intentionally NOT reproduced
    here: it depends on AZDO_BASE_URL / AZDO_PAT / a cert file that
    this server does not have configured, and silently masking a
    local read failure with a network call is not desirable behaviour
    for this program. If the control file is missing or the source
    system code is not found, this raises immediately instead.
    """
    if not BATCH_DATE_CTL_FILE.exists():
        raise FileNotFoundError(
            f"Batch date control file not found: {BATCH_DATE_CTL_FILE}"
        )

    ctl = pd.read_sas(BATCH_DATE_CTL_FILE, format="sas7bdat", encoding="utf-8")
    ctl.columns = [str(c).upper().strip() for c in ctl.columns]

    rows = ctl.loc[ctl["SOURCE_SYSTEM_CD"] == source_system_cd]
    if rows.empty:
        raise RuntimeError(
            f"SOURCE_SYSTEM_CD '{source_system_cd}' not found in {BATCH_DATE_CTL_FILE}"
        )

    batch_dttm = pd.to_datetime(rows.iloc[0]["BATCH_DTTM"])
    return batch_dttm.strftime("%Y-%m-%d %H:%M:%S")


# ------------------------------------------------------------
# Paths
# ------------------------------------------------------------
# # Testing Path
# BASE_DIR   = Path("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS")
# STG_DIR    = Path("/stgsrcsys/host/uat/AII")
# INPUT_DIR  = STG_DIR  / "EIDE1ERR"
# OUTPUT_DIR = BASE_DIR / "output/EIDE1ERR"

# Production Path
BASE_DIR   = Path("/host_pq/mis")
INPUT_DIR  = BASE_DIR / "input" / "detica"
OUTPUT_DIR = BASE_DIR / "output" / "detica"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

TRIGGER_FILE = Path("/sasdata/dwh/trigger_file/TRIGGER_EIDE1ERR.txt")

# ------------------------------------------------------------
# Report-date derivation via inlined get_batch_date_dwh()
# Follows SOURCE_SYSTEM_CD = 'DET_CC' batch date from
# ctl_dwh_batch_dttm.sas7bdat (DET_CC = DETICA source system).
# ------------------------------------------------------------
SOURCE_SYSTEM_CD = 'DET_CC'
_batch_date_str = get_batch_date_dwh(SOURCE_SYSTEM_CD)            # "YYYY-MM-DD HH:MM:SS"
BATCH_DT        = datetime.strptime(_batch_date_str, "%Y-%m-%d %H:%M:%S")
BATCH_DT_INPUT  = datetime.strptime(_batch_date_str, "%Y-%m-%d %H:%M:%S") - timedelta(days=1)

DAY     = f"{BATCH_DT.day:02d}"        # Z2. day
MTH     = f"{BATCH_DT.month:02d}"      # Z2. month
YEAR    = BATCH_DT.strftime("%Y")      # YEAR4.
TIME    = datetime.now().strftime("%I:%M:%S %p").upper()  # TIMEAMPM11. (report-run time)

# ------------------------------------------------------------
# Input filenames  (date-suffixed, driven by DET_CC batch date)
# e.g. COUNTI_NEW_260810.txt / COUNTD_NEW_260810.txt
# ------------------------------------------------------------
# _file_date_suffix = BATCH_DT.strftime("%y%m%d")
_file_date_suffix = BATCH_DT_INPUT.strftime("%y%m%d")

DATEFL_PATH = INPUT_DIR / f"COUNTI_NEW_{_file_date_suffix}.txt"   # IBM counts    (IBMFL in SAS)
DETFL_PATH  = INPUT_DIR / f"COUNTD_NEW_{_file_date_suffix}.txt"   # DETICA counts (DETFL in SAS)

# ------------------------------------------------------------
# Output filename  (date + time encoded)
# ------------------------------------------------------------
# _ts          = datetime.now().strftime("%Y%m%d_%H%M%S")
# OUTPUT_PATH  = OUTPUT_DIR / f"EIDE1ERR_{_ts}.txt"
OUTPUT_PATH  = OUTPUT_DIR / f"EIDE1ERR_{_file_date_suffix}.txt"

# ============================================================
# Read DETFL  (DETICA counts)
# INFILE DETFL FIRSTOBS=4  â†’ skip first 3 lines
# INPUT @01 DETNAME $40.  @42 DET_CNT 12.
# IF DET_CNT >= 0
# UID + 1  (SAS retain-counter, starts at 1)
# ============================================================
def read_detica(path: Path) -> pl.DataFrame:
    rows = []
    with open(path, encoding="latin1") as fh:
        lines = fh.readlines()

    uid = 0
    for line in lines[3:]:          # FIRSTOBS=4 â†’ skip lines 0-2
        # pad / right-fill to at least 53 chars to safely slice
        line = line.rstrip("\n").rstrip("\r")
        padded = line.ljust(53)

        detname = padded[0:40].rstrip()          # @01 $40.
        det_cnt_raw = padded[41:53].strip()      # @42 12.

        try:
            det_cnt = int(det_cnt_raw)
        except ValueError:
            continue

        if det_cnt < 0:
            continue

        uid += 1
        rows.append({"UID": uid, "DETNAME": detname, "DET_CNT": det_cnt})

    return pl.DataFrame(rows, schema={"UID": pl.Int64, "DETNAME": pl.Utf8, "DET_CNT": pl.Int64})


# ============================================================
# Read IBMFL  (IBM counts)
# INPUT @01 IBMNAME $25.  @29 IBM_CNT 9.
# IF IBM_CNT >= 0
# UID + 1
# ============================================================
def read_ibm(path: Path) -> pl.DataFrame:
    rows = []
    with open(path, encoding="latin1") as fh:
        lines = fh.readlines()

    uid = 0
    for line in lines:
        line = line.rstrip("\n").rstrip("\r")
        padded = line.ljust(37)

        ibmname    = padded[0:25].rstrip()       # @01 $25.
        ibm_cnt_raw = padded[28:37].strip()      # @29 9.

        try:
            ibm_cnt = int(ibm_cnt_raw)
        except ValueError:
            continue

        if ibm_cnt < 0:
            continue

        uid += 1
        rows.append({"UID": uid, "IBMNAME": ibmname, "IBM_CNT": ibm_cnt})

    return pl.DataFrame(rows, schema={"UID": pl.Int64, "IBMNAME": pl.Utf8, "IBM_CNT": pl.Int64})


# ============================================================
# Merge DETICA + IBM on UID  (MERGE â€¦ BY UID; IF A AND B)
# Compute DIFF and TALLY
# ============================================================
def build_count(detica: pl.DataFrame, ibm: pl.DataFrame) -> pl.DataFrame:
    con = duckdb.connect(database=":memory:")
    con.register("detica", detica)
    con.register("ibm",    ibm)

    count = con.execute("""
        SELECT
            d.UID,
            d.DETNAME,
            d.DET_CNT,
            i.IBM_CNT,
            (d.DET_CNT - i.IBM_CNT)              AS DIFF,
            CASE WHEN (d.DET_CNT - i.IBM_CNT) = 0
                 THEN 'Y' ELSE 'N' END            AS TALLY
        FROM detica d
        INNER JOIN ibm i ON d.UID = i.UID
        ORDER BY d.UID
    """).pl()

    con.close()
    return count


# ============================================================
# Report formatting helpers
# ============================================================
LRECL    = 133
PAGE_LEN = 60   # lines per page (default)
SEP_LINE = "-" * 132


def _header_lines() -> list[str]:
    """Equivalent of the IF _N_=1 header block in DATA _NULL_."""
    lines = []

    # Line 1  (ASA '1' = form-feed / new page)
    l1 = (
        f"{'REPORT DATE : '}{DAY}-{MTH}-{YEAR}"
        .ljust(37)
        + "P U B L I C  B A N K  B E R H A D     "
        .center(70)
        + f"REPORT TIME : {TIME}"
    )
    lines.append(l1[:132])

    # Line 2
    l2 = " " * 55 + "  DETICA DAILY JOBS SCHEDULE        "
    lines.append(l2[:132])

    # Blank line
    lines.append("")

    # Separator
    lines.append(SEP_LINE)

    # Column headers â€“ row 1
    h1 = (
        f"{'Obs':<5}"
        f"{'Batch Name (DETICA)':<34}"
        f"{'No. Of Records':>14}"
        f"  "
        f"{'No. Of Records':>14}"
        f"  "
        f"{'No. Of Records':>14}"
        f"  "
        f"{'Tally':^13}"
        f"  "
        f"{'Done By':<7}"
    )
    lines.append(h1[:132])

    # Column headers â€“ row 2
    h2 = (
        " " * 39
        + f"{'(DETICA)':>14}"
        + "  "
        + f"{'(IBM HOST)':>14}"
        + "  "
        + f"{'(Variance)':>14}"
        + "  "
        + f"{'(Y/N)':^13}"
    )
    lines.append(h2[:132])

    # Separator
    lines.append(SEP_LINE)

    return lines


def _detail_lines(row: dict) -> list[str]:
    """
    PUT @001 UID 3.  @006 DETNAME $40.  @040 DET_CNT 12.
        @058 IBM_CNT 12.  @075 DIFF 12.  @096 TALLY $1.
    / @001 132*'-'
    / @001 (blank)
    """
    uid      = int(row["UID"])
    detname  = str(row["DETNAME"])
    det_cnt  = int(row["DET_CNT"])
    ibm_cnt  = int(row["IBM_CNT"])
    diff     = int(row["DIFF"])
    tally    = str(row["TALLY"])

    # SAS column positions are 1-based; Python slices are 0-based
    # @001  UID        3.   â†’ cols 1-3
    # @006  DETNAME   $40.  â†’ cols 6-45
    # @040  DET_CNT   12.   â†’ cols 40-51
    # @058  IBM_CNT   12.   â†’ cols 58-69
    # @075  DIFF      12.   â†’ cols 75-86
    # @096  TALLY      $1.  â†’ col  96
    buf = [" "] * 133
    uid_s     = f"{uid:>3}"
    detname_s = f"{detname:<40}"
    det_s     = f"{det_cnt:>12}"
    ibm_s     = f"{ibm_cnt:>12}"
    diff_s    = f"{diff:>12}"
    tally_s   = tally[:1]

    for i, ch in enumerate(uid_s,     start=0):   buf[i]   = ch
    for i, ch in enumerate(detname_s, start=5):   buf[i]   = ch
    for i, ch in enumerate(det_s,     start=39):  buf[i]   = ch
    for i, ch in enumerate(ibm_s,     start=57):  buf[i]   = ch
    for i, ch in enumerate(diff_s,    start=74):  buf[i]   = ch
    buf[95] = tally_s

    detail = "".join(buf[0:132])
    sep    = SEP_LINE
    blank  = ""

    return [detail, sep, blank]


def _footer_line() -> str:
    return (
        "# Call application team (CIS) if any of the records not TALLY."
    )


# ============================================================
# Write report  (DATA _NULL_ equivalent)
# ============================================================
def write_report(count: pl.DataFrame, output_path: Path) -> None:
    records  = count.to_dicts()
    out_lines: list[str] = []

    header = _header_lines()
    out_lines.extend(header)

    for row in records:
        out_lines.extend(_detail_lines(row))

    out_lines.append(_footer_line())

    # Write with LRECL=133 fixed-width lines
    with open(output_path, "w", encoding="latin1") as fh:
        for line in out_lines:
            # Pad / truncate to LRECL
            fh.write(f"{line:<{LRECL}}\n")

    print(f"[OUTPUT] {output_path}")

    # Also print to terminal
    for line in out_lines:
        print(line)


# ============================================================
# Main
# ============================================================
def main() -> None:
    print(f"[INFO] Reading DETICA file : {DETFL_PATH}")
    detica = read_detica(DETFL_PATH)

    print(f"[INFO] Reading IBM file    : {DATEFL_PATH}")
    ibm    = read_ibm(DATEFL_PATH)

    count  = build_count(detica, ibm)

    print(f"[INFO] Matched rows        : {len(count)}")

    write_report(count, OUTPUT_PATH)

    # Consume the trigger so tomorrow's run waits for tomorrow's file
    try:
        TRIGGER_FILE.unlink(missing_ok=True)
        print(f"[INFO] Trigger file removed : {TRIGGER_FILE}")
    except PermissionError:
        print(f"[WARN] No permission to delete trigger file : {TRIGGER_FILE}")









TO BE COMPLETED BY SCOS

1. Create job "FTPDTCNT"

Application: RBP#EDW#DAILY2
Time: 10:00 A.M.
 

//FTPDTCNT JOB MSGCLASS=X,MSGLEVEL=(1,1),REGION=8M
//******************************************************************
//* PYTHON MIGRATION (EIDE1ERR)
//* PULL VALIDATION ERROR REPORT (IBM VS DETICA) FROM EDW
//******************************************************************
//*%OPC SCAN
//RUNSFTP  EXEC COZBATCH
//CMD.SYSUT1 DD DISP=SHR,DSN=OPER.PBB.PARMLIB(EDW#SFTP)
//           DD *
lzopts servercp=$servercp,notrim,overflow=trunc,mode=text
lzopts linerule=$lr
lzopts lrecl=133,recfm=fb,blksize=0,space=cyl.5.1
cd /host_pq/mis/output/detica
GET EIDE1ERR_%OYY.%OMM.%ODD..txt   //SAP.AML.DETICA.COUNT.NEW(+1)    
EOB
/*
 



if __name__ == "__main__":
    main()
