#!/usr/bin/env python3
"""
Program : EIVDNSFR.py
Purpose : Automate the Net Stable Funding Ratio (NSFR) report for entity
          and consolidated level (PIVB) - DAILY variant.

          Combines three maturity-bucket data feeds - the mainframe GL
          feed (GLPIVB, daily), the equation-derived feed (EQUA, daily)
          and the manually maintained feed (MNL1) - summarises them by
          BNM item code, and merges the totals against a fixed positional
          item-code template (TEMPL) to produce the delimited NSFR report
          (.txt and .xlsx). The .xlsx is SFTP'd to the PIVB LCR File Server.

          Identical in DATA-step logic to EIVMNSFR (monthly variant);
          only the input/output DSNs differ (DAILY vs MTHEND feeds) and the
          remote file name (NSFR_<YYYYMMDD>.XLS, per the daily JCL).
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Optional
from datetime import date

import paramiko
import pandas as pd
import polars as pl
from openpyxl import Workbook
from openpyxl.styles import Font

# ============================================================================
# CONTROL FILE CONFIGURATION
# ============================================================================
CTL_BATCH_DTTM = Path("/sasdata/dwh/control/ctl_dwh_batch_dttm.sas7bdat")
# BATCH_SOURCE   = "PIVB_GL"          # SOURCE_SYSTEM_CD used for this program
BATCH_SOURCE   = "SAS"              # SOURCE_SYSTEM_CD used for this program


def get_batch_date(source_system_cd: str) -> date:
    """Read BATCH_DTTM for the given SOURCE_SYSTEM_CD from the control file."""
    ctl = pd.read_sas(str(CTL_BATCH_DTTM), encoding="latin1")
    ctl["SOURCE_SYSTEM_CD"] = ctl["SOURCE_SYSTEM_CD"].astype(str).str.strip()
    hit = ctl.loc[ctl["SOURCE_SYSTEM_CD"] == source_system_cd, "BATCH_DTTM"]
    if hit.empty:
        raise ValueError(f"SOURCE_SYSTEM_CD '{source_system_cd}' not found in {CTL_BATCH_DTTM}")
    return pd.Timestamp(hit.iloc[0]).date()


# ============================================================================
# SFTP CONFIGURATION  (replaces JCL step RUNSFTP - COZBATCH)
# ============================================================================
SFTP_CONTROL_FILE = Path("/sasdata/dwh/control/ctl_dwh_sftp_info.sas7bdat")
# SFTP_KEY_DIR      = SFTP_CONTROL_FILE.parent   # folder expected to hold the key file named in HOST_KEY
LCR_HOST_DESC     = "PIVB LCR File Server"     # JCL: sas2finlcr@192.168.56.10
REMOTE_EXT        = ".XLS"                     # original remote name: NSFR_%OYYYY.%OMM.%ODD..XLS


def get_sftp_info(host_desc: str):
    """Read one SFTP configuration row directly from the DWH control file."""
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


# ----------------------------------------------------------------------------
# %INC PGM(PBBELF,PBLCRFMT);  -- session-level include in the original SAS.
# Neither PBBELF nor PBLCRFMT format functions are invoked via PUT(var,fmt.)
# anywhere in this program body. The only PUT(...,fmt.) call in the whole
# program uses the *local* PROC FORMAT $NSFRCD defined further below. Per
# project convention (session-level %INC with no direct format call = a
# comment-only reference), neither module is imported here.
# from PBBELF import ...      # not used - no direct PUT(var, fmt.) call
# from PBLCRFMT import ...    # not used - no direct PUT(var, fmt.) call
# ----------------------------------------------------------------------------

# ============================================================================
# PATH CONFIGURATION
# ============================================================================
# Production Path
BASE_DIR    = Path("/host_pq/mis")
INPUT_DIR   = BASE_DIR / "input" / "textfile" / "EIVDNSFR"
OUTPUT_DIR  = BASE_DIR / "output/report/EIVDNSFR"

# # Testing Path
# BASE_DIR   = Path("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS")
# INPUT_DIR  = Path("/stgsrcsys/host/uat")
# OUTPUT_DIR = BASE_DIR / "output" / "EIVDNSFR"

# SAP.PIVB.NSFR.TEMPLATE -- static fixed-position item-code list, not a dated
# input (analogous to BRHFILE/LKP_BRANCH convention).
TEMPLATE_FILE = INPUT_DIR / "NSFR_TEMPLATE.txt"

# Dated DAILY feeds.
EQUA_DIR   = INPUT_DIR / f"EQNSF_DAILY_{reptymd}.txt"      # SAP.PIVB.EQNSF.DAILY.TXT(0)
GLPIVB_DIR = INPUT_DIR / f"DAILY_LCR_{reptymd}.txt"        # SAP.APPL.PIVB.DAILY.LCR(0)
MNL1_DIR   = INPUT_DIR / f"MNL_NSFR_LCR_{reptymd}.txt"     # SAP.PIVB.MNL.NSFR.LCR(0)

# # Testing Path
# # Dated DAILY feeds.
# EQUA_DIR   = INPUT_DIR / "EQNSF.txt"      # SAP.PIVB.EQNSF.DAILY.TXT(0)
# GLPIVB_DIR = INPUT_DIR / "PIVB_LCR.txt"        # SAP.APPL.PIVB.DAILY.LCR(0)
# # MNL1 DSN carries no DAILY/MTHEND qualifier in the original JCL - same feed
# # name is shared between the monthly and daily jobs.
# MNL1_DIR   = INPUT_DIR / "MNL_NSFR.txt"     # SAP.PIVB.MNL.NSFR.LCR(0)

LRECL = 2000
DLM = "\t"   # SAS DLM='05'X is X'05' = TAB on EBCDIC; after the mainframe text transfer it is a tab

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# ============================================================================
# LOCAL FORMAT: $NSFRCD (PROC FORMAT defined in this program - NOT PBBELF/
# PBLCRFMT). Maps a GL SET_ID description string to a "<item><'_'><bucket>"
# tag; item = 4-digit BNM item code, bucket = 1/2/3 maturity bucket.
# ============================================================================
# NSFRCD_FMT: dict[str, str] = {
#     # === ITEM 6: Tier 1 and Tier 2 capital ===
#     "S-SHARE": "0006_3",

#     # === ITEM 11: Less stable deposits ===
#     # (Will be populated from MNL or EQ)

#     # === ITEM 13: Unsecured funding from non-financial corporates ===
#     # "S-STD R/NR": "0076_1",
#     # "S-SUNDEBT": "0076_1",
#     # "S-SUNDEBTREC": "0076_1",
#     "S-ACCEXP": "0076_3",
#     "S-AFRECADV": "0076_3",
#     "S-ALLW COMM": "0076_3",
#     "S-LEASE ROUA": "0076_3",
#     "S-LOANCONTRO": "0076_3",
#     "S-PBS PAYB": "0076_3",
#     "S-PROVCLGFEE": "0076_3",
#     "S-PROVOTH": "0076_3",
#     "S-PROVTAX(C)": "0076_3",
#     "S-SUNCRE": "0076_3",
#     "S-SUNCRE KAP": "0076_3",

#     # # === ITEM 25: Unsecured funding from sovereigns/PSEs/MDBs/NDBs ===
#     # # "S-REVCRE": "0025_1",
#     # "S-REVREAFMGS": "0025_1",
#     # "S-REVREPBNM1": "0025_1",
#     # "S-REVREPBNM2": "0025_1",
#     # "S-REVREPOBNM": "0025_1",
#     # "S-REVREPOHFT": "0025_1",
#     # "S-REVREPOMGI": "0025_1",
#     # "S-REVREPOMGS": "0025_1",
#     # "S-REVRES": "0025_1",

#     # # === ITEM 32: Unsecured funding from other legal entities ===
#     # "S-CURPNL": "0032_1",
#     # "S-ACCDEPNO/E": "0032_1",
#     # "S-ACCDEPRENO": "0032_1",
#     # "S-DEPNCOPMSW": "0032_1",
#     # "S-AFS UN-ISL": "0032_1",
#     # "S-CL CTL CR": "0032_1",
#     # "S-GUARANTEE": "0032_1",
#     # "S-REMI FD 30": "0032_1",
#     # "S-REMI FD 32": "0032_1",
#     # "S-REMISIERS": "0032_1",
#     # "S-SUNDEP": "0032_1",
#     # "S-ACCDEPNF&F": "0032_1",
#     # "S-ACCDEPNMV": "0032_1",
#     # "S-DEPNF&F": "0032_1",
#     # "S-DEPNH/W": "0032_1",
#     # "S-DEPNMV": "0032_1",
#     # "S-DEPNO/E": "0032_1",
#     # "S-F&F": "0032_1",
#     # "S-PDEPNSW": "0032_1",
#     # "S-PDEPRENO": "0032_1",
#     # "S-REG RES": "0032_1",
#     # "S-REMISIERS": "0032_1",
#     # "S-RENO": "0032_1",
#     # "S-REPOMGS": "0032_1",
#     # "S-RETPROF": "0032_1",
#     # # "S-REVREAFMGS": "0032_1",
#     # "S-UNREAL UQS": "0032_1",
#     # "S-UNREALMGS": "0032_1",

#     # === ITEM 74: Trade date payables ===
#     "S-OS SALES": "0074_1",

#     # === ITEM 76: Unsecured funding from non-financial corporates ===
#     "S-SSTPAY": "0076_1",
#     "S-PBS DLRS": "0076_1",
#     "S-REMI CA": "0076_1",

#     # === ITEM 84: Coins and banknotes ===
#     "S-PETTY CASH": "0084_1",

#     # === ITEM 85: Total central bank reserves ===
#     "S-STADEPBNM": "0085_3",

#     # === ITEM 116: Deposits/UA Funds held at financial institutions ===
#     "S-BNMFL 1MTH": "0116_1",
#     "S-PBB CUR": "0116_1",
#     "S-PIBB CUR": "0116_1",
#     "S-PB CA OTH": "0116_1",
#     "S-CB": "0116_1",
#     "S-REMI FD": "0116_1",
#     "S-LBFD": "0116_1",
#     "S-MBFL 1MTH": "0116_1",
#     "S-LBFL 1MTH": "0116_1",
#     "S-DNBFI 1MTH": "0116_1",
#     "S-LBFL": "0116_1",
#     "LCR-FIOPSDEP": "0140_1",

#     # # === ITEM 140: Unsecured loans/financing to financial institutions ===
#     # "S-BNM": "0152_1",
#     # "S-BNM FIX": "0152_1",

#     # === ITEM 152: Loans/Financing to central banks ===
#     "S-BNM": "0152_1",
#     "S-BNM FIX": "0152_1",
#     "S-BNM O/N": "0152_1",
#     "S-BNM(AFS)": "0152_1",
#     "S-BNMFL": "0152_1",
#     "S-BNM BILL M": "0152_1",
#     "S-BNM BILL T": "0152_1",

#     # === ITEM 206: Other short-term unsecured instruments ===
#     "S-HFT": "0206_1",
#     "S-MGS": "0206_1",
#     "S-MTN LN": "0206_1",
#     "S-TERMLN": "0206_1",
#     "S-ISLAMIC(A)": "0206_1",
#     "S-ISLPDS (I)": "0206_1",

#     # === ITEM 245: Cash or other assets to CCP default fund ===
#     "S-MARGIN COL": "0245_3",

#     # === ITEM 246: Required stable funding for IM and CCP ===
#     "S-MARGIN COL": "0245_3",

#     # === ITEM 247: Items deducted from regulatory capital ===
#     "S-DTAX": "0247_3",
#     "S-IA": "0247_3",
#     "S-IAISLDE(D)": "0247_3",
#     "S-D T ASSETS": "0247_3",

#     # === ITEM 248: Trade date receivables ===
#     "S-O/S PUR C": "0248_1",
#     "S-CLIENT CTL": "0248_1",

#     # === ITEM 249: Interdependent assets ===
#     # (Will be populated from EQ or MNL)

#     # === ITEM 251: All other assets 100% treatment ===
#     # (Will be populated from EQ or MNL)

#     # === ITEM 256: Irrevocable/conditionally revocable credit facilities ===
#     "S-RCF": "0256_1",
#     "S-SM F": "0256_1",
#     "S-TLF": "0256_1",

#     # === ITEM 260: Guarantees and letters of credit ===
#     "OBS00100100": "0260_1",
#     "S-GUARANTEE": "0260_1",

#     # === ITEM 282: Unsecured funding from PSEs/NDBs (D. Additional) ===
#     # (Will be populated from EQ)
# }

NSFRCD_FMT: dict[str, str] = {
    "S-SHARE": "0006_3",
    "S-OS SALES": "0074_1",
    "S-SSTPAY": "0076_1", "S-PBS DLRS": "0076_1", "S-REMI CA": "0076_1",
    "S-LEASE ROUA": "0076_3", "S-PROVTAX(C)": "0076_3", "S-PROVOTH": "0076_3",
    "S-ALLW COMM": "0076_3", "S-PROVCLGFEE": "0076_3", "S-AFRECADV": "0076_3",
    "S-ACCEXP": "0076_3", "S-SUNCRE KAP": "0076_3", "S-SUNCRE": "0076_3",
    "S-LOANCONTRO": "0076_3", "S-PBS PAYB": "0076_3",
    "S-PETTY CASH": "0084_1",
    "S-STADEPBNM": "0085_3",
    "S-BNMFL 1MTH": "0116_1", "S-PBB CUR": "0116_1", "S-PIBB CUR": "0116_1",
    "S-PB CA OTH": "0116_1", "S-CB": "0116_1", "S-REMI FD": "0116_1",
    "S-LBFD": "0116_1", "S-MBFL 1MTH": "0116_1", "S-LBFL 1MTH": "0116_1",
    "S-DNBFI 1MTH": "0116_1", "S-LBFL": "0116_1",
    "LCR-FIOPSDEP": "0140_1",
    "S-BNM FIX": "0152_1", "S-BNM": "0152_1",
    "S-MARGIN COL": "0245_3",
    "S-DTAX": "0247_3", "S-IA": "0247_3",
    "S-O/S PUR C": "0248_1", "S-CLIENT CTL": "0248_1",
    "S-RCF": "0256_1", "S-SM F": "0256_1", "S-TLF": "0256_1",
    "OBS00100100": "0260_1",
}

NSFRCD_OTHER = "      "  # OTHER = '      '


def nsfrcd_fmt(value: Optional[str]) -> str:
    """VALUE $NSFRCD (local PROC FORMAT)."""
    if value is None:
        return NSFRCD_OTHER
    return NSFRCD_FMT.get(value, NSFRCD_OTHER)


# ============================================================================
# NUMERIC PARSING HELPERS (SAS informats)
# ============================================================================
def _parse_comma_number(raw: str) -> Optional[float]:
    """COMMA20.2 informat: strip thousands separators / currency symbols,
    honour parenthesised negatives; blank -> missing."""
    raw = raw.strip()
    if not raw:
        return None
    negative = raw.startswith("(") and raw.endswith(")")
    if negative:
        raw = raw[1:-1]
    raw = raw.replace(",", "").replace("$", "")
    if not raw:
        return None
    value = float(raw)
    return -value if negative else value


def _parse_plain_number(raw: str) -> Optional[float]:
    """Plain numeric informat (17.2 / 16.); blank -> missing."""
    raw = raw.strip()
    if not raw:
        return None
    return float(raw)


def _format_comma20_2(value: Optional[float]) -> str:
    """FORMAT ... COMMA20.2 for report output. MISSING=' ' -> blank field."""
    if value is None:
        return " " * 20
    return f"{value:,.2f}".rjust(20)


# ============================================================================
# DATA TEMPLATE
#   INFILE TEMPL LRECL=1000 DSD; INPUT @001 DESC $CHAR500.;
#   ITEM = _N_;  IF ITEM > 1;  *Exclude header/title row;
#   PROC SORT; BY ITEM; RUN;   -- no-op: ITEM already ascends with file order
# ============================================================================
@dataclass
class TemplateRow:
    item: int
    desc: str


def read_template(path: Path) -> list[TemplateRow]:
    rows: list[TemplateRow] = []
    with path.open("r", encoding="latin1") as fh:
        for line_no, line in enumerate(fh, start=1):
            if line_no == 1:
                continue  # ITEM = _N_; IF ITEM > 1
            desc = line.rstrip("\r\n").ljust(500)[:500]
            rows.append(TemplateRow(item=line_no, desc=desc))
    return rows


# ============================================================================
# DATA GL
#   INFILE GLPIVB;
#   INPUT @002 SET_ID $19.  @042 AMOUNT COMMA20.2  @062 SIGN $1.;
#   GLFMT = PUT(SET_ID,$NSFRCD.);
#   IF GLFMT NE '' THEN DO;
#      ITEM = SUBSTR(GLFMT,1,4)*1; I = SUBSTRN(GLFMT,6,1);
#      ARRAY BUCKET UTNMA1-UTNMA3;  BUCKET(I) = AMOUNT/1000;  OUTPUT;
#      IF SET_ID='LCR-FIOPSDEP' THEN UTNMA1 = -UTNMA1;
#      SELECT(SET_ID);
#         WHEN('S-STADEPBNM')  DO; ITEM=86;  OUTPUT; END;
#         WHEN('LCR-FIOPSDEP') DO; ITEM=116; OUTPUT; END;
#         WHEN('S-MARGIN COL') DO; ITEM=246; OUTPUT; END;
#         OTHERWISE;
#      END;
#   END;
#   PROC SORT DATA=GL; BY ITEM; RUN;   PROC PRINT; RUN;
# ============================================================================
@dataclass
class GLRecord:
    item: int
    utnma1: Optional[float]
    utnma2: Optional[float]
    utnma3: Optional[float]


def read_gl(path: Path) -> list[GLRecord]:
    records: list[GLRecord] = []
    # unmapped = set()    # DEBUG
    # mapped = set()      # DEBUG
    with path.open("r", encoding="latin1") as fh:
        for raw_line in fh:
            line = raw_line.rstrip("\n")
            if len(line) < 62:
                line = line.ljust(62)

            set_id = line[1:20].strip()      # @002 SET_ID $19.
            amount_raw = line[41:61]         # @042 AMOUNT COMMA20.2
            # sign = line[61:62]             # @062 SIGN $1. - read but not
            #                                  referenced anywhere downstream
            amount = _parse_comma_number(amount_raw)

            glfmt = nsfrcd_fmt(set_id)
            if glfmt.strip() == "":
                # unmapped.add(set_id)        # DEBUG
                continue  # IF GLFMT NE '' guard - unmatched SET_ID -> no rows
            # mapped.add(set_id)      # DEBUG

            item = int(glfmt[0:4])       # SUBSTR(GLFMT,1,4)*1
            bucket_idx = int(glfmt[5])   # SUBSTRN(GLFMT,6,1)

            bucket = [None, None, None]  # ARRAY BUCKET UTNMA1-UTNMA3
            if amount is not None:
                bucket[bucket_idx - 1] = amount / 1000

            records.append(GLRecord(item=item, utnma1=bucket[0], utnma2=bucket[1], utnma3=bucket[2]))

            if set_id == "LCR-FIOPSDEP" and bucket[0] is not None:
                bucket[0] = -bucket[0]

            extra_item: Optional[int] = None
            if set_id == "S-STADEPBNM":
                extra_item = 86
            elif set_id == "LCR-FIOPSDEP":
                extra_item = 116
            elif set_id == "S-MARGIN COL":
                extra_item = 246

            if extra_item is not None:
                records.append(GLRecord(item=extra_item, utnma1=bucket[0], utnma2=bucket[1], utnma3=bucket[2]))

    # # DEBUG
    # print(f"\n--- MAPPED SET_IDs ({len(mapped)}) ---")
    # for s in sorted(mapped):
    #     print(f"  '{s}' -> {nsfrcd_fmt(s)}")
    #
    # # DEBUG
    # print(f"\n--- UNMAPPED SET_IDs ({len(unmapped)}) ---")
    # for s in sorted(unmapped):
    #     print(f"  '{s}'")

    return records


def gl_records_to_df(records: list[GLRecord]) -> pl.DataFrame:
    return pl.DataFrame(
        [{"item": r.item, "utnma1": r.utnma1, "utnma2": r.utnma2, "utnma3": r.utnma3} for r in records],
        schema={"item": pl.Int64, "utnma1": pl.Float64, "utnma2": pl.Float64, "utnma3": pl.Float64},
    ).sort("item")  # PROC SORT DATA=GL; BY ITEM;


# ============================================================================
# DATA EQ
#   INFILE EQUA END=EOF DLM='|' DSD;
#   INPUT UTNREF :$10.  UTNMA1-UTNMA5 :17.2  UTNTTL :17.2;
#   ITEM = SUBSTR(UTNREF,3,5)*1;
#   PROC PRINT; RUN;   -- no sort: printed in file order
#   (END=EOF flag is read by SAS but never referenced in this DATA step)
# ============================================================================
@dataclass
class EQRecord:
    item: int
    utnma1: Optional[float]
    utnma2: Optional[float]
    utnma3: Optional[float]
    utnma4: Optional[float]
    utnma5: Optional[float]
    utnttl: Optional[float]


def read_eq(path: Path) -> list[EQRecord]:
    records: list[EQRecord] = []
    with path.open("r", encoding="latin1") as fh:
        for raw_line in fh:
            line = raw_line.rstrip("\n")
            if not line:
                continue
            fields = line.split("|")
            fields += [""] * (7 - len(fields))

            utnref = fields[0].strip()
            utnma1 = _parse_plain_number(fields[1])
            utnma2 = _parse_plain_number(fields[2])
            utnma3 = _parse_plain_number(fields[3])
            utnma4 = _parse_plain_number(fields[4])
            utnma5 = _parse_plain_number(fields[5])
            utnttl = _parse_plain_number(fields[6])

            item = int(utnref[2:7])  # SUBSTR(UTNREF,3,5)*1

            records.append(EQRecord(item, utnma1, utnma2, utnma3, utnma4, utnma5, utnttl))
    return records


def eq_records_to_df(records: list[EQRecord]) -> pl.DataFrame:
    return pl.DataFrame(
        [
            {
                "item": r.item, "utnma1": r.utnma1, "utnma2": r.utnma2, "utnma3": r.utnma3,
                "utnma4": r.utnma4, "utnma5": r.utnma5, "utnttl": r.utnttl,
            }
            for r in records
        ],
        schema={
            "item": pl.Int64, "utnma1": pl.Float64, "utnma2": pl.Float64, "utnma3": pl.Float64,
            "utnma4": pl.Float64, "utnma5": pl.Float64, "utnttl": pl.Float64,
        },
    )


# ============================================================================
# DATA NSFR
#   INFILE MNL1 DELIMITER=',' DSD FIRSTOBS=2;
#   INPUT LINE :$10.  UTNMA1-UTNMA3 :16.;
#   ITEM = SUBSTR(LINE,6,3)*1;   DROP LINE;
# ============================================================================
@dataclass
class NSFRRecord:
    item: int
    utnma1: Optional[float]
    utnma2: Optional[float]
    utnma3: Optional[float]


def read_nsfr_manual(path: Path) -> list[NSFRRecord]:
    records: list[NSFRRecord] = []
    with path.open("r", encoding="latin1") as fh:
        lines = fh.readlines()

    for raw_line in lines[1:]:  # FIRSTOBS=2 skips the header row
        line = raw_line.rstrip("\n")
        if not line:
            continue
        fields = line.split(",")
        fields += [""] * (4 - len(fields))

        line_field = fields[0].strip()
        utnma1 = _parse_plain_number(fields[1])
        utnma2 = _parse_plain_number(fields[2])
        utnma3 = _parse_plain_number(fields[3])

        item = int(line_field[5:8])  # SUBSTR(LINE,6,3)*1

        records.append(NSFRRecord(item, utnma1, utnma2, utnma3))
    return records


def nsfr_records_to_df(records: list[NSFRRecord]) -> pl.DataFrame:
    return pl.DataFrame(
        [{"item": r.item, "utnma1": r.utnma1, "utnma2": r.utnma2, "utnma3": r.utnma3} for r in records],
        schema={"item": pl.Int64, "utnma1": pl.Float64, "utnma2": pl.Float64, "utnma3": pl.Float64},
    )


# ============================================================================
# DATA LCRALL
#   SET GL(IN=B) EQ(IN=C) NSFR;  WHERE ITEM > 0;
#   IF B THEN SRC='WLK'; ELSE IF C THEN SRC='EQU'; ELSE SRC='MNL';
#   PROC PRINT; VAR SRC ITEM UTNMA1 UTNMA2 UTNMA3; RUN;
#   PROC SORT DATA=LCRALL; BY ITEM; RUN;
# ============================================================================
def build_lcrall(gl_df: pl.DataFrame, eq_df: pl.DataFrame, nsfr_df: pl.DataFrame) -> pl.DataFrame:
    gl_df = gl_df.with_columns(pl.lit("WLK").alias("src"))
    eq_df = eq_df.with_columns(pl.lit("EQU").alias("src"))
    nsfr_df = nsfr_df.with_columns(pl.lit("MNL").alias("src"))

    lcrall = pl.concat([gl_df, eq_df, nsfr_df], how="diagonal_relaxed")
    return lcrall.filter(pl.col("item") > 0)


# ============================================================================
# PROC SUMMARY DATA=LCRALL NWAY; BY ITEM;
#   VAR UTNMA1 UTNMA2 UTNMA3 UTNTTL;  OUTPUT OUT=TOTLCR(DROP=_FREQ_ _TYPE_) SUM=;
#   PROC PRINT; RUN;
# (BY-group processing requires sorted input in SAS; group_by + final .sort()
# below achieves the same grouped/ordered result without a separate physical
# sort pass.)
# ============================================================================
def _sas_sum(col: str) -> pl.Expr:
    """SAS SUM semantics: ignore missing; all-missing group -> missing (Polars would give 0)."""
    return (
        pl.when(pl.col(col).count() > 0)        # count() = non-null values only
        .then(pl.col(col).sum())
        .otherwise(pl.lit(None, dtype=pl.Float64))
        .alias(col)
    )


def summarize_totlcr(lcrall: pl.DataFrame) -> pl.DataFrame:
    return (
        lcrall.group_by("item")
        .agg([_sas_sum(c) for c in ("utnma1", "utnma2", "utnma3", "utnttl")])
        .sort("item")
    )


# ============================================================================
# PROC TRANSPOSE DATA=TOTLCR OUT=GTOTLCR PREFIX=L; ID ITEM; VAR UTNTTL;
# NOTE: GTOTLCR is produced in the original SAS but never referenced again by
# any subsequent step (no PROC PRINT/merge consumes it). Retained here only
# for structural parity with the original program.
# ============================================================================
def transpose_totlcr(totlcr: pl.DataFrame) -> pl.DataFrame:
    wide_row = {f"L{row['item']}": row["utnttl"] for row in totlcr.iter_rows(named=True)}
    return pl.DataFrame([wide_row]) if wide_row else pl.DataFrame()


# ============================================================================
# DATA _NULL_;
#   MERGE TEMPLATE(IN=A) TOTLCR;  BY ITEM;  IF A;
#   DLM='05'X;  FILE LCROUT;  FORMAT UTNMA1 UTNMA2 UTNMA3 COMMA20.2;
#   IF _N_=1 THEN DO; PUT @001 'PUBLIC INVESTMENT BANK BERHAD'; END;
#   UTNMA1=ABS(UTNMA1); UTNMA2=ABS(UTNMA2); UTNMA3=ABS(UTNMA3);
#   PUT @001 DESC $CHAR500. DLM UTNMA1 DLM UTNMA2 DLM UTNMA3 DLM DLM;
# LCROUT is RECFM=FB (not FBA) -> no ASA carriage control required.
# ============================================================================
def _fmt_list_value(value: Optional[float]) -> str:
    """List-output of a COMMA20.2 variable: formatted, leading blanks removed.
    Missing (MISSING=' ') prints as a single blank."""
    return " " if value is None else f"{value:,.2f}"


def build_report_lines(template_rows: list[TemplateRow], totlcr: pl.DataFrame) -> list[str]:
    totlcr_map = {
        row["item"]: (row["utnma1"], row["utnma2"], row["utnma3"])
        for row in totlcr.iter_rows(named=True)
    }

    lines: list[str] = [ "PUBLIC INVESTMENT BANK BERHAD".ljust(LRECL) ]
    for trow in template_rows:
        utnma1, utnma2, utnma3 = (
            None if v is None else abs(v)
            for v in totlcr_map.get(trow.item, (None, None, None))
        )
        line = (
            f"{trow.desc:<500}"
            f"{DLM} {_fmt_list_value(utnma1)} "
            f"{DLM} {_fmt_list_value(utnma2)} "
            f"{DLM} {_fmt_list_value(utnma3)} "
            f"{DLM} {DLM}"
        )
        lines.append(line.ljust(LRECL))
    return lines


def write_report(lines: list[str], output_path: Path) -> None:
    with output_path.open("w", encoding="latin1", newline="") as fh:
        for line in lines:
            fh.write(line + "\n")


def write_xlsx(template_rows: list[TemplateRow], totlcr: pl.DataFrame, output_path: Path) -> None:
    """Write the NSFR report to .xlsx: title row, then one row per template item
    (description + 3 maturity buckets as ABS numeric values, COMMA20.2 style)."""
    totlcr_map = {
        row["item"]: (row["utnma1"], row["utnma2"], row["utnma3"])
        for row in totlcr.iter_rows(named=True)
    }

    wb = Workbook()
    ws = wb.active
    ws.title = "NSFR"

    ws.append(["PUBLIC INVESTMENT BANK BERHAD"])
    ws["A1"].font = Font(bold=True)

    for trow in template_rows:
        values = totlcr_map.get(trow.item, (None, None, None))
        ws.append([trow.desc.rstrip()] + [abs(v) if v is not None else None for v in values])

    for row in ws.iter_rows(min_row=2, min_col=2, max_col=4):
        for cell in row:
            cell.number_format = "#,##0.00"
    ws.column_dimensions["A"].width = 80
    for col in ("B", "C", "D"):
        ws.column_dimensions[col].width = 22

    wb.save(output_path)


def sftp_upload_to_pivb(local_path: Path, remote_name: str) -> None:
    """
    Equivalent of JCL RUNSFTP: put the report to the PIVB LCR file server
    (home directory, no CD). Binary transfer, because the file is a real .xlsx
    (the original lzopts mode=text conversion applied to the old text extract).
    """
    sftp_id, sftp_pw, host_ip, _host_key = get_sftp_info(LCR_HOST_DESC)

    ssh = paramiko.SSHClient()
    # Same SFTP handling as EIVMNSFR: password authentication, HOST_KEY not used.
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    print(f"  Connecting to {LCR_HOST_DESC} {host_ip} as {sftp_id} ...")
    ssh.connect(hostname=host_ip, username=sftp_id, password=sftp_pw)
    try:
        sftp = ssh.open_sftp()
        try:
            print(f"  SFTP upload: {local_path.name} -> {remote_name}")
            sftp.put(str(local_path), remote_name)
        finally:
            sftp.close()
    finally:
        ssh.close()
    print("  PIVB upload complete.")


# ----------------------------------------------------------------------------
# JCL step RUNSFTP (COZBATCH) - mainframe SFTP submission of the report file.
# The remote name uses OPC scheduling variables (%OYYYY., %OMM., %ODD.), i.e.
# the run date; here the PIVB_GL batch date is used (same approach as
# EIWFRMCR.py). The %OPC SCAN directive is a scheduler instruction with no
# Python equivalent.
#
# //*%OPC SCAN
# //RUNSFTP  EXEC COZBATCH
# //CMD.SYSUT1 DD *
# export PASSWD_DSN='OPER.PBB.CONTROL(SAS#SFTP)'
# $coz_bin/cozsftp $ssh_opts -b- sas2finlcr@192.168.56.10 <<EOB
# lzopts servercp=$servercp,notrim,overflow=trunc,mode=text
# lzopts linerule=$lr
# PUT //SAP.PIVB.NSFR.DAILY.TEXT(+1)   NSFR_%OYYYY.%OMM.%ODD..XLS
# EOB
# ----------------------------------------------------------------------------


def main() -> None:
    batch_date = get_batch_date(BATCH_SOURCE)
    # batch_date = date(2026, 7, 1)     # UAT Testing

    # Daily job: the report date is the batch date itself (the original JCL
    # names the file from the OPC run date %OYYYY.%OMM.%ODD, not month-end).
    reptdate = batch_date

    reptmon  = reptdate.strftime("%m")               # REPTMON: Z2.
    reptday  = reptdate.strftime("%d")               # REPTDAY: Z2.
    rdate    = reptdate.strftime("%d/%m/%y")         # RDATE:  DDMMYY8.
    rptdt    = reptdate.strftime("%Y%m%d")           # RPTDT:  YYMMDDN8.

    print(f"Report date (REPTDATE) : {reptdate}")
    print(f"REPTMON                : {reptmon}")
    print(f"REPTDAY                : {reptday}")
    print(f"RDATE (DDMMYY8.)       : {rdate}")
    print(f"RPTDT (YYMMDDN8.)      : {rptdt}")

    glpivb_file = GLPIVB_DIR
    equa_file   = EQUA_DIR
    mnl1_file   = MNL1_DIR

    template_rows = read_template(TEMPLATE_FILE)

    gl_df = gl_records_to_df(read_gl(glpivb_file))
    # print("\n--- GL (sorted by ITEM) ---")
    # print(gl_df)

    eq_df = eq_records_to_df(read_eq(equa_file))
    # print("\n--- EQ ---")
    # print(eq_df)

    nsfr_df = nsfr_records_to_df(read_nsfr_manual(mnl1_file))

    lcrall = build_lcrall(gl_df, eq_df, nsfr_df)
    # print("\n--- LCRALL (SRC, ITEM, UTNMA1-3) ---")
    # print(lcrall.select(["src", "item", "utnma1", "utnma2", "utnma3"]))

    totlcr = summarize_totlcr(lcrall)
    # print("\n--- TOTLCR ---")
    # print(totlcr)
    # print("\n--- TOTLCR ALL---")
    # with pl.Config(tbl_rows=1000):
    #     print(totlcr)

    _gtotlcr = transpose_totlcr(totlcr)  # produced for SAS parity only, unused further

    report_lines = build_report_lines(template_rows, totlcr)

    # SAP.PIVB.NSFR.DAILY.TEXT(+1) -- daily variant naming (DLY vs MTH).
    output_filename = f"NSFR_{rptdt}_DLY"
    output_path = OUTPUT_DIR / f"{output_filename}.txt"
    write_report(report_lines, output_path)

    xlsx_path = OUTPUT_DIR / f"{output_filename}.xlsx"
    write_xlsx(template_rows, totlcr, xlsx_path)

    # JCL: PUT //SAP.PIVB.NSFR.DAILY.TEXT(+1)  NSFR_%OYYYY.%OMM.%ODD..XLS
    remote_name = f"NSFR_{rptdt}{REMOTE_EXT}"
    print("\nUploading report to PIVB LCR File Server via SFTP...")
    sftp_upload_to_pivb(xlsx_path, remote_name)

    print(f"\nOutput report written to : {output_path}")
    print(f"Output XLSX written to   : {xlsx_path}")
    # print("\n--- Report contents ---")
    # for line in report_lines:
    #     print(line)


if __name__ == "__main__":
    main()
