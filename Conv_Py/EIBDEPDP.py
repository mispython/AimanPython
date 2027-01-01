"""
Program : EIBDEPDP.py
Purpose : Daily accumulation of BNM EPCU data (loan disbursement,
          loan payment, credit card payment) into monthly datasets.
-
ORIGINAL JCL (kept for traceability):
//EIBDEPDP JOB MSGCLASS=X,MSGLEVEL=(1,1),REGION=8M
/*JOBPARM S=S1M1
//* TO RUN DAILY TO ACCUMULATE DP DATA (ESMR: 2011-1379)
//*
//GETFILE  EXEC SAS609
//DPLD      DD DSN=RBP2.B033.LN.BNM.LOANDISB.RPT(0),DISP=SHR
//DPLP      DD DSN=RBP2.B033.MIS.BNM.LOANPYMT.RPT(0),DISP=SHR
//DPCC      DD DSN=RBP2.B033.UC.BNM.CRDTPYMT.RPT(0),DISP=SHR
//LOAN      DD DSN=SAP.PBB.MNILN.DAILY(0),DISP=SHR
//BNMLD     DD DSN=SAP.PBB.EPCU.LOANDISB,DISP=OLD
//BNMLP     DD DSN=SAP.PBB.EPCU.LOANPYMT,DISP=OLD
//BNMCC     DD DSN=SAP.PBB.EPCU.CRDTPYMT,DISP=OLD
//SASLIST  DD SYSOUT=X
//PGM      DD DSN=SAP.BNM.PROGRAM,DISP=SHR
//SYSIN    DD *
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Optional

import pandas as pd
import polars as pl
import saspy

# NOTE: This program's output naming convention appends only
# the 2-digit REPTMON to the dataset prefix (e.g. DPLD06),
# matching the original SAS macro "&PREFIX&REPTMON".

# ============================================================
# PATH CONFIGURATION
# ============================================================
# Production Path
BASE_DIR   = Path("/host_pq/mis")
INPUT_DIR  = BASE_DIR / "input" / "textfile" / "EIBDEPDP"

# OUTPUT_DIR = BASE_DIR / "input" / "EPCU"
OUTPUT_DIR = Path("/exdwh/host/epcu")
BNMLD_DIR  = OUTPUT_DIR / "loandisb"
BNMLP_DIR  = OUTPUT_DIR / "loanpymt"
BNMCC_DIR  = OUTPUT_DIR / "crdtpymt" 
for _d in (OUTPUT_DIR, BNMLD_DIR, BNMLP_DIR, BNMCC_DIR):
    _d.mkdir(parents=True, exist_ok=True)

# # Testing Path
# BASE_DIR = Path("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS")
# INPUT_DIR = Path("/stgsrcsys/host/uat/AII")
# # Monthly accumulated output datasets (replacing libraries BNMLD / BNMLP / BNMCC)
# OUTPUT_DIR = BASE_DIR / "output" / "EIBDEPDP"
# BNMLD_DIR = OUTPUT_DIR / "BNMLD"
# BNMLP_DIR = OUTPUT_DIR / "BNMLP"
# BNMCC_DIR = OUTPUT_DIR / "BNMCC"

# Batch-date control table (report date source)
CTL_BATCH_FILE = Path("/sasdata/dwh/control/ctl_dwh_batch_dttm.sas7bdat")
BATCH_SOURCE_SYSTEM = "LN"

# saspy session configuration
SASPY_CFGNAME = "default"

# SAS date epoch (SAS date value 0 = 01JAN1960)
SAS_EPOCH = date(1960, 1, 1)

for _directory in (OUTPUT_DIR, BNMLD_DIR, BNMLP_DIR, BNMCC_DIR):
    _directory.mkdir(parents=True, exist_ok=True)


# ============================================================
# REPORT DATE DETERMINATION
# DATA REPTDATE (KEEP=REPTDATE);
#   SET LOAN.REPTDATE;
#   CALL SYMPUT('REPTYEAR', PUT(REPTDATE, YEAR2.));
#   CALL SYMPUT('REPTMON', PUT(MONTH(REPTDATE), Z2.));
#   CALL SYMPUT('REPTDAY', PUT(DAY(REPTDATE), Z2.));
#   CALL SYMPUT('RDATE', PUT(REPTDATE, Z5.));
# RUN;
# NOTE: Report date = BATCH_DTTM of SOURCE_SYSTEM_CD 'LN' in
# ctl_dwh_batch_dttm.sas7bdat.
# ============================================================
def get_batch_date() -> date:
    """Report date = BATCH_DTTM of SOURCE_SYSTEM_CD 'LN' in ctl_dwh_batch_dttm."""
    ctl = pd.read_sas(CTL_BATCH_FILE, format="sas7bdat", encoding="latin1")
    ctl["SOURCE_SYSTEM_CD"] = ctl["SOURCE_SYSTEM_CD"].astype(str).str.strip()
    batch = ctl.loc[ctl["SOURCE_SYSTEM_CD"] == BATCH_SOURCE_SYSTEM, "BATCH_DTTM"]
    if batch.empty or pd.isna(batch.iloc[0]):
        raise ValueError(
            f"No BATCH_DTTM for SOURCE_SYSTEM_CD='{BATCH_SOURCE_SYSTEM}' in {CTL_BATCH_FILE}"
        )
    return pd.Timestamp(batch.iloc[0]).date()


def to_sas_date(value: Optional[date]) -> Optional[float]:
    """Convert a Python date to a SAS date number (days since 01JAN1960)."""
    if value is None:
        return None
    return float((value - SAS_EPOCH).days)


# REPTDATE = date(2026, 6, 30)        # UAT testing date
REPTDATE = get_batch_date()
REPTYEAR = f"{REPTDATE.year % 100:02d}"
REPTMON  = f"{REPTDATE.month:02d}"
REPTDAY  = f"{REPTDATE.day:02d}"
RDATE    = to_sas_date(REPTDATE)  # numeric filter key equivalent to SAS &RDATE
REPTDATE_YYMMDD = REPTDATE.strftime("%y%m%d")  # date token used in input filenames


# ============================================================
# INPUT FILE PATHS
# DPLD DD DSN=RBP2.B033.LN.BNM.LOANDISB.RPT(0)
# DPLP DD DSN=RBP2.B033.MIS.BNM.LOANPYMT.RPT(0)
# DPCC DD DSN=RBP2.B033.UC.BNM.CRDTPYMT.RPT(0)
# A filename carrying the report date (<PREFIX>*<yymmdd>*.txt) is used when
# present; otherwise the undated <PREFIX>.txt is used.
# ============================================================
def resolve_input_file(prefix: str) -> Path:
    """Resolve the daily input file for a prefix (dated if available, else undated)."""
    dated_matches = sorted(INPUT_DIR.glob(f"{prefix}*{REPTDATE_YYMMDD}*.txt"))
    if dated_matches:
        return dated_matches[-1]

    plain_file = INPUT_DIR / f"{prefix}.txt"
    if plain_file.exists():
        return plain_file

    raise FileNotFoundError(f"Input file for {prefix} not found in {INPUT_DIR}")

# Production input name
DPLD_FILE = resolve_input_file("LN_BNM_LOANDISB_RPT")   # Loan disbursement
DPLP_FILE = resolve_input_file("MIS_BNM_LOANPYMT_RPT")  # Loan payment
DPCC_FILE = resolve_input_file("UC_BNM_CRDTPYMT_RPT")   # Credit card payment

# # Testing input name
# DPLD_FILE = resolve_input_file("DPLD")  # Loan disbursement
# DPLP_FILE = resolve_input_file("DPLP")  # Loan payment
# DPCC_FILE = resolve_input_file("DPCC")  # Credit card payment

# ============================================================
# FIXED-WIDTH COLUMN SPECIFICATION
# (Identical INPUT statement is shared by DPLD, DPLP and DPCC)
#
# INPUT @001   ACCTNO          11.
#       @013   TRANAMT         11.2
#       @024   TRANDT       MMDDYY6.
#       @033   TRANTME         10.
#       @043   ONLTRAN         10.
#       @053   CHEQNO          10.
#       @063   CURRCODE        $3.
# ============================================================
_RECORD_LENGTH = 65
_COL_ACCTNO = (0, 11)
_COL_TRANAMT = (12, 23)
_COL_TRANDT = (23, 29)
_COL_TRANTME = (32, 42)
_COL_ONLTRAN = (42, 52)
_COL_CHEQNO = (52, 62)
_COL_CURRCODE = (62, 65)


def read_sas_dataset(file_path: Path) -> pl.DataFrame:
    """Read a .sas7bdat dataset into Polars (blank character values -> null)."""
    df = pl.from_pandas(pd.read_sas(file_path, format="sas7bdat", encoding="latin1"))
    currcode = pl.col("CURRCODE").cast(pl.Utf8).str.strip_chars()
    return df.with_columns(
        pl.when(currcode == "")
        .then(None)
        .otherwise(currcode)
        .alias("CURRCODE")
    )


def write_sas_dataset(sas: saspy.SASsession, df: pl.DataFrame, libref: str, table: str) -> None:
    """Write a Polars DataFrame as <libref>.<table> (.sas7bdat) through saspy.
    Numeric columns are stored as 8-byte numerics, CURRCODE as $3."""
    numeric_cols = [name for name, dtype in df.schema.items() if dtype != pl.Utf8]
    pdf = df.with_columns(pl.col(numeric_cols).cast(pl.Float64)).to_pandas()
    result = sas.df2sd(pdf, table=table, libref=libref, char_lengths={"CURRCODE": 3})
    if result is None:
        raise RuntimeError(f"saspy failed to write {libref}.{table}")


def _parse_numeric(raw: str, decimals: int = 0) -> Optional[float]:
    """Replicate SAS numeric informat parsing (w. / w.d), including an
    implied decimal point when no explicit '.' is present in the field.
    Blank fields become SAS missing (None), matching MISSOVER behaviour.
    """
    text = raw.strip()
    if not text:
        return None

    sign = 1
    if text[0] == "-":
        sign = -1
        text = text[1:]
    elif text[0] == "+":
        text = text[1:]

    if not text:
        return None

    if "." in text:
        return sign * float(text)

    if decimals:
        return sign * (int(text) / (10 ** decimals))

    return sign * int(text)


def _parse_mmddyy6(raw: str) -> Optional[date]:
    """Replicate SAS MMDDYY6. informat under OPTIONS YEARCUTOFF=1930.

    Two-digit year yy: yy >= 30 -> 19yy, else 20yy. Invalid dates -> missing.
    """
    text = raw.strip()
    if len(text) < 6 or not text.isdigit():
        return None

    mm = int(text[0:2])
    dd = int(text[2:4])
    yy = int(text[4:6])
    year = 1900 + yy if yy >= 30 else 2000 + yy

    try:
        return date(year, mm, dd)
    except ValueError:
        return None


def read_fixed_width_file(file_path: Path) -> pl.DataFrame:
    """Read a mainframe fixed-width DP transaction file (DPLD / DPLP / DPCC
    layout) and return a Polars DataFrame with SAS-equivalent informats
    applied. MISSOVER semantics: short/blank trailing fields become missing.
    """
    acctno, tranamt, trandt, trantme, onltran, cheqno, currcode = (
        [], [], [], [], [], [], []
    )

    with file_path.open("r", encoding="latin1") as fh:
        for line in fh:
            line = line.rstrip("\r\n")
            if not line.strip():
                continue
            line = line.ljust(_RECORD_LENGTH)

            acctno.append(_parse_numeric(line[_COL_ACCTNO[0]:_COL_ACCTNO[1]]))
            tranamt.append(_parse_numeric(line[_COL_TRANAMT[0]:_COL_TRANAMT[1]], decimals=2))
            trandt.append(to_sas_date(_parse_mmddyy6(line[_COL_TRANDT[0]:_COL_TRANDT[1]])))
            trantme.append(_parse_numeric(line[_COL_TRANTME[0]:_COL_TRANTME[1]]))
            onltran.append(_parse_numeric(line[_COL_ONLTRAN[0]:_COL_ONLTRAN[1]]))
            cheqno.append(_parse_numeric(line[_COL_CHEQNO[0]:_COL_CHEQNO[1]]))
            currcode.append(line[_COL_CURRCODE[0]:_COL_CURRCODE[1]].strip() or None)

    return pl.DataFrame(
        {
            "ACCTNO": acctno,
            "TRANAMT": tranamt,
            "TRANDT": trandt,
            "TRANTME": trantme,
            "ONLTRAN": onltran,
            "CHEQNO": cheqno,
            "CURRCODE": currcode,
        },
        schema={
            "ACCTNO": pl.Int64,
            "TRANAMT": pl.Float64,
            "TRANDT": pl.Float64,
            "TRANTME": pl.Int64,
            "ONLTRAN": pl.Int64,
            "CHEQNO": pl.Int64,
            "CURRCODE": pl.Utf8,
        },
    )


def accumulate_monthly(
    sas: saspy.SASsession,
    daily_df: pl.DataFrame,
    monthly_dir: Path,
    libref: str,
    prefix: str,
    reptmon: str,
    reptday: str,
    reptdt: float,
) -> Path:
    """Replicate the %ACCUM macro:

    %IF "&REPTDAY" EQ "01" %THEN
        DATA BNMx.<PREFIX>&REPTMON; SET <daily>; RUN;
    %ELSE
        DATA BNMx.<PREFIX>&REPTMON; SET BNMx.<PREFIX>&REPTMON;
            IF REPTDATE EQ "&RDATE" THEN DELETE;
        RUN;
        PROC APPEND DATA=<daily> BASE=BNMx.<PREFIX>&REPTMON; RUN;
    """
    table = f"{prefix}{reptmon}"
    monthly_file = monthly_dir / f"{table.lower()}.sas7bdat"

    sas.saslib(libref, path=str(monthly_dir))

    if reptday == "01":
        result_df = daily_df
    else:
        if monthly_file.exists():
            existing_df = read_sas_dataset(monthly_file)
            existing_df = (
                existing_df.filter(pl.col("REPTDATE") != reptdt)
                .select(daily_df.columns)
                .cast(daily_df.schema)
            )
        else:
            existing_df = daily_df.clear()
        result_df = pl.concat([existing_df, daily_df], how="vertical")

    write_sas_dataset(sas, result_df, libref, table)
    return monthly_file


def main() -> None:
    print(
        f"[REPTDATE] REPTDATE={REPTDATE} REPTYEAR={REPTYEAR} "
        f"REPTMON={REPTMON} REPTDAY={REPTDAY} RDATE={int(RDATE):05d}"
    )
    print(f"[INPUT] DPLD={DPLD_FILE}\n[INPUT] DPLP={DPLP_FILE}\n[INPUT] DPCC={DPCC_FILE}")

    # ------------------------------------------------------------
    # DATA DPLD / DPLP / DPCC; INFILE ... MISSOVER; INPUT ...; REPTDATE=&RDATE; RUN;
    # PROC PRINT DATA=...(OBS=10); RUN;
    # ------------------------------------------------------------
    dpld_df = read_fixed_width_file(DPLD_FILE).with_columns(pl.lit(RDATE).alias("REPTDATE"))
    print("\n--- DPLD (first 10 records) ---")
    print(dpld_df.head(10))

    dplp_df = read_fixed_width_file(DPLP_FILE).with_columns(pl.lit(RDATE).alias("REPTDATE"))
    print("\n--- DPLP (first 10 records) ---")
    print(dplp_df.head(10))

    dpcc_df = read_fixed_width_file(DPCC_FILE).with_columns(pl.lit(RDATE).alias("REPTDATE"))
    print("\n--- DPCC (first 10 records) ---")
    print(dpcc_df.head(10))

    # ------------------------------------------------------------
    # %MACRO ACCUM; ... %MEND ACCUM;
    # %ACCUM;
    # ------------------------------------------------------------
    sas = saspy.SASsession(cfgname=SASPY_CFGNAME)
    try:
        ld_file = accumulate_monthly(sas, dpld_df, BNMLD_DIR, "BNMLD", "DPLD", REPTMON, REPTDAY, RDATE)
        lp_file = accumulate_monthly(sas, dplp_df, BNMLP_DIR, "BNMLP", "DPLP", REPTMON, REPTDAY, RDATE)
        cc_file = accumulate_monthly(sas, dpcc_df, BNMCC_DIR, "BNMCC", "DPCC", REPTMON, REPTDAY, RDATE)
    finally:
        sas.endsas()

    print(f"\n[OUTPUT] BNMLD monthly file : {ld_file}")
    print(read_sas_dataset(ld_file))

    print(f"\n[OUTPUT] BNMLP monthly file : {lp_file}")
    print(read_sas_dataset(lp_file))

    print(f"\n[OUTPUT] BNMCC monthly file : {cc_file}")
    print(read_sas_dataset(cc_file))


if __name__ == "__main__":
    main()
