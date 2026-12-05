#!/usr/bin/env python3
"""
Program : EIBDRB02.py
Purpose : Daily Summary Report on Reasons for FD Withdrawals
          Over-The-Counter Based on Receipts by Branch.
          Produces two reports:
            (1) RM Fixed Deposit withdrawals  -> RMWDRAW  (DSN: SAP.PBB.EIBDRB2A)
            (2) FCY Fixed Deposit withdrawals -> FCYWDRAW (DSN: SAP.PBB.EIBDRB2B)
          Each report is split into:
            (A) Individual customer   (CUSTCODE IN 77,78,95,96)
            (B) Non-individual customer
          and, within each, by ACCTTYPE 'C' (PBB) / 'I' (PIBB).
"""

import duckdb
import pandas as pd
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
from pathlib import Path
from datetime import date, datetime

import posixpath
import tempfile
import paramiko

from PBBELF import format_brchcd, format_regnew

# %INC PGM(PBBELF); in the SAS source only drives PUT(BRANCH,BRCHCD.) and
# PUT(BRANCH,REGNEW.) — those are the only two PBBELF formats invoked in this
# program's body, so only format_brchcd/format_regnew are imported.

# ============================================================================
# PATH CONFIGURATION
# ============================================================================
# Production Path
BASE_DIR            = Path("/exdwh/host")
INPUT_DEPOSIT_DIR   = BASE_DIR / "dp/sasdata"       # MIS.FDWDRW&REPTMON
OUTPUT_DIR          = Path("/host_pq/mis/output/report/EIBDRBDP")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# # Testing Path
# BASE_DIR            = Path("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS")
# INPUT_DEPOSIT_DIR   = Path("/stgsrcsys/host/uat/AII/SASDATA")   # MIS.FDWDRW&REPTMON
# CACHE_DIR           = BASE_DIR / "input" / "cache" / "EIBDRB02"
# OUTPUT_DIR = BASE_DIR / "output" / "EIBDRBDP"
# OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
# CACHE_DIR.mkdir(parents=True, exist_ok=True)

# Control files
CTL_BATCH_DTTM = Path("/sasdata/dwh/control/ctl_dwh_batch_dttm.sas7bdat")
CTL_SFTP_INFO  = Path("/sasdata/dwh/control/ctl_dwh_sftp_info.sas7bdat")
BATCH_SOURCE   = "DP"          # SOURCE_SYSTEM_CD used for the report date

# Temporary parquet conversion (deleted automatically after the read)
CHUNK_ROWS = 500_000
TEMP_DIR   = None              # None = system temp; set a path if the default is too small

# SFTP target: DRR (OPER.PBB.PARMLIB(DRR#SFTP))
SFTP_HOST_DESC      = "Data Report Repository (DRR)"
SFTP_PORT           = 22
SFTP_DIR_BANK_TOTAL = "WMTB-SA&S/DEP - SAS/BANK TOTAL"      # STEP01 cd (base folder)
# cd "../MISC/FD & FCY FD WITHDRAWAL" is relative to the folder above
SFTP_DIR_MISC       = posixpath.normpath(
    posixpath.join(SFTP_DIR_BANK_TOTAL, "../MISC/FD & FCY FD WITHDRAWAL")
)                                                           # WMTB-SA&S/DEP - SAS/MISC/FD & FCY FD WITHDRAWAL

# //*----------------------------------------------
# //* FTP HOST DATASETS TO CRM DATAWAREHOUSE SERVER   (commented out in the original JCL)
# //*----------------------------------------------
# //*RUNSFTP  EXEC COZBATCH
# //*CMD.SYSUT1 DD DISP=SHR,DSN=OPER.PBB.PARMLIB(CSASSFTP)
# //*cd TEXTFILE
# //*cd RETAILBANK
# //*PUT //SAP.PBB.EIBDRB01   EIBDRB01@%OMM.%OYY..TXT
# //*PUT //SAP.PBB.EIBDRB2A   EIBDRB2A@%ODD.%OMM.%OYY..TXT
# //*PUT //SAP.PBB.EIBDRB2B   EIBDRB2B@%ODD.%OMM.%OYY..TXT
# //*EOB


# ============================================================================
# CONTROL-FILE HELPERS (batch date, SFTP credentials)
# ============================================================================
def get_batch_date(source_system_cd: str) -> date:
    """Read BATCH_DTTM for the given SOURCE_SYSTEM_CD from the control file."""
    ctl = pd.read_sas(str(CTL_BATCH_DTTM), encoding="latin1")
    ctl["SOURCE_SYSTEM_CD"] = ctl["SOURCE_SYSTEM_CD"].astype(str).str.strip()
    hit = ctl.loc[ctl["SOURCE_SYSTEM_CD"] == source_system_cd, "BATCH_DTTM"]
    if hit.empty:
        raise ValueError(f"SOURCE_SYSTEM_CD '{source_system_cd}' not found in {CTL_BATCH_DTTM}")
    return pd.Timestamp(hit.iloc[0]).date()


def get_sftp_info(host_desc: str) -> dict:
    """Read SFTP credentials for HOST_DESC from ctl_dwh_sftp_info."""
    ctl = pd.read_sas(str(CTL_SFTP_INFO), encoding="latin1")
    for col in ("SFTP_ID", "SFTP_PW", "HOST_IP", "HOST_DESC"):
        ctl[col] = ctl[col].fillna("").astype(str).str.strip()
    hit = ctl.loc[ctl["HOST_DESC"] == host_desc]
    if hit.empty:
        raise ValueError(f"HOST_DESC '{host_desc}' not found in {CTL_SFTP_INFO}")
    row = hit.iloc[0]
    return {"user": row["SFTP_ID"], "password": row["SFTP_PW"], "host": row["HOST_IP"]}


def sftp_put(local_path: Path, remote_dir: str) -> None:
    """cd <remote_dir> then PUT local_path under the same file name (DRR, text file as-is)."""
    info = get_sftp_info(SFTP_HOST_DESC)
    transport = paramiko.Transport((info["host"], SFTP_PORT))
    try:
        transport.connect(username=info["user"], password=info["password"])
        sftp = paramiko.SFTPClient.from_transport(transport)
        try:
            sftp.chdir(remote_dir)
            sftp.put(str(local_path), local_path.name)
        finally:
            sftp.close()
    finally:
        transport.close()
    print(f"  SFTP {local_path.name} -> {SFTP_HOST_DESC}:{remote_dir}/{local_path.name}")


# ============================================================================
# STEP 1: REPORT DATE  (SOURCE_SYSTEM_CD = DP from ctl_dwh_batch_dttm)
# ============================================================================
print("Step 1: Deriving report date...")

reptdate = get_batch_date(BATCH_SOURCE)

REPTYEAR = reptdate.strftime("%Y")          # PUT(REPTDATE,YEAR4.)
REPTMON  = reptdate.strftime("%m")          # PUT(MONTH(REPTDATE),Z2.)
RDATE    = reptdate.strftime("%d/%m/%y")    # PUT(REPTDATE,DDMMYY8.)
RPTDATE  = reptdate                         # WHERE REPTDATE EQ &RPTDATE

# EIBDRB2A@%ODD.%OMM.%OYY..TXT / EIBDRB2B@%ODD.%OMM.%OYY..TXT
DDMMYY     = reptdate.strftime("%d%m%y")
OUTPUT_RM  = OUTPUT_DIR / f"EIBDRB2A@{DDMMYY}.TXT"   # DD: RMWDRAW
OUTPUT_FCY = OUTPUT_DIR / f"EIBDRB2B@{DDMMYY}.TXT"   # DD: FCYWDRAW

print(f"  Report year  : {REPTYEAR}")
print(f"  Report month : {REPTMON}")
print(f"  Report date  : {RDATE}")

# ============================================================================
# STEP 2: RESOLVE INPUT FILE NAME
# ============================================================================
# MIS.FDWDRW&REPTMON encodes only the month in its filename (e.g. FDWDRW07),
# not a day/year. The filename is built directly from REPTMON.
print("\nStep 2: Resolving FDWDRW input file...")

fdwdrw_path = INPUT_DEPOSIT_DIR / f"fdwdrw{REPTMON}.sas7bdat"
print(f"  FDWDRW : {fdwdrw_path.name}")

# ============================================================================
# STEP 3: SAS -> TEMPORARY PARQUET (chunked), read via DuckDB, then deleted
# ============================================================================
def sas_to_parquet(src: Path, dst: Path, tag: str, chunk_rows: int = CHUNK_ROWS) -> int:
    """Chunked .sas7bdat -> Parquet. Schema is locked on the first chunk. Returns row count."""
    print(f"  [{tag}] Converting {src.name} -> temporary parquet ...")
    writer, schema, total = None, None, 0
    try:
        for chunk in pd.read_sas(str(src), encoding="latin1", chunksize=chunk_rows):
            for col in chunk.columns[chunk.dtypes == object]:
                chunk[col] = chunk[col].astype("string")
            table = pa.Table.from_pandas(chunk, preserve_index=False)
            if writer is None:
                schema = table.schema
                writer = pq.ParquetWriter(str(dst), schema, compression="snappy")
            else:
                table = table.cast(schema)
            writer.write_table(table)
            total += len(chunk)
    finally:
        if writer is not None:
            writer.close()
    print(f"  [{tag}] Done - {total:,} rows.")
    return total


def read_wdraw(sas_date: int) -> pl.DataFrame:
    """MIS.FDWDRW&REPTMON where REPTDATE EQ &RPTDATE (temp parquet, removed afterwards)."""
    with tempfile.TemporaryDirectory(dir=TEMP_DIR) as tmp:
        tmp_parquet = Path(tmp) / "fdwdrw.parquet"
        if sas_to_parquet(fdwdrw_path, tmp_parquet, "FDWDRW") == 0:
            return pl.DataFrame(schema={"BRANCH": pl.Int32, "CURCODE": pl.Utf8,
                                        "PRODCD": pl.Int32, "ACCTTYPE": pl.Utf8,
                                        "CUSTCODE": pl.Int32, "RSONCODE": pl.Utf8,
                                        "TRANAMT": pl.Float64})
        con = duckdb.connect(database=":memory:")
        try:
            return con.execute(f"""
                SELECT
                    CAST(BRANCH             AS INTEGER) AS BRANCH,
                    CAST(TRIM(CURCODE)      AS VARCHAR) AS CURCODE,
                    CAST(PRODCD             AS INTEGER) AS PRODCD,
                    CAST(TRIM(ACCTTYPE)     AS VARCHAR) AS ACCTTYPE,
                    CAST(CUSTCODE           AS INTEGER) AS CUSTCODE,
                    CAST(TRIM(RSONCODE)     AS VARCHAR) AS RSONCODE,
                    CAST(TRANAMT            AS DOUBLE)  AS TRANAMT
                FROM read_parquet('{tmp_parquet.as_posix()}')
                WHERE REPTDATE = {sas_date}
            """).pl()
        finally:
            con.close()

# ============================================================================
# STEP 4: BUILD WDRAW
# DATA WDRAW; SET MIS.FDWDRW&REPTMON; WHERE REPTDATE EQ &RPTDATE;
#   TYPE=1; BRABBR=PUT(BRANCH,BRCHCD.); REGION=PUT(BRANCH,REGNEW.);
# ============================================================================
print("\nStep 4: Building WDRAW (reporting-date filter)...")

# compute SAS date value (days since 1960-01-01)
sas_date = (reptdate - date(1960, 1, 1)).days

wdraw = read_wdraw(sas_date)

wdraw = wdraw.with_columns([
    pl.lit(1).alias("TYPE"),
    pl.col("BRANCH").map_elements(format_brchcd, return_dtype=pl.Utf8).alias("BRABBR"),
    pl.col("BRANCH").map_elements(format_regnew, return_dtype=pl.Utf8).alias("REGION"),
])

print(f"  WDRAW rows: {len(wdraw):,}")

# ============================================================================
# FORMAT HELPERS  (approximate SAS default/explicit numeric PUT widths)
# ============================================================================
def _fmt_count(value) -> str:
    """Integer count – no comma, no padding."""
    return str(int(value)) if value is not None else "0"

def _fmt_amount(value) -> str:
    """Amount with commas, no padding."""
    if value is None:
        value = 0.0
    return f"{value:,.0f}"

def _fmt_pct(value) -> str:
    """Percentage rounded to integer, no padding."""
    if value is None:
        value = 0.0
    return str(round(value))


# ============================================================================
# STEP 5: FDRAW&J  (per-branch reason-code pivot, replaces PROC SORT +
# accumulation-by-BRANCH DATA step with a direct group-by aggregation)
# RSONCODE = 'W01'..'W16' -> C1..C16 (count), A1..A16 (sum TRANAMT)
# TOT_CNT / TOT_AMT accumulate regardless of RSONCODE match.
# RSONCODE and TYPE are retained in the SAS KEEP list but never referenced
# by the report output, so they are not carried into the aggregation.
# ============================================================================
REASON_CODES = [f"W{i:02d}" for i in range(1, 17)]


def build_fdraw(df: pl.DataFrame) -> pl.DataFrame:
    """Aggregate reason-code counts/amounts per BRANCH."""
    if df.is_empty():
        return df

    agg_exprs = [
        pl.col("BRABBR").first().alias("BRABBR"),
        pl.col("REGION").first().alias("REGION"),
    ]
    for i, code in enumerate(REASON_CODES, start=1):
        agg_exprs.append(
            pl.when(pl.col("RSONCODE") == code).then(1).otherwise(0)
              .sum().alias(f"C{i}")
        )
        agg_exprs.append(
            pl.when(pl.col("RSONCODE") == code).then(pl.col("TRANAMT")).otherwise(0.0)
              .sum().alias(f"A{i}")
        )
    agg_exprs.append(pl.len().alias("TOT_CNT"))
    agg_exprs.append(pl.col("TRANAMT").sum().alias("TOT_AMT"))

    return df.group_by("BRANCH").agg(agg_exprs).sort("BRANCH")


# ============================================================================
# STEP 6: TOTAL&J  (PROC SUMMARY CLASS TYPE — TYPE is constant=1, so this is
# simply the grand total across all branches) + PC/PA/PGTC/PGTA percentages
# ============================================================================
def build_total(fdraw: pl.DataFrame) -> dict:
    """Grand totals (RC/RA/GTC/GTA) and % composition (PC/PA/PGTC/PGTA)."""
    totals: dict = {}
    for i in range(1, 17):
        totals[f"RC{i}"] = fdraw[f"C{i}"].sum()
        totals[f"RA{i}"] = fdraw[f"A{i}"].sum()
    totals["GTC"] = fdraw["TOT_CNT"].sum()
    totals["GTA"] = fdraw["TOT_AMT"].sum()

    gtc = totals["GTC"] or 0
    gta = totals["GTA"] or 0
    pgtc = 0.0
    pgta = 0.0
    for i in range(1, 17):
        pc = (totals[f"RC{i}"] / gtc * 100) if gtc else 0.0
        pa = (totals[f"RA{i}"] / gta * 100) if gta else 0.0
        totals[f"PC{i}"] = pc
        totals[f"PA{i}"] = pa
        pgtc += pc
        pgta += pa
    totals["PGTC"] = pgtc
    totals["PGTA"] = pgta
    return totals


# ============================================================================
# STEP 7: REPORT WRITER
# RECFM=FB (not FBA) — plain semicolon-delimited text, NO ASA carriage
# control. '@1' items start at column 1; '@4' items start at column 4
# (3 leading blanks).
# ============================================================================
HDR_MAP = {1: "(I) PBB", 2: "(II) PIBB", 3: "(I) PBB", 4: "(II) PIBB"}
CUST_INDIV = [77, 78, 95, 96]

# Literal header row copied verbatim from the SAS PUT statement
# ('REGION' followed directly by 15 semicolons then 'BY REASON CODE').
HEADER_ROW2 = "BRCH;BRCH;REGION;;;;;;;;;;;;;;;BY REASON CODE"


def write_group_report(wdraw_group: pl.DataFrame, rtitle: str, output_path: Path) -> None:
    """Build FDRAW/TOTAL for J=1..4 and write the semicolon-delimited report."""

    def subset(accttype: str, cust_in_list: bool) -> pl.DataFrame:
        cond = pl.col("ACCTTYPE") == accttype
        if cust_in_list:
            cond = cond & pl.col("CUSTCODE").is_in(CUST_INDIV)
        else:
            cond = cond & (~pl.col("CUSTCODE").is_in(CUST_INDIV))
        return wdraw_group.filter(cond)

    wdraw_by_j = {
        1: subset("C", True),   # WDRAW1: PBB  individual
        2: subset("I", True),   # WDRAW2: PIBB individual
        3: subset("C", False),  # WDRAW3: PBB  non-individual
        4: subset("I", False),  # WDRAW4: PIBB non-individual
    }

    lines: list[str] = []

    # ---- initial header block ----
    lines.append("REPORT ID : EIBDRB01")
    lines.append(
        f"TITLE : DAILY SUMMARY REPORT ON REASONS FOR {rtitle} "
        "OVER-THE-COUNTER BASED ON RECEIPTS BY BRANCH"
    )
    lines.append(f"REPORTING DATE : {RDATE}")
    lines.append(" ")
    lines.append("(A) INDIVIDUAL CUSTOMER (CUSTOMER CODE: 77,78,95 AND 96)")

    for j in range(1, 5):
        if j == 3:
            lines.append(" ")
            lines.append("(B) NON-INDIVIDUAL CUSTOMER")

        fdraw = build_fdraw(wdraw_by_j[j])
        if fdraw.is_empty():
            continue

        totals = build_total(fdraw)

        # ---- sub‑report header rows (separator is ";" with no spaces) ----
        lines.append(" ")
        lines.append("   " + HDR_MAP[j])
        lines.append("   " + HEADER_ROW2)

        row3 = ["CODE", "ABBR", ""]
        for code in REASON_CODES:
            row3 += [code, code]
        row3 += ["TOTAL", "TOTAL"]
        lines.append("   " + ";".join(row3))

        row4 = ["", "", ""]
        for _ in REASON_CODES:
            row4 += ["NO.", "RM"]
        # Add extra pair for TOTAL columns
        row4 += ["NO.", "RM"]
        lines.append("   " + ";".join(row4))

        # ---- data rows: separator is " ;" (space + semicolon) ----
        sep = " ;"
        for row in fdraw.iter_rows(named=True):
            fields = [
                _fmt_count(row["BRANCH"]),
                str(row["BRABBR"] or ""),
                str(row["REGION"] or ""),
            ]
            for i in range(1, 17):
                fields.append(_fmt_count(row[f"C{i}"]))
                fields.append(_fmt_amount(row[f"A{i}"]))
            fields.append(_fmt_count(row["TOT_CNT"]))
            fields.append(_fmt_amount(row["TOT_AMT"]))
            lines.append("   " + sep.join(fields))

        # ---- grand total row ----
        total_fields = ["", "TOTAL", ""]
        for i in range(1, 17):
            total_fields.append(_fmt_count(totals[f"RC{i}"]))
            total_fields.append(_fmt_amount(totals[f"RA{i}"]))
        total_fields.append(_fmt_count(totals["GTC"]))
        total_fields.append(_fmt_amount(totals["GTA"]))
        lines.append("  " + sep.join(total_fields))

        # ---- % composition row ----
        pct_fields = ["", "% COMPOSITION", ""]
        for i in range(1, 17):
            pct_fields.append(_fmt_pct(totals[f"PC{i}"]))
            pct_fields.append(_fmt_pct(totals[f"PA{i}"]))
        pct_fields.append(_fmt_pct(totals["PGTC"]))
        pct_fields.append(_fmt_pct(totals["PGTA"]))
        lines.append("  " + sep.join(pct_fields))

    with open(output_path, "w", encoding="latin1") as fh:
        for ln in lines:
            fh.write(ln + "\n")

    print(f"  Output written : {output_path}")
    print(f"  Total lines    : {len(lines):,}")
    print("  --- Preview ---")
    for preview_line in lines[:10]:
        print(f"  {preview_line}")


# ============================================================================
# STEP 8: RM FIXED DEPOSIT REPORT  (RMGROUP: CURCODE='MYR' & PRODCD<>394)
# ============================================================================
print("\nStep 8: Generating RM fixed deposit withdrawal report...")

# CALL SYMPUT('RTITLE',PUT('FD WITHDRAWALS (PBB&PIBB)',$25.));
RTITLE_RM = "FD WITHDRAWALS (PBB&PIBB)"

# NOTE: "IF PRODCD NE 394;" inside "IF CURCODE EQ 'MYR' THEN DO;" is a bare
# subsetting IF — a non-MYR match on 394 never occurs (block only entered
# when MYR), so it simply excludes PRODCD=394 rows from the MYR subset.
wdraw_rm = wdraw.filter(
    (pl.col("CURCODE") == "MYR") & (pl.col("PRODCD") != 394)
)

write_group_report(wdraw_rm, RTITLE_RM, OUTPUT_RM)                    # DD: RMWDRAW
sftp_put(OUTPUT_RM, SFTP_DIR_MISC)

# ============================================================================
# STEP 9: FCY FIXED DEPOSIT REPORT  (FCYGROUP: CURCODE<>'MYR')
# ============================================================================
print("\nStep 9: Generating FCY fixed deposit withdrawal report...")

# CALL SYMPUT('RTITLE',PUT('FCY FD WITHDRAWALS',$18.));
RTITLE_FCY = "FCY FD WITHDRAWALS"

wdraw_fcy = wdraw.filter(pl.col("CURCODE") != "MYR")

write_group_report(wdraw_fcy, RTITLE_FCY, OUTPUT_FCY)                 # DD: FCYWDRAW
sftp_put(OUTPUT_FCY, SFTP_DIR_MISC)

print("\nEIBDRB02 complete.\n")
