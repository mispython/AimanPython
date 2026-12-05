#!/usr/bin/env python3
"""
Program : EIMISR01.py
Purpose : Monthly report on savings deposits' outstanding balance
          (Report ID: DMMISR01) and accounts breakdown by branch,
          for PBB (conventional) & PIBB (Islamic) combined.

Notes on conversion:
  - Report date comes from ctl_dwh_batch_dttm.sas7bdat, SOURCE_SYSTEM_CD = DP.
    There is no dependency on REPTDATE / input_date / output_date.
  - DYPOSXBR&REPTMON (.sas7bdat) is resolved as DYPOSXBR{REPTMON}.sas7bdat
    under INPUT_DIR. It is converted to a temporary Parquet file, read via
    DuckDB, and the temporary file is deleted afterwards (no cache is kept).
  - LIBNAME MIS "SAP.PBB.MIS.D&REPTYEAR" is not applicable: there is no
    separate MIS_DIR input in this environment.
  - //ISR01 DD ... DCB=(...,RECFM=FB,...) -> RECFM=FB (not FBA), meaning
    the original output carries NO ASA carriage-control characters.
    The report is plain semicolon-delimited, fixed-column text.
  - The output file is SFTP'd to the Data Report Repository (DRR), folder
    "WMTB-SA&S/DEP - SAS/RM RPT/SA/OS BALANCE", as in the //RUNSFTP step.
  - The SFTP target filename SA_BAL&ACC@&REPTMON&REPTYR..TXT uses the macro
    variable &ACC, which is never assigned in the source. SAS leaves an
    unresolved reference as literal text, so it is kept literally (ACC_TOKEN).
"""

from __future__ import annotations

import gc
import tempfile
from pathlib import Path
from datetime import date

import duckdb
import pandas as pd
import paramiko
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

# ============================================================
# REPORT DATE  (from batch control file, SOURCE_SYSTEM_CD = DP)
# ============================================================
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


RDATE: date = get_batch_date(BATCH_SOURCE)      # actual report date (used for filtering)
REPTYEAR    = RDATE.strftime("%Y")              # YEAR4.  e.g. "2026"
REPTYR      = RDATE.strftime("%y")              # YEAR2.  e.g. "26"
REPTMON     = RDATE.strftime("%m")              # Z2.     zero-padded month
REPTDAY     = RDATE.strftime("%d")              # Z2.     zero-padded day
REPTDT      = RDATE.strftime("%d/%m/%Y")        # DDMMYY10. equivalent, e.g. "23/08/2026"

# ============================================================
# PATH CONFIGURATION
# ============================================================
# Production Path
BASE_DIR    = Path("/exdwh/host/mis")
INPUT_DIR   = BASE_DIR / f"D{REPTYEAR}"     # Kena tanya SKP
BRHFILE     = Path("/sasdata/rawdata/lookup") / "LKP_BRANCH"

# Control files (batch date per source system, SFTP credentials)
CTL_DIR        = Path("/sasdata/dwh/control")
CTL_BATCH_DTTM = CTL_DIR / "ctl_dwh_batch_dttm.sas7bdat"
CTL_SFTP_INFO  = CTL_DIR / "ctl_dwh_sftp_info.sas7bdat"
BATCH_SOURCE   = "DP"          # SOURCE_SYSTEM_CD used for the report date

OUTPUT_DIR  = Path("/host_pq/mis/output/report/EIMISR01")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Temporary Parquet conversion area (None = system temp)
TEMP_DIR = None

# SFTP target (//RUNSFTP -> Data Report Repository)
SFTP_HOST_DESC  = "Data Report Repository (DRR)"
SFTP_REMOTE_DIR = "WMTB-SA&S/DEP - SAS/RM RPT/SA/OS BALANCE"
SFTP_PORT       = 22

# # Testing Path
# BASE_DIR = Path("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS")
# INPUT_DIR = BASE_DIR / "input" / "prod" / "deposit"
# OUTPUT_DIR = BASE_DIR / "output" / "EIMISR01"
# OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# # BRHFILE: static-name flat file (no date component) -> direct path reference
# BRHFILE = Path("/sasdata/rawdata/lookup") / "LKP_BRANCH"

# //ISR01 DD DSN=SAP.PBB.EIMISR01.TEXT ... DCB=(LRECL=1000,RECFM=FB,...)
LRECL = 1000

# Chunked .sas7bdat -> Parquet streaming
CHUNK_ROWS = 500_000

# ============================================================
# INPUT / OUTPUT FILE NAMES
# DYPOSXBR&REPTMON.sas7bdat -> month taken from the report date
# SA_BAL&ACC@&REPTMON&REPTYR..TXT -> &ACC is never assigned in the SAS source,
# so SAS keeps it as literal text; it is kept literally here as well.
# ============================================================
DYPOSXBR_SAS = INPUT_DIR / f"dyposxbr{REPTMON}.sas7bdat"

ACC_TOKEN    = "&ACC"
ISR01_OUTPUT = OUTPUT_DIR / f"SA_BAL{ACC_TOKEN}@{REPTMON}{REPTYR}.TXT"

# ============================================================
# HELPER: STREAM .sas7bdat -> PARQUET  (memory-efficient chunked conversion)
# ============================================================
def sas_to_parquet(sas_path: Path, cache_path: Path, tag: str) -> None:
    """Convert a .sas7bdat to Parquet in streaming chunks."""
    print(f"  [{tag}] Converting {sas_path.name} -> {cache_path.name} ...")
    writer = None
    schema = None
    total = 0

    reader = pd.read_sas(sas_path, encoding="latin1", chunksize=CHUNK_ROWS)
    for chunk in reader:
        table = pa.Table.from_pandas(chunk, preserve_index=False)

        if schema is None:
            schema = table.schema
            writer = pq.ParquetWriter(cache_path, schema, compression="snappy")
        else:
            cast_arrays = []
            for field in schema:
                col = table.column(field.name)
                if col.type != field.type:
                    try:
                        col = col.cast(field.type, safe=False)
                    except Exception as e:
                        print(
                            f"  [{tag}] WARNING: Cannot cast '{field.name}' "
                            f"from {col.type} to {field.type}: {e} — filling nulls"
                        )
                        col = pa.nulls(len(col), type=field.type)
                cast_arrays.append(col)
            table = pa.Table.from_arrays(cast_arrays, schema=schema)

        writer.write_table(table)
        total += len(chunk)
        del chunk, table
        gc.collect()

    if writer:
        writer.close()
    print(f"  [{tag}] Done — {total:,} rows cached.")


# ============================================================
# FIXED-WIDTH FIELD / DELIMITER LINE BUILDER
# ============================================================
def build_line(placements: list[tuple[int, str]], length: int = LRECL) -> str:
    """Lay text fragments onto a space-filled line at 1-based SAS columns."""
    line = [" "] * length
    for col, text in placements:
        start = col - 1
        end = start + len(text)
        line[start:end] = list(text)
    return "".join(line)


def fmt_comma(value, width: int, decimals: int) -> str:
    """COMMAw.d equivalent: thousands-separated, right-justified."""
    if value is None:
        value = 0
    return f"{value:,.{decimals}f}".rjust(width)


def fmt_num(value: int, width: int) -> str:
    """w. numeric equivalent: right-justified, no leading zeros."""
    return str(value).rjust(width)


def fmt_zero(value: int, width: int) -> str:
    """Zw. equivalent: zero-padded, right-justified."""
    return str(value).zfill(width)


# ============================================================
# DATA BRHDATA
#   INFILE BRHFILE;
#   INPUT @002 BRANCH  3.
#         @006 BRABBR $3.
#         @050 STATUS $1.
#         ;
#   IF BRANCH IN (101,279) THEN STATUS='C';
# ============================================================
def read_branch_lookup(path: Path) -> pl.DataFrame:
    records = []
    with path.open("r", encoding="latin1") as fh:
        for raw_line in fh:
            line = raw_line.rstrip("\n")
            branch = int(line[1:4])
            brabbr = line[5:8].strip()
            status = line[49:50].strip()
            if branch in (101, 279):
                status = "C"
            records.append({"BRANCH": branch, "BRABBR": brabbr, "STATUS": status})

    # PROC SORT DATA=BRHDATA; BY BRANCH BRABBR; -> removed. The merge below
    # is implemented as a hash join on BRANCH, which does not require either
    # side to be pre-sorted.
    return pl.DataFrame(records)


# ============================================================
# PROC SORT DATA=MIS.DYPOSXBR&REPTMON OUT=SABAL;
#    BY BRANCH;
#    WHERE REPTDATE = &RDATE;
# NOTE: SAS stores dates as "days since 1960-01-01" (numeric, not a DATE type).
# pd.read_sas() -> Parquet keeps REPTDATE as DOUBLE, so we must compare
# against the equivalent SAS numeric day value instead of a SQL DATE literal.
# ============================================================
_SAS_EPOCH = date(1960, 1, 1)


def _to_sas_date_value(d: date) -> int:
    """Convert a Python date to SAS's numeric date (days since 1960-01-01)."""
    return (d - _SAS_EPOCH).days


def read_sabal(reptdate_value: date) -> pl.DataFrame:
    """
    Convert DYPOSXBR to a temporary Parquet file, read it via DuckDB
    (WHERE REPTDATE = &RDATE, ORDER BY BRANCH), then delete the temp file.
    """
    sas_date_num = _to_sas_date_value(reptdate_value)
    with tempfile.TemporaryDirectory(dir=TEMP_DIR) as tmp:
        tmp_parquet = Path(tmp) / f"{DYPOSXBR_SAS.stem}.parquet"
        sas_to_parquet(DYPOSXBR_SAS, tmp_parquet, "DYPOSXBR")

        con = duckdb.connect(database=":memory:")
        try:
            query = f"""
                SELECT
                    CAST(BRANCH AS BIGINT) AS BRANCH,
                    TOTSAVG, TOTSAVGI, SACNT, ISACNT
                FROM read_parquet('{tmp_parquet.as_posix()}')
                WHERE CAST(REPTDATE AS DOUBLE) = {sas_date_num}
                ORDER BY BRANCH
            """
            return con.execute(query).pl()
        finally:
            con.close()
    # temp folder and Parquet file are removed here


# ============================================================
# DATA ALLSA SABAL EXCEP;
#    MERGE SABAL(IN=A) BRHDATA;
#    BY BRANCH;
#    IF A;
#    IF TOTSAVG  = . THEN TOTSAVG  = 0;
#    IF TOTSAVGI = . THEN TOTSAVGI = 0;
#    TOTSA   = SUM(TOTSAVG,TOTSAVGI);
#    TOTSAML = INT(ROUND(TOTSA/1000));
#    TOTCNT  = SUM(SACNT,ISACNT);
#    OUTPUT ALLSA;
#    IF STATUS = 'O' THEN OUTPUT SABAL;
#    ELSE                 OUTPUT EXCEP;
# ============================================================
def build_allsa_sabal_excep(
    sabal: pl.DataFrame, brhdata: pl.DataFrame
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    # MERGE ... IF A  ->  keep every SABAL row, left-join branch attributes
    merged = sabal.join(brhdata, on="BRANCH", how="left")

    merged = merged.with_columns(
        [
            pl.col("TOTSAVG").fill_null(0.0),
            pl.col("TOTSAVGI").fill_null(0.0),
            pl.col("SACNT").fill_null(0),
            pl.col("ISACNT").fill_null(0),
            pl.col("BRABBR").fill_null(""),
            pl.col("STATUS").fill_null(""),
        ]
    )

    merged = merged.with_columns(
        [
            (pl.col("TOTSAVG") + pl.col("TOTSAVGI")).alias("TOTSA"),
            (pl.col("SACNT") + pl.col("ISACNT")).alias("TOTCNT"),
        ]
    )

    # TOTSAML = INT(ROUND(TOTSA/1000))  -- SAS ROUND is round-half-away-from-zero
    merged = merged.with_columns(
        pl.when(pl.col("TOTSA") >= 0)
        .then(((pl.col("TOTSA") / 1000) + 0.5).floor())
        .otherwise(-(((-pl.col("TOTSA") / 1000) + 0.5).floor()))
        .cast(pl.Int64)
        .alias("TOTSAML")
    )

    # Row order in the report follows BRANCH ascending (the original sorted
    # merge order) -> a single sort here is required for correct report
    # layout, unlike the input-side sorts which were purely mechanical.
    merged = merged.sort("BRANCH")

    allsa = merged
    sabal_open = merged.filter(pl.col("STATUS") == "O")
    excep = merged.filter(pl.col("STATUS") != "O")

    return allsa, sabal_open, excep


def build_detail_line(seq: int, row: dict) -> str:
    return build_line(
        [
            (1, fmt_num(seq, 3)),
            (4, ";"),
            (5, str(row.get("BRABBR") or "").ljust(3)[:3]),
            (17, ";"),
            (18, fmt_zero(row["BRANCH"], 3)),
            (29, ";"),
            (30, fmt_comma(row["TOTSAVG"], 20, 2)),
            (50, ";"),
            (51, fmt_comma(row["TOTSAVGI"], 20, 2)),
            (71, ";"),
            (72, fmt_comma(row["TOTSA"], 20, 2)),
            (92, ";"),
            (93, fmt_comma(row["TOTSAML"], 20, 0)),
            (113, ";"),
            (114, fmt_comma(row["SACNT"], 20, 0)),
            (134, ";"),
            (135, fmt_comma(row["ISACNT"], 20, 0)),
            (155, ";"),
            (156, fmt_comma(row["TOTCNT"], 20, 0)),
            (176, ";"),
        ]
    )


def _sum_columns(df: pl.DataFrame) -> dict:
    cols = ["TOTSAVG", "TOTSAVGI", "TOTSA", "TOTSAML", "SACNT", "ISACNT", "TOTCNT"]
    if df.height == 0:
        return {c: 0 for c in cols}
    return df.select([pl.col(c).sum() for c in cols]).row(0, named=True)


def build_total_line(label: str, df: pl.DataFrame) -> str:
    sums = _sum_columns(df)
    return build_line(
        [
            (4, ";"),
            (5, label),
            (17, ";"),
            (29, ";"),
            (30, fmt_comma(sums["TOTSAVG"], 20, 2)),
            (50, ";"),
            (51, fmt_comma(sums["TOTSAVGI"], 20, 2)),
            (71, ";"),
            (72, fmt_comma(sums["TOTSA"], 20, 2)),
            (92, ";"),
            (93, fmt_comma(sums["TOTSAML"], 20, 0)),
            (113, ";"),
            (114, fmt_comma(sums["SACNT"], 20, 0)),
            (134, ";"),
            (135, fmt_comma(sums["ISACNT"], 20, 0)),
            (155, ";"),
            (156, fmt_comma(sums["TOTCNT"], 20, 0)),
            (176, ";"),
        ]
    )


# ============================================================
# REPORT WRITER
#   (RECFM=FB on //ISR01 -> no ASA carriage control characters)
# ============================================================
def write_report(
    output_path: Path,
    reptdt: str,
    sabal_open: pl.DataFrame,
    excep: pl.DataFrame,
    allsa: pl.DataFrame,
) -> None:
    lines: list[str] = []

    # ---- Title block (plain text lines, column 1) ----
    lines.append(build_line([(1, "REPORT ID : EIMISR01")]))
    lines.append(
        build_line(
            [
                (
                    1,
                    "MONTHLY SAVINGS DEPOSITS OUTSTANDING BALANCE & "
                    f"ACCOUNTS BY BRANCH @ {reptdt}",
                )
            ]
        )
    )
    lines.append(
        build_line(
            [(1, "RETAIL FINANCIAL SERVICES - SALES ADMINISTRATION & SUPPORT")]
        )
    )
    lines.append(build_line([(1, " ")]))

    # ---- Table header (4 rows) ----
    lines.append(
        build_line(
            [
                (4, ";"), (17, ";"), (29, ";"), (50, ";"),
                (51, "OUTSTANDING BALANCE"), (71, ";"), (92, ";"),
                (113, ";"), (134, ";"),
                (135, "NO. OF OUSTANDING ACCOUNTS"), (175, ";;"),
            ]
        )
    )
    lines.append(
        build_line(
            [
                (4, ";"), (17, ";"), (29, ";"), (50, ";"),
                (51, "(RM)"), (71, ";"), (92, ";"), (113, ";"), (134, ";"),
                (135, "(ALL BALANCES)"), (155, ";"), (176, ";"),
            ]
        )
    )
    lines.append(
        build_line(
            [
                (2, "NO"), (4, ";"),
                (5, "BRANCH ABBV."), (17, ";"),
                (18, "BRANCH CODE"), (29, ";"),
                (30, "PBB"), (50, ";"),
                (51, "PIBB"), (71, ";"),
                (72, "TOTAL"), (92, ";"),
                (93, "TOTAL (RM '000)"), (113, ";"),
                (114, "PBB"), (134, ";"),
                (135, "PIBB"), (155, ";"),
                (156, "TOTAL"), (176, ";"),
            ]
        )
    )
    lines.append(
        build_line(
            [
                (4, ";"), (17, ";"),
                (30, "(A)"), (50, ";"),
                (51, "(B)"), (71, ";"),
                (72, "(C)=(A)+(B)"), (92, ";"), (113, ";"),
                (114, "(D)"), (134, ";"),
                (135, "(E)"), (155, ";"),
                (156, "(F)=(D)+(E)"), (176, ";"),
            ]
        )
    )

    # ---- SABAL detail rows (STATUS = 'O') + TOTAL (A) ----
    for idx, row in enumerate(sabal_open.iter_rows(named=True), start=1):
        lines.append(build_detail_line(idx, row))
    lines.append(build_total_line("TOTAL (A)", sabal_open))

    # ---- Exceptional report (STATUS <> 'O', includes unmatched branches) ----
    if excep.height == 0:
        # SAS: IF TRN=0 branch — header + label-only "TOTAL (B)" line, no
        # detail rows and no numeric fields at all.
        lines.append(build_line([(4, ";"), (5, "EXCEPTIONAL REPORT")]))
        lines.append(build_line([(4, ";"), (5, "(CLOSED/MERGED BRANCHES)")]))
        lines.append(build_line([(4, ";"), (5, "TOTAL (B)")]))
    else:
        lines.append(build_line([(4, ";"), (5, "EXCEPTIONAL REPORT")]))
        lines.append(build_line([(4, ";"), (5, "(CLOSED/MERGED BRANCHES)")]))
        for idx, row in enumerate(excep.iter_rows(named=True), start=1):
            lines.append(build_detail_line(idx, row))
        lines.append(build_total_line("TOTAL (B)", excep))

    # ---- Grand total (A)+(B): PROC SUMMARY DATA=ALLSA NWAY; ----
    grand = _sum_columns(allsa)
    lines.append(
        build_line(
            [
                (4, ";"),
                (5, "GRAND TOTAL (A)+(B)"),
                (28, ";;"),
                (30, fmt_comma(grand["TOTSAVG"], 20, 2)),
                (50, ";"),
                (51, fmt_comma(grand["TOTSAVGI"], 20, 2)),
                (71, ";"),
                (72, fmt_comma(grand["TOTSA"], 20, 2)),
                (92, ";"),
                (93, fmt_comma(grand["TOTSAML"], 20, 0)),
                (113, ";"),
                (114, fmt_comma(grand["SACNT"], 20, 0)),
                (134, ";"),
                (135, fmt_comma(grand["ISACNT"], 20, 0)),
                (155, ";"),
                (156, fmt_comma(grand["TOTCNT"], 20, 0)),
                (176, ";"),
            ]
        )
    )

    # //DELETE EXEC PGM=IEFBR14 (delete-before-create) -> handled by "w" mode
    with output_path.open("w", encoding="latin1", newline="\n") as fh:
        fh.write("\n".join(lines) + "\n")

    print(f"[EIMISR01] Report written to : {output_path}")
    print(f"[EIMISR01] Total lines written: {len(lines)}")
    print(f"[EIMISR01] SABAL (open) rows  : {sabal_open.height}")
    print(f"[EIMISR01] EXCEP rows         : {excep.height}")
    print(f"[EIMISR01] Grand total balance: {fmt_comma(grand['TOTSA'], 20, 2).strip()}")


# ============================================================
# NOTE - FTP / JCL infrastructure steps
# ============================================================
# //STEP01 EXEC PGM=ICEGENER  (stage "cd" command file for DRR)
#   -> replaced by sftp_put(): chdir(SFTP_REMOTE_DIR) then put().
# //RUNSFTP EXEC COZBATCH     (SFTP host file to Data Report Repository)
#   -> sftp_put(), file sent as SA_BAL&ACC@<MM><YY>.TXT (text, LRECL=1000 kept).
# DATA _NULL_;
#    FILE SFTP01;
#    PUT @1 "put //SAP.PBB.EIMISR01.TEXT  SA_BAL&ACC@&REPTMON&REPTYR..TXT";
# RUN;
#   -> builds the command file used only by the commented-out block below.
#
# //*--------------------------------------------------------------------
# //* FTP TO SAS DATAWAREHOUSE  (commented out in the original JCL)
# //*--------------------------------------------------------------------
# //*RUNSFTP  EXEC COZBATCH
# //*CMD.SYSUT1 DD DISP=SHR,DSN=OPER.PBB.PARMLIB(CSASSFTP)
# //*           DD *
# //*lzopts servercp=$servercp,notrim,overflow=trunc,mode=text
# //*lzopts linerule=$lr
# //*cd "TextFile/RetailBank/Monthly/MTH-END/RM MTG/SA"
# //*           DD DISP=SHR,DSN=&&FTPCMD
# //*           DD *
# //*EOB

# ============================================================
# SFTP TO DATA REPORT REPOSITORY (DRR)
# //RUNSFTP EXEC COZBATCH ... cd "<remote dir>" ; PUT <file> <remote name>
# ============================================================
def read_sftp_credentials(host_desc: str) -> dict:
    """Look up SFTP_ID / SFTP_PW / HOST_IP for HOST_DESC in the control file."""
    info = pd.read_sas(str(CTL_SFTP_INFO), encoding="latin1")
    for col in ("SFTP_ID", "SFTP_PW", "HOST_IP", "HOST_DESC"):
        info[col] = info[col].fillna("").astype(str).str.strip()
    hit = info.loc[info["HOST_DESC"] == host_desc]
    if hit.empty:
        raise ValueError(f"HOST_DESC '{host_desc}' not found in {CTL_SFTP_INFO}")
    row = hit.iloc[0]
    return {"user": row["SFTP_ID"], "password": row["SFTP_PW"], "host": row["HOST_IP"]}


def sftp_put(local_path: Path, remote_dir: str, remote_name: str) -> None:
    """Upload local_path to remote_dir/remote_name on the DRR server."""
    cred = read_sftp_credentials(SFTP_HOST_DESC)
    transport = paramiko.Transport((cred["host"], SFTP_PORT))
    try:
        transport.connect(username=cred["user"], password=cred["password"])
        sftp = paramiko.SFTPClient.from_transport(transport)
        try:
            sftp.chdir(remote_dir)
            sftp.put(str(local_path), remote_name)
        finally:
            sftp.close()
    finally:
        transport.close()
    print(f"[EIMISR01] SFTP OK -> {SFTP_HOST_DESC} : {remote_dir}/{remote_name}")


def main() -> None:
    print(f"Report date (RDATE) : {RDATE}")
    print(f"REPTMON / REPTYEAR  : {REPTMON} / {REPTYEAR}")
    print(f"DYPOSXBR input file : {DYPOSXBR_SAS.name}")

    brhdata = read_branch_lookup(BRHFILE)
    sabal = read_sabal(RDATE)

    allsa, sabal_open, excep = build_allsa_sabal_excep(sabal, brhdata)

    write_report(ISR01_OUTPUT, REPTDT, sabal_open, excep, allsa)

    sftp_put(ISR01_OUTPUT, SFTP_REMOTE_DIR, ISR01_OUTPUT.name)

    del allsa, sabal_open, excep, sabal, brhdata
    gc.collect()


if __name__ == "__main__":
    main()
