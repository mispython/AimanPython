#!/usr/bin/env python3
"""
Program : EIBDOFCY.py
Purpose : Outstanding FCY Loan, CA and FD (Indiv and Non-Indiv) - FCY
"""

import polars as pl
import pandas as pd                 # required for pd.read_sas()
import pyreadstat

from pathlib import Path
from datetime import date

import tempfile
import re
import gc
import sys
import paramiko
import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pandas.io.sas.sas_constants import sas_date_formats, sas_datetime_formats

# =============================================================================
# REPORT DATE (batch control file, SOURCE_SYSTEM_CD = 'DP')
# Replaces: DATA REPTDATE; SET DEPO.REPTDATE; CALL SYMPUT('RDATE', PUT(REPTDATE,DDMMYY10.));
# =============================================================================
CTL_BATCH_DTTM = Path("/sasdata/dwh/control/ctl_dwh_batch_dttm.sas7bdat")
BATCH_SOURCE   = "DP"


def get_batch_date(source_system_cd: str) -> date:
    """Read BATCH_DTTM for the given SOURCE_SYSTEM_CD from the control file."""
    ctl = pd.read_sas(str(CTL_BATCH_DTTM), encoding="latin1")
    ctl["SOURCE_SYSTEM_CD"] = ctl["SOURCE_SYSTEM_CD"].astype(str).str.strip()
    hit = ctl.loc[ctl["SOURCE_SYSTEM_CD"] == source_system_cd, "BATCH_DTTM"]
    if hit.empty:
        raise ValueError(f"SOURCE_SYSTEM_CD '{source_system_cd}' not found in {CTL_BATCH_DTTM}")
    return pd.Timestamp(hit.iloc[0]).date()


REPTDATE = get_batch_date(BATCH_SOURCE)
REPTDAY  = REPTDATE.strftime("%d")          # DD, used in input file names
RDATE    = REPTDATE.strftime("%d/%m/%Y")    # DDMMYY10.

# =============================================================================
# CONFIGURATION
# =============================================================================
TEMP_DIR   = None   # None = system temp; set a path if the default temp area is too small

# # Testing Path
# BASE_DIR    = Path("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS")
# INPUT_DIR   = Path("/stgsrcsys/host/uat/AII")
# CACHE_DIR   = BASE_DIR / "input" / "cache" / "EIBDOFCY"
# CACHE_DIR.mkdir(parents=True, exist_ok=True)

# FD_PATH      = INPUT_DIR / "MNITB"  / "intg_dp_acct_fd_d18.sas7bdat"
# CURR_PATH    = INPUT_DIR / "MNITB"  / "intg_dp_acct_current_d18.sas7bdat"
# LN_NOTE_PATH = INPUT_DIR / "MNILN"  / "enrh_ln_note_d18.sas7bdat"

# OUTPUT_DIR  = BASE_DIR  / "output/EIBDOFCY"
# OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Production Path
INPUT_DIR     = Path("/sas")
LN_NOTE_PATH  = INPUT_DIR / "ln" / "dwh" / "enrichment" / f"enrh_ln_note_d{REPTDAY}.sas7bdat"
DEPOSIT_PATH  = INPUT_DIR / "deposit" / "dwh" / "integration"
FD_PATH       = DEPOSIT_PATH / f"intg_dp_acct_fd_d{REPTDAY}.sas7bdat"
CURR_PATH     = DEPOSIT_PATH / f"intg_dp_acct_current_d{REPTDAY}.sas7bdat"

OUTPUT_DIR    = Path("/host_pq/mis/output/report") / "EIBDOFCY"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# SFTP (DRR - Data Report Repository System)
SFTP_CONTROL_FILE = Path("/sasdata/dwh/control/ctl_dwh_sftp_info.sas7bdat")
DRR_HOST_DESC     = "Data Report Repository (DRR)"
DRR_REMOTE_DIR    = "TD/INTERBANK/CFTWG"

"""
FD_PATH      : DEPO.FD      - FD dataset (.sas7bdat); WHERE CURCODE NE 'MYR'
CURR_PATH    : DEPO.CURRENT - CA dataset (.sas7bdat); WHERE CURCODE NE 'MYR'
LN_NOTE_PATH : LOAN.LNNOTE  - loan note dataset (.sas7bdat); WHERE CURCODE NE 'MYR'
"""

REQUIRED_FD_COLUMNS   = {"CUSTCODE", "CURCODE", "CURBAL", "ENTITY_CD"}
REQUIRED_CURR_COLUMNS = {"CUSTCODE", "CURCODE", "CURBAL", "ENTITY_CD"}
REQUIRED_LN_COLUMNS   = {"CUSTCODE", "CURCODE", "CURBAL", "ENTITY_CD"}

# =============================================================================
# Helper - read one .sas7bdat and return a Polars DataFrame
# =============================================================================
# def _cache_is_fresh(sas_path: Path, cache_path: Path) -> bool:
#     return cache_path.exists() and cache_path.stat().st_mtime >= sas_path.stat().st_mtime


# def _sas_to_parquet(sas_path: Path, cache_path: Path, tag: str) -> None:
#     print(f"  [{tag}] Converting {sas_path.name} -> {cache_path.name} ...")
#     tmp_path = cache_path.with_suffix(".parquet.tmp")   # written aside, swapped in when complete
#     writer = None
#     schema = None
#     total = 0
#     for chunk in pd.read_sas(sas_path, format="sas7bdat", encoding="latin1", chunksize=CHUNK_ROWS):
#         chunk.columns = [str(c).upper().strip() for c in chunk.columns]
#         if schema is None:
#             schema = pa.schema([pa.field(c, _sas_type_to_arrow(t)) for c, t in chunk.dtypes.items()])
#             writer = pq.ParquetWriter(tmp_path, schema, compression="snappy")
#         table = pa.Table.from_pandas(chunk, schema=schema, preserve_index=False)
#         writer.write_table(table)
#         total += len(chunk)
#         del chunk, table
#         gc.collect()
#     if writer:
#         writer.close()
#     tmp_path.replace(cache_path)
#     print(f"  [{tag}] Done - {total:,} rows cached.")


# def _load_cached(sas_path: Path, tag: str) -> Path:
#     if not sas_path.exists():
#         raise FileNotFoundError(f"Missing required input file: {sas_path}")
#     # Cache name = immediate parent folder + file stem, so same-named files in
#     # different subfolders never share a cache.
#     cache_path = CACHE_DIR / f"{sas_path.parent.name}_{sas_path.stem}.parquet"
#     if _cache_is_fresh(sas_path, cache_path):
#         print(f"  [{tag}] Cache fresh - skipping conversion.")
#     else:
#         _sas_to_parquet(sas_path, cache_path, tag)
#     return cache_path


# def _read_pq(cache_path: Path, required: set[str], source: Path) -> pl.DataFrame:
#     """Validate columns, then read only the required columns from the Parquet cache via DuckDB."""
#     _require_columns(pq.read_schema(cache_path).names, required, source)
#     cols = ", ".join(f'"{c}"' for c in sorted(required))
#     con = duckdb.connect(database=":memory:")
#     try:
#         return con.execute(
#             f"SELECT {cols} FROM read_parquet('{cache_path.as_posix()}')"
#         ).pl()
#     finally:
#         con.close()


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


def _read_sas_via_parquet(sas_path: Path, required: set[str], tag: str) -> pl.DataFrame:
""".sas7bdat -> temporary Parquet (required columns only) -> DuckDB -> Polars."""
with tempfile.TemporaryDirectory(dir=TEMP_DIR) as tmp:
    tmp_parquet = Path(tmp) / f"{tag}.parquet"
    sas_to_parquet(sas_path, tmp_parquet, tag, sorted(required))

    con = duckdb.connect(database=":memory:")
    try:
        df = con.execute(
            f"SELECT * FROM read_parquet('{tmp_parquet.as_posix()}')"
        ).pl()
    finally:
        con.close()
return df


# # =============================================================================
# # CACHE INPUTS  (.sas7bdat -> Parquet, reused while the SAS file is unchanged)
# # =============================================================================
# print("Caching input SAS datasets to Parquet...")

# FD_CACHE        = _load_cached(FD_PATH,   "FD_FCY")
# CURR_CACHE      = _load_cached(CURR_PATH, "CURR_FCY")
# LN_NOTE_CACHE   = _load_cached(LN_NOTE_PATH,  "LN_NOTE")

# =============================================================================
# DATA FD  (SET DEPO.FD; WHERE CURCODE NE 'MYR')
# Only FCY FD records are needed - sourced from FD_FCY_PATH.
# DEPO.FD (MYR-only records) is excluded per WHERE CURCODE NE 'MYR'.
# =============================================================================
# _read_sas_via_parquet(FD_PATH, REQUIRED_FD_COLUMNS, "FD")
_fd_raw = _read_sas_via_parquet(FD_PATH, REQUIRED_FD_COLUMNS, "FD")

fd_raw = (
    _fd_raw
    .with_columns(
        pl.col("CUSTCODE")
          .cast(pl.Float64).cast(pl.Int64).cast(pl.Utf8)
          .str.strip_chars()
    )
    .filter(pl.col("CURCODE") != "MYR")
    .filter(pl.col("ENTITY_CD").fill_null("").str.strip_chars() != "PIBB")   # PBB only
    .select(["CUSTCODE", "CURCODE", "CURBAL"])
)

fd_df = (
    fd_raw
    .with_columns([
        pl.when(pl.col("CUSTCODE").is_in(["77", "78", "95", "96"]))
          .then(pl.lit("A")).otherwise(pl.lit("B"))
          .alias("IND"),
        pl.when(pl.col("CUSTCODE").is_in(["77", "78", "95", "96"]))
          .then(pl.col("CURBAL")).otherwise(pl.lit(None, dtype=pl.Float64))
          .alias("IFDBAL"),
        pl.when(pl.col("CUSTCODE").is_in(["77", "78", "95", "96"]))
          .then(pl.lit(None, dtype=pl.Float64)).otherwise(pl.col("CURBAL"))
          .alias("CFDBAL"),
    ])
    .select(["IND", "CURCODE", "CURBAL", "IFDBAL", "CFDBAL"])
)

# PROC SUMMARY DATA=FD NWAY; BY IND CURCODE; VAR CURBAL IFDBAL CFDBAL; OUTPUT OUT=FD SUM=;
fd_summary = (
    fd_df
    .group_by(["IND", "CURCODE"])
    .agg([
        pl.len().alias("_FREQ_"),
        pl.col("CURBAL").sum(),
        pl.col("IFDBAL").sum(),
        pl.col("CFDBAL").sum(),
    ])
    .sort(["IND", "CURCODE"])
)

# =============================================================================
# DATA CURR  (SET DEPO.CURRENT; WHERE CURCODE NE 'MYR')
# =============================================================================
# _read_sas_via_parquet(CURR_PATH, REQUIRED_CURR_COLUMNS, "CURR")
_curr_raw = _read_sas_via_parquet(CURR_PATH, REQUIRED_CURR_COLUMNS, "CURR")

curr_raw = (
    _curr_raw
    .with_columns(
        pl.col("CUSTCODE")
          .cast(pl.Float64).cast(pl.Int64).cast(pl.Utf8)
          .str.strip_chars()
    )
    .filter(pl.col("CURCODE") != "MYR")
    .filter(pl.col("ENTITY_CD").fill_null("").str.strip_chars() != "PIBB")   # PBB only
    .select(["CUSTCODE", "CURCODE", "CURBAL"])
)

curr_df = (
    curr_raw
    .with_columns([
        pl.when(pl.col("CUSTCODE").is_in(["77", "78", "95", "96"]))
          .then(pl.lit("C")).otherwise(pl.lit("D"))
          .alias("IND"),
        pl.when(pl.col("CUSTCODE").is_in(["77", "78", "95", "96"]))
          .then(pl.col("CURBAL")).otherwise(pl.lit(None, dtype=pl.Float64))
          .alias("ICABAL"),
        pl.when(pl.col("CUSTCODE").is_in(["77", "78", "95", "96"]))
          .then(pl.lit(None, dtype=pl.Float64)).otherwise(pl.col("CURBAL"))
          .alias("CCABAL"),
    ])
    .select(["IND", "CURCODE", "CURBAL", "ICABAL", "CCABAL"])
)

# PROC SUMMARY DATA=CURR NWAY; BY IND CURCODE; VAR CURBAL ICABAL CCABAL; OUTPUT OUT=CURR SUM=;
curr_summary = (
    curr_df
    .group_by(["IND", "CURCODE"])
    .agg([
        pl.len().alias("_FREQ_"),
        pl.col("CURBAL").sum(),
        pl.col("ICABAL").sum(),
        pl.col("CCABAL").sum(),
    ])
    .sort(["IND", "CURCODE"])
)

curr_summary.write_parquet(OUTPUT_DIR / "CURR.parquet")
curr_summary.write_csv(OUTPUT_DIR / "CURR.csv")

# =============================================================================
# DATA LOAN  (SET LOAN.LNNOTE; WHERE CURCODE NE 'MYR')
# =============================================================================
# _read_sas_via_parquet(LN_NOTE_PATH, REQUIRED_LN_COLUMNS, "LN_NOTE")
_loan_raw = _read_sas_via_parquet(LN_NOTE_PATH, REQUIRED_LN_COLUMNS, "LN_NOTE")

loan_raw = (
    _loan_raw
    .with_columns(
        pl.col("CUSTCODE")
          .cast(pl.Float64).cast(pl.Int64).cast(pl.Utf8)
          .str.strip_chars()
    )
    .filter(pl.col("CURCODE") != "MYR")
    .filter(pl.col("ENTITY_CD").fill_null("").str.strip_chars() != "PIBB")   # PBB only
    .select(["CUSTCODE", "CURCODE", "CURBAL"])
)

loan_df = (
    loan_raw
    .with_columns([
        pl.when(pl.col("CUSTCODE").is_in(["77", "78", "95", "96"]))
          .then(pl.lit("E")).otherwise(pl.lit("F"))
          .alias("IND"),
        pl.when(pl.col("CUSTCODE").is_in(["77", "78", "95", "96"]))
          .then(pl.col("CURBAL")).otherwise(pl.lit(None, dtype=pl.Float64))
          .alias("ILNBAL"),
        pl.when(pl.col("CUSTCODE").is_in(["77", "78", "95", "96"]))
          .then(pl.lit(None, dtype=pl.Float64)).otherwise(pl.col("CURBAL"))
          .alias("CLNBAL"),
    ])
    .select(["IND", "CURCODE", "CURBAL", "ILNBAL", "CLNBAL"])
)

# PROC SUMMARY DATA=LOAN NWAY; BY IND CURCODE; VAR CURBAL ILNBAL CLNBAL; OUTPUT OUT=LOAN SUM=;
loan_summary = (
    loan_df
    .group_by(["IND", "CURCODE"])
    .agg([
        pl.len().alias("_FREQ_"),
        pl.col("CURBAL").sum(),
        pl.col("ILNBAL").sum(),
        pl.col("CLNBAL").sum(),
    ])
    .sort(["IND", "CURCODE"])
)

# =============================================================================
# DATA FCY  (SET FD CURR LOAN; BY IND; FILE OutstandingFCY;)
# Produces the detailed section of OutstandingFCY.txt
# =============================================================================
# Combine all three summary datasets (diagonal concat fills missing cols with null)
fcy_combined = pl.concat(
    [fd_summary, curr_summary, loan_summary],
    how="diagonal_relaxed"
).sort(["IND", "CURCODE"])

DLM = "\t"   # tab spacing delimiter
# DLM = "\x05"   # '05'X    - # EBCDIC-style delimiter
# DLM = "|"                   # Standard report delimiter

# IND group ordering matches SAS SET order: A B C D E F
_IND_HEADERS = {
    "A": "INDIVIDUAL - FCY FIXED DEPOSIT",
    "B": "NON INDIVIDUAL - FCY FIXED DEPOSIT",
    "C": "INDIVIDUAL - FCY CURRENT",
    "D": "NON INDIVIDUAL - FCY CURRENT",
    "E": "INDIVIDUAL - FCY LOAN",
    "F": "NON INDIVIDUAL - FCY LOAN",
}

out_txt = OUTPUT_DIR / f"OutstandingFCY_{REPTDATE:%d%m%Y}.xls"

with open(out_txt, "w", encoding="utf-8") as f:

    # _N_ = 1 block  (first record written to FILE OutstandingFCY)
    f.write(f"REPORT ID : EIBDOFCY\n")
    f.write(f"PUBLIC BANK BERHAD\n")
    f.write(f"OUTSTANDING FCY LOAN AND DEPOSITS AS AT {RDATE}\n")
    f.write("\n")

    prev_ind = None
    nobs     = 0

    csv_rows = []       # For csv creation

    for row in fcy_combined.iter_rows(named=True):
        ind = row["IND"]

        # FIRST.IND block
        if ind != prev_ind:
            nobs     = 0
            prev_ind = ind

            if ind == "A":
                # PUT @1  'INDIVIDUAL - FCY FIXED DEPOSIT';
                f.write(f"{_IND_HEADERS[ind]}\n")
            else:
                # PUT @1// '<header>';  (two blank lines before header)
                f.write(f"\n\n{_IND_HEADERS[ind]}\n")

            # PUT @01/ 'OBS' DLM+(-1) 'CURCODE' DLM+(-1) 'FREQ' DLM+(-1) 'CURRENT BALANCE' DLM+(-1);
            # The / before OBS produces one blank line (moves to next line)
            f.write("\n")
            f.write(f"OBS{DLM}CURCODE{DLM}FREQ{DLM}CURRENT BALANCE{DLM}\n")

        nobs += 1
        freq   = row.get("_FREQ_") or 0
        curbal = row.get("CURBAL") or 0.0

        # For csv creation
        csv_rows.append({
            "NOBS"            : nobs,
            "IND"             : ind,
            "CURCODE"         : row["CURCODE"],
            "FREQ"            : freq,
            "CURRENT_BALANCE" : curbal,
        })

        # PUT @01 NOBS 3. DLM+(-1) CURCODE $3. DLM+(-1) _FREQ_ 10. DLM+(-1) CURBAL COMMA20.2;
        f.write(
            f"{nobs:3d}{DLM}"
            f"{str(row['CURCODE']):3s}{DLM}"
            f"{freq:10d}{DLM}"
            f"{curbal:>20,.2f}\n"
        )

# For csv creation
pd.DataFrame(csv_rows).to_csv(OUTPUT_DIR / "OutstandingFCY.csv", index=False)

fcy_combined.write_parquet(OUTPUT_DIR / "FCY.parquet")
fcy_combined.write_csv(OUTPUT_DIR / "FCY.csv")

# =============================================================================
# PROC SUMMARY DATA=FCY NWAY; BY CURCODE;
# VAR IFDBAL CFDBAL ICABAL CCABAL ILNBAL CLNBAL CURBAL; OUTPUT OUT=FCY SUM=;
# =============================================================================
fcy_currency_summary = (
    fcy_combined
    .group_by("CURCODE")
    .agg([
        pl.col("IFDBAL").sum(),
        pl.col("CFDBAL").sum(),
        pl.col("ICABAL").sum(),
        pl.col("CCABAL").sum(),
        pl.col("ILNBAL").sum(),
        pl.col("CLNBAL").sum(),
        pl.col("CURBAL").sum(),
    ])
    .sort("CURCODE")
)

fcy_currency_summary.write_parquet(OUTPUT_DIR / "FCY_summary.parquet")
fcy_currency_summary.write_csv(OUTPUT_DIR / "FCY_summary.csv")

# =============================================================================
# DATA _NULL_  (SET FCY END=LAST; FILE OutstandingFCY MOD;)
# Appends the summary section to OutstandingFCY.txt
# =============================================================================
totifd = 0.0
totcfd = 0.0
totica = 0.0
totcca = 0.0
totiln = 0.0
totcln = 0.0

with open(out_txt, "a", encoding="utf-8") as f:

    n = 0

    for row in fcy_currency_summary.iter_rows(named=True):
        n += 1

        if n == 1:
            # PUT @1 / / "SUMMARY OF OUTSTANDING FCY LOAN AND DEPOSITS"
            #        / / 'NOBS' DLM+(-1) ... ;
            # Two '/' before the heading = two blank lines before it
            f.write("\n\n")
            f.write("SUMMARY OF OUTSTANDING FCY LOAN AND DEPOSITS\n")
            f.write("\n")
            f.write(
                f"NOBS{DLM}CURCODE{DLM}"
                f"FCYFD-INDIV{DLM}FCYFD-CORP{DLM}"
                f"FCYCA-INDIV{DLM}FCYCA-CORP{DLM}"
                f"FCYLN-INDIV{DLM}FCYLN-CORP\n"
            )

        ifdbal = row.get("IFDBAL") or 0.0
        cfdbal = row.get("CFDBAL") or 0.0
        icabal = row.get("ICABAL") or 0.0
        ccabal = row.get("CCABAL") or 0.0
        ilnbal = row.get("ILNBAL") or 0.0
        clnbal = row.get("CLNBAL") or 0.0

        # PUT @1 _N_ 3. DLM+(-1) CURCODE $3. DLM+(-1) IFDBAL COMMA20.2 DLM+(-1) ...
        f.write(
            f"{n:3d}{DLM}"
            f"{str(row['CURCODE']):3s}{DLM}"
            f"{ifdbal:>20,.2f}{DLM}"
            f"{cfdbal:>20,.2f}{DLM}"
            f"{icabal:>20,.2f}{DLM}"
            f"{ccabal:>20,.2f}{DLM}"
            f"{ilnbal:>20,.2f}{DLM}"
            f"{clnbal:>20,.2f}\n"
        )

        totifd += ifdbal
        totcfd += cfdbal
        totica += icabal
        totcca += ccabal
        totiln += ilnbal
        totcln += clnbal

    # IF LAST THEN PUT ...  (grand totals line)
    f.write(
        f"   {DLM}"
        f"TOTAL{DLM}"
        f"{totifd:>20,.2f}{DLM}"
        f"{totcfd:>20,.2f}{DLM}"
        f"{totica:>20,.2f}{DLM}"
        f"{totcca:>20,.2f}{DLM}"
        f"{totiln:>20,.2f}{DLM}"
        f"{totcln:>20,.2f}\n"
    )

# =============================================================================
# SFTP HELPERS
# =============================================================================
def get_sftp_info(host_desc: str):
    """Read one SFTP configuration row from ctl_dwh_sftp_info.sas7bdat."""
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


def sftp_upload_to_drr(local_path: Path, remote_name: str) -> None:
    """
    Upload the report to DRR. Equivalent of the JCL RUNSFTP step:
        //RUNSFTP  EXEC COZBATCH
        //CMD.SYSUT1 DD DISP=SHR,DSN=OPER.PBB.PARMLIB(DRR#SFTP)
        lzopts servercp=$servercp,notrim,overflow=trunc,mode=text
        lzopts linerule=$lr
        cd TD/INTERBANK/CFTWG
        put //SAP.PBB.EIBDOFCY.DAILY  OutstandingFCY_%ODD.%OMM.%OYYYY..xls
        EOB
    """
    sftp_id, sftp_pw, host_ip, host_key = get_sftp_info(DRR_HOST_DESC)

    ssh = paramiko.SSHClient()
    # HOST_KEY is available but its stored format is not confirmed;
    # AutoAddPolicy is used until strict host-key pinning is agreed with infra.
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    print(f"  Connecting to DRR host {host_ip} as {sftp_id} ...")
    ssh.connect(hostname=host_ip, username=sftp_id, password=sftp_pw)
    try:
        sftp = ssh.open_sftp()
        try:
            try:
                sftp.chdir(DRR_REMOTE_DIR)
            except IOError:
                sys.exit(f"Aborting: Remote DRR folder '{DRR_REMOTE_DIR}' not found")
            print(f"  SFTP upload: {local_path.name} -> {DRR_REMOTE_DIR}/{remote_name}")
            sftp.put(str(local_path), remote_name)
        finally:
            sftp.close()
    finally:
        ssh.close()
    print("  DRR upload complete.")


# =============================================================================
# FTP TO SAS DATAWAREHOUSE  (commented out in the original JCL)
# =============================================================================
# //*%OPC SCAN
# //*%OPC SETVAR TODD=(ODD - 61CD)
# //*%OPC SETVAR TOMM=(OMM - 61CD)
# //*%OPC SETVAR TOYYYY=(OYYYY - 61CD)
# //*RUNSFTP  EXEC COZBATCH
# //*CMD.SYSUT1 DD DISP=SHR,DSN=OPER.PBB.PARMLIB(CSASSFTP)
# //*lzopts servercp=$servercp,notrim,overflow=trunc,mode=text
# //*lzopts linerule=$lr
# //*cd TextFile/TD/PBB/CFTWG
# //*put //SAP.PBB.EIBDOFCY.DAILY  OutstandingFCY_%ODD.%OMM.%OYYYY..xls
# //*- rm OutstandingFCY_%TODD.%TOMM.%TOYYYY..xls

# =============================================================================
# SFTP REPORT TO DATA REPORT REPOSITORY SYSTEM (DRR)
# Remote name = OutstandingFCY_%ODD.%OMM.%OYYYY..xls  ->  OutstandingFCY_DDMMYYYY.xls
# (date from the DP batch control file, same as the local file name)
# =============================================================================
print("\nUploading report to DRR via SFTP...")
sftp_upload_to_drr(out_txt, f"OutstandingFCY_{REPTDATE:%d%m%Y}.xls")

print(f"\n EIBDOFCY completed - report date {RDATE}, output: {out_txt} \n")

# with open(out_txt, "rb") as f:
#     content = f.read(1000)
#     print(content)
