#!/usr/bin/env python3
"""
Program : EIIBNW01.py
Purpose : PIBB Weekly BNM Loan Movement Report (ESMR 2020-4052)
          Same criteria as EIIBNM01 except ICA and IBTRAD disburse/repay
          amounts. Produces disbursement / repayment / outstanding-balance
          summaries by product category, sector, and SME classification
          for loans, and bankers-trade (IBTRAD) facilities.

OD & LN are seperated by ACCTYPE, where;
    If ACCTYPE = LN, then LN. If ACCTYPE = OD, then OD
"""

import atexit
import gc
import sys
import tempfile
from datetime import datetime, date as _date_cls, timedelta
from pathlib import Path
from typing import Optional

import duckdb
import pandas as pd
import paramiko
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

# Only FISSTYPE/FISSGROUP have explicit PUT(SECTORCD, $fmt.) calls in this
# program body -- per the dependency-import rule, only these two are
# imported live from PBBLNFMT.
from PBBLNFMT import format_fisstype, format_fissgroup

# ============================================================================
# CONTROL FILES (batch dates + SFTP info) -- no GET_BATCH_DATE / EDW_TRANSFORMATION
# ============================================================================
BATCH_DATE_CTL_FILE = Path("/sasdata/dwh/control/ctl_dwh_batch_dttm.sas7bdat")
SFTP_CONTROL_FILE   = Path("/sasdata/dwh/control/ctl_dwh_sftp_info.sas7bdat")


def get_batch_date_dwh(source_system_cd: str) -> str:
    """Return BATCH_DTTM ("YYYY-MM-DD HH:MM:SS") for SOURCE_SYSTEM_CD from the DWH control file."""
    if not BATCH_DATE_CTL_FILE.exists():
        raise FileNotFoundError(f"Batch date control file not found: {BATCH_DATE_CTL_FILE}")

    ctl = pd.read_sas(BATCH_DATE_CTL_FILE, format="sas7bdat", encoding="utf-8")
    ctl.columns = [str(c).upper().strip() for c in ctl.columns]

    rows = ctl.loc[ctl["SOURCE_SYSTEM_CD"].astype(str).str.strip() == source_system_cd]
    if rows.empty:
        raise RuntimeError(f"SOURCE_SYSTEM_CD '{source_system_cd}' not found in {BATCH_DATE_CTL_FILE}")

    batch_dttm = pd.to_datetime(rows.iloc[0]["BATCH_DTTM"])
    return batch_dttm.strftime("%Y-%m-%d %H:%M:%S")


def get_sftp_info(host_desc: str):
    """Read one SFTP configuration row from the DWH SFTP control file."""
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

    empty_values = [n for n, v in (("SFTP_ID", sftp_id), ("SFTP_PW", sftp_pw), ("HOST_IP", host_ip)) if not v]
    if empty_values:
        raise RuntimeError(f"SFTP row for '{host_desc}' has blank values: {', '.join(empty_values)}")

    return sftp_id, sftp_pw, host_ip, host_key


# ============================================================================
# STEP 1: REPORT DATE + WEEK DERIVATION (batch control, SOURCE_SYSTEM_CD = LN)
# ============================================================================
print("Step 1: Deriving report date and week parameters...")

SOURCE_SYSTEM = 'LN'

batch_date_str = get_batch_date_dwh(SOURCE_SYSTEM)
_reptdate_dt = datetime.strptime(batch_date_str, "%Y-%m-%d %H:%M:%S")
_reptdate = _reptdate_dt.date()                     # equivalent of LOAN.REPTDATE

_day = _reptdate.day
if _day == 8:
    SDD, NOWK, NOWK1, NOWK2, NOWK3 = 1, '1', '2', '3', '4'
elif _day == 15:
    SDD, NOWK, NOWK1, NOWK2, NOWK3 = 9, '2', '3', '4', '1'
elif _day == 22:
    SDD, NOWK, NOWK1, NOWK2, NOWK3 = 16, '3', '4', '1', '2'
else:
    SDD, NOWK, NOWK1, NOWK2, NOWK3 = 23, '4', '1', '2', '3'

_mm = _reptdate.month
if NOWK == '1':
    _mm1 = _mm - 1
    if _mm1 == 0:
        _mm1 = 12
else:
    _mm1 = _mm

_mm2 = _mm - 1
if _mm2 == 0:
    _mm2 = 12

REPTMON  = f"{_mm:02d}"
REPTMON1 = f"{_mm1:02d}"
REPTMON2 = f"{_mm2:02d}"
REPTYEAR = f"{_reptdate.year % 100:02d}"           # 2-digit year, used in IBTRAD file names
REPTYEAR1 = f"{(_reptdate.year - 1) % 100:02d}" if (NOWK == '1' and _mm == 1) else REPTYEAR
REPTDAY  = f"{_reptdate.day:02d}"
IDEPOSIT_DAY = f"{(_reptdate - timedelta(days=1)).day:02d}"      # MNITB(-1) = previous generation
RDATE    = _reptdate.strftime("%d/%m/%y")          # DDMMYY8.
FILDATE  = _reptdate.strftime("%d/%m/%Y")          # DDMMYY10.
_sdate   = _date_cls(_reptdate.year, _mm, SDD)
SDATE    = _sdate.strftime("%d/%m/%y")             # DDMMYY8.

print(f"  REPTDATE : {RDATE}   NOWK={NOWK} NOWK1={NOWK1} NOWK2={NOWK2} NOWK3={NOWK3}")
print(f"  REPTMON  : {REPTMON}  REPTMON1={REPTMON1}  REPTMON2={REPTMON2}")
print(f"  SDATE    : {SDATE}")

# ============================================================================
# PATH CONFIGURATION
# ============================================================================
# Production Path
BNM_DIR         = Path("/dwh/dwh_m/tempsource/ln")          # DD BNM      -> SAP.PIBB.SASDATA
BTBNM_DIR       = Path("/exdwh/host/ibtrade/bt_sasdata")    # DD BTBNM    -> SAP.IBT.SASDATA
DISPAY_DIR      = Path("/exdwh/host/ln/idispay_wk")         # DD DISPAY   -> SAP.PIBB.DISPAY.WK
LOAN_DIR        = Path("/sas/ln/dwh/enrichment")            # DD LOAN     -> SAP.PIBB.MNILN(0)
IDEPOSIT_DIR    = Path("/sas/deposit/dwh/integration")      # DD IDEPOSIT -> SAP.PIBB.MNITB(-1)
ISASD_DIR       = Path("/exdwh/host/ln/store_sasdata")      # DD ISASD    -> SAP.PIBB.STORE.SASDATA

OUTPUT_DIR      = Path("/host_pq/mis/output/report/EIIBNW01")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Temporary Parquet area -- created for this run only, removed at the end
# (and by atexit if the program fails part-way).  None = system temp.
TEMP_DIR   = None
_TEMP_ROOT = tempfile.TemporaryDirectory(prefix="EIIBNW01_", dir=TEMP_DIR)
CACHE_DIR  = Path(_TEMP_ROOT.name)
atexit.register(_TEMP_ROOT.cleanup)

BNM_LOAN_CUR_SAS = BNM_DIR      / f"loan{REPTMON}{NOWK}.sas7bdat"                   # 1. BNM.LOAN&REPTMON&NOWK          (Filter by ENTITY_CD = 'PIBB')
BNM_LOAN_PRV_SAS = BNM_DIR      / f"loan{REPTMON1}{NOWK3}.sas7bdat"                 # 2. BNM.LOAN&REPTMON1&NOWK3        (Filter by ENTITY_CD = 'PIBB')
BNM_LNWOF_SAS    = BNM_DIR      / f"lnwof{REPTMON}{NOWK}.sas7bdat"                  # 3. BNM.LNWOF&REPTMON&NOWK         (Filter by ENTITY_CD = 'PIBB')
BNM_LNWOD_SAS    = BNM_DIR      / f"lnwod{REPTMON}{NOWK}.sas7bdat"                  # 4. BNM.LNWOD&REPTMON&NOWK         (Filter by ENTITY_CD = 'PIBB')
BTBNM_CUR_SAS    = BTBNM_DIR    / f"ibtrad{REPTMON}{NOWK}{REPTYEAR}.sas7bdat"       # 5. BTBNM.IBTRAD&REPTMON&NOWK
BTBNM_PRV_SAS    = BTBNM_DIR    / f"ibtrad{REPTMON1}{NOWK3}{REPTYEAR1}.sas7bdat"    # 6. BTBNM.IBTRAD&REPTMON1&NOWK3
DISPAY_SAS       = DISPAY_DIR   / f"idispaymth{REPTMON}.sas7bdat"                   # 7. DISPAY.IDISPAYMTH&REPTMON
LOAN_LNCOMM_SAS  = LOAN_DIR     / f"enrh_ln_comm_d{REPTDAY}.sas7bdat"               # 8. LOAN.LNCOMM                    (Filter by ENTITY_CD = 'PIBB')
IDEPOSIT_CUR_SAS = IDEPOSIT_DIR / f"intg_dp_acct_current_d{IDEPOSIT_DAY}.sas7bdat"  # 9. IDEPOSIT.CURRENT (MNITB(-1))   (Filter by ENTITY_CD = 'PIBB')
ISASD_LOAN_SAS   = ISASD_DIR    / f"iloan{REPTMON}.sas7bdat"                        # 10. ISASD.LOAN&REPTMON

# # Testing Path
# BASE_DIR   = Path("/sas/python/virt_edw/Data_Warehouse/MIS/XMIS")
# STG_DIR    = Path("/stgsrcsys/host/uat/AII")

# INPUT_DIR  = BASE_DIR / "input" / "prod"
# CACHE_DIR  = BASE_DIR / "input" / "cache" / "EIIBNW01"      # parquet cache co-located with sources
# OUTPUT_DIR = BASE_DIR / "output" / "EIIBNW01"

# Library-equivalent subfolders (mirrors the JCL DD statements)
# ISASD_DIR    = STG_DIR / "EIIBNW01" / "ISASD"       # DD ISASD    -> SAP.PIBB.STORE.SASDATA
# BNM_DIR      = STG_DIR / "EIIBNW01" / "BNM"         # DD BNM      -> SAP.PIBB.SASDATA
# DISPAY_DIR   = STG_DIR / "EIIBNW01" / "DISPAY"      # DD DISPAY   -> SAP.PIBB.DISPAY.WK
# LOAN_DIR     = STG_DIR                              # DD LOAN     -> SAP.PIBB.MNILN(0)
# BTBNM_DIR    = INPUT_DIR / "btrade"                 # DD BTBNM    -> SAP.IBT.SASDATA         /dwh/ibtrade
# IDEPOSIT_DIR = INPUT_DIR / "deposit"                # DD IDEPOSIT -> SAP.PIBB.MNITB(-1)      /dwh/idp_ca

# for _d in (ISASD_DIR, BNM_DIR, BTBNM_DIR, DISPAY_DIR, IDEPOSIT_DIR, LOAN_DIR, OUTPUT_DIR, CACHE_DIR):
#     _d.mkdir(parents=True, exist_ok=True)

OUTPUT_FILE   = OUTPUT_DIR / f"EIIBNW01_{REPTMON}{NOWK}{REPTYEAR}.txt"        # SAP.PIBB.EIIBNW01.TEXT (no date in SAS name -> none here)
REMOTE_FILE   = f"EIIBNM01_WK{NOWK}.TXT"           # remote name from the JCL SFTP step (no date)

# DRR (Data Report Repository) SFTP target, from the JCL SFTP step
DRR_HOST_DESC  = "Data Report Repository (DRR)"
DRR_REMOTE_DIR = "/FD-BNM REPORTING/PIBB/BNM RPTG/BNM RPTG_SUB"

ENTITY_CD_FILTER = "PIBB"

# ============================================================================
# MACRO-VARIABLE-EQUIVALENT PRODUCT LISTS
# ============================================================================
ODCORP = {50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 70, 71, 33}
ODFISS = {311, 312, 313, 314, 315, 316}   # unquoted numeric macro list -> leading zeros insignificant
FLCORP = {
    180, 181, 182, 183, 184, 185, 186, 187, 188, 189, 190, 191, 193,
    851, 852, 853, 854, 855, 856, 857, 858, 859, 860,
    900, 901, 902, 903, 904, 905, 906, 907, 908, 909, 910,
    914, 915, 919, 920, 925, 950, 951,
    680, 681, 682, 683, 684, 685, 686, 687, 688, 689, 690,
}
HLWOF = {423, 650, 651, 664}
REWOF = {425, 654, 655, 656, 657, 658, 659, 660, 661, 662, 663, 665, 666, 667, 421, 671}
STFLN = {102, 103, 104, 105, 106, 107, 108}

PRODESC_ORDER = {
    "HIRE PURCHASE": 1,
    "HOUSING LOANS": 2,
    "OD RETAIL": 3,
    "OTHERS CORPORATE": 4,
    "OTHERS RETAIL": 5,
    "PERSONAL LOANS": 6,
    "HOUSE FINANCING SOLD TO CAGAMAS": 7,
    "PURCHASE OF RESIDENTIAL PROPERTY": 8,
    "STAFF FINANCING": 9,
    "TOTAL COMMERCIAL RETAILS": 10,
    "COMMERCIAL RETAIL - IND": 11,
    "COMMERCIAL RETAIL - NON IND": 12,
    "BILLS RETAIL": 13,
    "BILLS CORPORATE": 14,
}

# ============================================================================
# INPUT FILE PATHS  (10 physical .sas7bdat inputs; filenames are deterministic
# from REPTMON/NOWK/REPTMON1/NOWK3 derived above)
# ============================================================================
# # Testing Files
# ISASD_LOAN_SAS   = ISASD_DIR    / f"loan07.sas7bdat"          # 1. ISASD.LOAN&REPTMON
# BNM_LOAN_CUR_SAS = BNM_DIR      / f"loan074.sas7bdat"         # 2. BNM.LOAN&REPTMON&NOWK
# BNM_LOAN_PRV_SAS = BNM_DIR      / f"loan073.sas7bdat"         # 3. BNM.LOAN&REPTMON1&NOWK3
# BNM_LNWOF_SAS    = BNM_DIR      / f"lnwof074.sas7bdat"        # 4. BNM.LNWOF&REPTMON&NOWK
# BNM_LNWOD_SAS    = BNM_DIR      / f"lnwod074.sas7bdat"        # 5. BNM.LNWOD&REPTMON&NOWK
# DISPAY_SAS       = DISPAY_DIR   / f"idispaymth07.sas7bdat"    # 6. DISPAY.IDISPAYMTH&REPTMON
# IDEPOSIT_CUR_SAS = IDEPOSIT_DIR / f"ica07426.sas7bdat"        # 7. IDEPOSIT.CURRENT (GDG -1, static logical name)
# LOAN_LNCOMM_SAS  = LOAN_DIR     / "PIBB_lncomm.sas7bdat"      # 8. LOAN.LNCOMM (static)
# BTBNM_CUR_SAS    = BTBNM_DIR    / f"ibtrad07426.sas7bdat"     # 9. BTBNM.IBTRAD&REPTMON&NOWK
# BTBNM_PRV_SAS    = BTBNM_DIR    / f"ibtrad07326.sas7bdat"     # 10. BTBNM.IBTRAD&REPTMON1&NOWK3

# ============================================================================
# TEMPORARY PARQUET HELPERS  (convert once per run, read via parquet, drop at end)
# ============================================================================
CHUNK_ROWS = 500_000
PAGE_SIZE  = 60

# (sas_path, entity_filter) -> temp parquet path. Guarantees one conversion per input per run.
_PQ_REGISTRY: dict = {}


def sas_to_parquet(sas_path: Path, cache_path: Path, tag: str) -> None:
    """Stream a .sas7bdat into Parquet using a schema-locked chunked writer.
       Always creates a Parquet file -- even if the SAS dataset is empty.
    """
    print(f"  [{tag}] Converting {sas_path.name} -> {cache_path.name} ...")
    writer = None
    schema = None
    total = 0

    reader = pd.read_sas(sas_path, encoding="latin1", chunksize=CHUNK_ROWS)
    try:
        for chunk in reader:
            # Force text columns to string so an all-null first chunk doesn't lock a null type
            for col in chunk.columns[chunk.dtypes == object]:
                chunk[col] = chunk[col].astype("string")
            table = pa.Table.from_pandas(chunk, preserve_index=False)

            if writer is None:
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
                            print(f"  [{tag}] WARNING: cannot cast '{field.name}': {e} -> nulls")
                            col = pa.nulls(len(col), type=field.type)
                    cast_arrays.append(col)
                table = pa.Table.from_arrays(cast_arrays, schema=schema)

            writer.write_table(table)
            total += len(chunk)
            del chunk, table
            gc.collect()
    finally:
        if writer is not None:
            writer.close()

    if writer is None:
        # No data at all -- still write a Parquet file carrying the column definitions
        df_empty = pd.read_sas(sas_path, encoding="latin1")
        for col in df_empty.columns[df_empty.dtypes == object]:
            df_empty[col] = df_empty[col].astype("string")
        pq.write_table(pa.Table.from_pandas(df_empty, preserve_index=False),
                       cache_path, compression="snappy")

    print(f"  [{tag}] Done -- {total:,} rows converted.")


def ensure_cached(sas_path: Path, tag: str, entity_filter: bool = False) -> Path:
    """Convert a .sas7bdat to a temporary Parquet file once per run and return its path.

    entity_filter=True keeps only ENTITY_CD = 'PIBB' rows in the Parquet file.
    """
    key = (str(sas_path), entity_filter)
    if key in _PQ_REGISTRY:
        print(f"  [{tag}] Already converted this run -- reusing temporary Parquet.")
        return _PQ_REGISTRY[key]

    if not sas_path.exists():
        raise FileNotFoundError(f"[{tag}] Input file not found: {sas_path}")

    pq_path = CACHE_DIR / f"{sas_path.stem}.parquet"

    if entity_filter:
        raw_path = CACHE_DIR / f"{sas_path.stem}_raw.parquet"
        sas_to_parquet(sas_path, raw_path, tag)
        con = duckdb.connect(database=":memory:")
        try:
            con.execute(f"""
                COPY (
                    SELECT * FROM read_parquet('{raw_path.as_posix()}')
                    WHERE TRIM(COALESCE(CAST(ENTITY_CD AS VARCHAR), '')) = '{ENTITY_CD_FILTER}'
                ) TO '{pq_path.as_posix()}' (FORMAT PARQUET, COMPRESSION SNAPPY)
            """)
            kept = con.execute(
                f"SELECT COUNT(*) FROM read_parquet('{pq_path.as_posix()}')"
            ).fetchone()[0]
        finally:
            con.close()
        raw_path.unlink()
        print(f"  [{tag}] ENTITY_CD = '{ENTITY_CD_FILTER}' filter kept {kept:,} rows.")
    else:
        sas_to_parquet(sas_path, pq_path, tag)

    _PQ_REGISTRY[key] = pq_path
    return pq_path


# ============================================================================
# SAS-FIDELITY HELPERS
# ============================================================================
_SME_CODES  = {"41", "42", "43", "44", "46", "47", "48", "49", "51", "52", "53", "54"}
_FBE_CODES  = {"87", "88", "89"}
_DNBFI_VALS = {"1", "2", "3"}


def _code_str(v) -> str:
    """CUSTCD / DNBFISME as a comparable string: 41.0 -> '41', missing -> ''."""
    if v is None or (not isinstance(v, str) and pd.isna(v)):
        return ""
    if isinstance(v, str):
        return v.strip()
    f = float(v)
    return str(int(f)) if f.is_integer() else str(f)


def _codes(s: pd.Series) -> pd.Series:
    return s.map(_code_str)


def _code_pl(df: pl.DataFrame, col: str) -> pl.Expr:
    """Polars version of _code_str (numeric -> Int64 -> Utf8, text -> stripped)."""
    if df.schema[col].is_numeric():
        return pl.col(col).cast(pl.Int64, strict=False).cast(pl.Utf8).fill_null("")
    return pl.col(col).cast(pl.Utf8).str.strip_chars().fill_null("")


def pl_join(left: pl.DataFrame, right: pl.DataFrame, on, how: str, **kwargs) -> pl.DataFrame:
    """Polars join where NULL keys match each other (SAS MERGE matches missing to missing)."""
    try:
        return left.join(right, on=on, how=how, nulls_equal=True, **kwargs)
    except TypeError:                       # Polars < 1.24
        return left.join(right, on=on, how=how, join_nulls=True, **kwargs)


def _ssum(col: str) -> pl.Expr:
    """PROC SUMMARY SUM=: missing (not 0) when every value in the group is missing."""
    return (pl.when(pl.col(col).count() > 0).then(pl.col(col).sum()).otherwise(None)).alias(col)


def _present(df: pl.DataFrame, cols: list) -> pl.Expr:
    """True where every CLASS column is non-missing (PROC SUMMARY/TABULATE without MISSING drops the rest)."""
    expr = pl.lit(True)
    for c in cols:
        if df.schema[c] == pl.Utf8:
            expr = expr & pl.col(c).is_not_null() & (pl.col(c).str.strip_chars() != "")
        else:
            expr = expr & pl.col(c).is_not_null()
    return expr


def sas_merge(left: pl.DataFrame, right: pl.DataFrame, by: list) -> pl.DataFrame:
    """SAS `MERGE left right; BY by;` including many-to-many BY groups.

    Emulates the program data vector: rows are paired by position inside a BY group,
    the shorter side keeps its last values, later-dataset values overwrite earlier ones
    (even when missing), and everything is reset to missing at each new BY group.
    Adds __A / __B (IN= flags: 1 when that input has the BY group).
    """
    left = left.with_columns([pl.col(c).cast(right.schema[c], strict=False)
                              for c in left.columns if c in right.columns])
    all_cols = list(left.columns) + [c for c in right.columns if c not in left.columns]
    schema = {c: (right.schema[c] if c in right.columns else left.schema[c]) for c in all_cols}
    schema["__A"], schema["__B"] = pl.Int8, pl.Int8

    def _group(df: pl.DataFrame) -> dict:
        groups: dict = {}
        for row in df.iter_rows(named=True):
            groups.setdefault(tuple(row[k] for k in by), []).append(row)
        return groups

    lg, rg = _group(left), _group(right)
    out = []
    for key in sorted(lg.keys() | rg.keys(), key=lambda k: tuple((v is not None, v) for v in k)):
        lrows, rrows = lg.get(key, []), rg.get(key, [])
        pdv = dict.fromkeys(all_cols)
        for i in range(max(len(lrows), len(rrows))):
            if i < len(lrows):
                pdv.update(lrows[i])
            if i < len(rrows):
                pdv.update(rrows[i])
            out.append({**pdv, "__A": int(bool(lrows)), "__B": int(bool(rrows))})
    return pl.DataFrame(out, schema=schema)


def _sme_splits(df: pl.DataFrame):
    """Return (sme, dbe, dnbfi, fbe) subsets using the SAS CUSTCD / DNBFISME IN-lists."""
    cols = [c for c in ("CUSTCD", "DNBFISME") if c in df.columns]
    pdf = df.select(cols).to_pandas()
    empty = pd.Series("", index=pdf.index, dtype=object)
    cust  = _codes(pdf["CUSTCD"])   if "CUSTCD"   in pdf.columns else empty
    dnbfi = _codes(pdf["DNBFISME"]) if "DNBFISME" in pdf.columns else empty
    masks = (
        cust.isin(_SME_CODES | _FBE_CODES) | dnbfi.isin(_DNBFI_VALS),
        cust.isin(_SME_CODES),
        dnbfi.isin(_DNBFI_VALS),
        cust.isin(_FBE_CODES),
    )
    return tuple(df.filter(pl.Series(m.to_numpy())) for m in masks)


# ============================================================================
# STEP 2: CONVERT ALL INPUTS TO TEMPORARY PARQUET (once each)
# ============================================================================
print("\nStep 2: Converting SAS inputs to temporary Parquet...")

ISASD_LOAN_PQ   = ensure_cached(ISASD_LOAN_SAS,   "ISASD_LOAN")
BNM_LOAN_CUR_PQ = ensure_cached(BNM_LOAN_CUR_SAS, "BNM_LOAN_CUR", entity_filter=True)
BNM_LOAN_PRV_PQ = ensure_cached(BNM_LOAN_PRV_SAS, "BNM_LOAN_PRV", entity_filter=True)
BNM_LNWOF_PQ    = ensure_cached(BNM_LNWOF_SAS,    "BNM_LNWOF",    entity_filter=True)
BNM_LNWOD_PQ    = ensure_cached(BNM_LNWOD_SAS,    "BNM_LNWOD",    entity_filter=True)
DISPAY_PQ       = ensure_cached(DISPAY_SAS,       "DISPAY")
LOAN_LNCOMM_PQ  = ensure_cached(LOAN_LNCOMM_SAS,  "LOAN_LNCOMM",  entity_filter=True)
BTBNM_CUR_PQ    = ensure_cached(BTBNM_CUR_SAS,    "BTBNM_CUR")

# Only read by the NOWK <> 1 branches of %WKLY / %BTWKLY
IDEPOSIT_CUR_PQ = ensure_cached(IDEPOSIT_CUR_SAS, "IDEPOSIT_CUR", entity_filter=True) if NOWK != '1' else None
BTBNM_PRV_PQ    = ensure_cached(BTBNM_PRV_SAS,    "BTBNM_PRV")                        if NOWK != '1' else None

# Shared column set across all "LOAN family" datasets (ISASD.LOAN, BNM.LOAN,
# BNM.LNWOF, BNM.LNWOD) -- inferred from every variable referenced downstream
# in the ALM/ALMBT KEEP list and the multi-way MERGE.
LOAN_FAMILY_COLS = [
    "ACCTNO", "NOTENO", "FISSPURP", "PRODUCT", "NOTETERM", "EARNTERM",
    "BALANCE", "PAIDIND", "APPRDATE", "APPRLIM2", "PRODCD", "CUSTCD",
    "AMTIND", "SECTORCD", "ACCTYPE", "BRANCH", "BAL_AFT_EIR", "DNBFISME",
    "COMMNO", "EIR_ADJ", "CJFEE", "RLEASAMT",
]


def _select_loan_family(alias: str) -> str:
    return ", ".join(f"{alias}.{c} AS {c}" for c in LOAN_FAMILY_COLS)


# ============================================================================
# STEP 3: LOANDM = DLOAN records NOT present in MLOAN (SAS: IF A AND NOT B)
#   DATA LOANDM; MERGE DLOAN(IN=A) MLOAN(IN=B); BY ACCTNO NOTENO; IF A AND NOT B;
# ============================================================================
print("\nStep 3: Building LOANDM (deletion-detection anti-join)...")

# 1. Read the actual schema of ISASD_LOAN (the DLOAN file)
d_schema = pq.read_schema(ISASD_LOAN_PQ)
d_cols = set(d_schema.names)

# 2. Build the SELECT clause for the LOAN_FAMILY_COLS
#    If the column exists in DLOAN, select it from 'd'.
#    Otherwise, select NULL (with an appropriate type hint).
select_parts = []
for col in LOAN_FAMILY_COLS:
    if col in d_cols:
        select_parts.append(f'd."{col}" AS "{col}"')
    else:
        # For numeric columns, use NULL::DOUBLE; for strings, NULL::VARCHAR.
        # Here, use NULL (DuckDB infers type from context), but explicit is safer.
        # Will check the type from the master list or just use NULL::DOUBLE for numeric.
        # Since the exact type is unknown, plain NULL works in DuckDB for COALESCE later.
        select_parts.append(f'NULL AS "{col}"')

select_clause = ", ".join(select_parts)

# 3. Execute the anti-join
con = duckdb.connect(database=":memory:")

loandm = con.execute(f"""
    SELECT {select_clause}
    FROM read_parquet('{ISASD_LOAN_PQ}') d
    LEFT JOIN read_parquet('{BNM_LOAN_CUR_PQ}') m
        ON d.ACCTNO = m.ACCTNO AND d.NOTENO IS NOT DISTINCT FROM m.NOTENO
    WHERE m.ACCTNO IS NULL
""").pl()

con.close()
print(f"  LOANDM rows: {len(loandm):,}")

# ============================================================================
# STEP 4: loan_merged  (DATA LOAN&REPTMON&NOWK; MERGE LOANDM PREV MLOAN LNWOF LNWOD;)
# SAS last-dataset-wins semantics: for each BY group, the value from the
# LAST dataset that actually has a matching row wins. Implemented as a
# COALESCE chain ordered LNWOD -> LNWOF -> MLOAN -> PREV -> LOANDM (reverse
# of the MERGE statement order), which is exactly equivalent because a
# dataset's columns are all NULL for a BY group where it had no match.
# ============================================================================
print("\nStep 4: Building loan_merged (5-way last-dataset-wins merge)...")


def arrow_to_duckdb(pa_type) -> str:
    if pa.types.is_integer(pa_type):
        return "BIGINT"
    elif pa.types.is_floating(pa_type):
        return "DOUBLE"
    elif pa.types.is_string(pa_type):
        return "VARCHAR"
    elif pa.types.is_date(pa_type):
        return "DATE"
    elif pa.types.is_timestamp(pa_type):
        return "TIMESTAMP"
    else:
        return "VARCHAR"


def polars_to_duckdb(polars_dtype) -> str:
    if polars_dtype in (pl.Int64, pl.Int32):
        return "BIGINT"
    elif polars_dtype in (pl.Float64, pl.Float32):
        return "DOUBLE"
    elif polars_dtype == pl.Utf8:
        return "VARCHAR"
    elif polars_dtype == pl.Date:
        return "DATE"
    elif polars_dtype == pl.Datetime:
        return "TIMESTAMP"
    else:
        return "VARCHAR"

# Read schemas of all Parquet sources
mloan_schema = pq.read_schema(BNM_LOAN_CUR_PQ)
prev_schema  = pq.read_schema(BNM_LOAN_PRV_PQ)
lnwof_schema = pq.read_schema(BNM_LNWOF_PQ)
lnwod_schema = pq.read_schema(BNM_LNWOD_PQ)
loandm_schema = loandm.schema   # Polars DataFrame from Step 3

# Determine target type for each column (prefer mloan, then loandm, prev, lnwof, lnwod)
target_types = {}
for col in LOAN_FAMILY_COLS:
    if col in mloan_schema.names:
        target_types[col] = arrow_to_duckdb(mloan_schema.field(col).type)
    elif col in loandm_schema:
        target_types[col] = polars_to_duckdb(loandm_schema[col])
    elif col in prev_schema.names:
        target_types[col] = arrow_to_duckdb(prev_schema.field(col).type)
    elif col in lnwof_schema.names:
        target_types[col] = arrow_to_duckdb(lnwof_schema.field(col).type)
    elif col in lnwod_schema.names:
        target_types[col] = arrow_to_duckdb(lnwod_schema.field(col).type)
    else:
        target_types[col] = "VARCHAR"   # fallback

# Per column: the LAST dataset (in MERGE order) that has the BY group wins, even when its value is missing
_sources = [("lnwod", lnwod_schema), ("lnwof", lnwof_schema), ("mloan", mloan_schema), ("prev", prev_schema)]
case_parts = []
for c in LOAN_FAMILY_COLS:
    if c in ("ACCTNO", "NOTENO"):
        continue
    t = target_types[c]
    if c == "ACCTYPE" and not any(c in s.names for _, s in _sources):
        case_parts.append("CASE WHEN keys.ACCTNO BETWEEN 3000000000 AND 3999999999 THEN 'OD' ELSE 'LN' END AS ACCTYPE")
        continue
    whens = [f"WHEN {src}.ACCTNO IS NOT NULL THEN CAST({src}.{c} AS {t})"
             for src, s in _sources if c in s.names]
    if c in loandm_schema:
        whens.append(f"WHEN loandm.ACCTNO IS NOT NULL THEN CAST(loandm.{c} AS {t})")
    case_parts.append(f"CASE {' '.join(whens)} END AS {c}")

con = duckdb.connect(database=":memory:")
con.register("loandm", loandm.to_arrow())

loan_merged = con.execute(f"""
    WITH keys AS (
        SELECT ACCTNO, NOTENO FROM loandm
        UNION
        SELECT ACCTNO, NOTENO FROM read_parquet('{BNM_LOAN_PRV_PQ}')
        UNION
        SELECT ACCTNO, NOTENO FROM read_parquet('{BNM_LOAN_CUR_PQ}')
        UNION
        SELECT ACCTNO, NOTENO FROM read_parquet('{BNM_LNWOF_PQ}')
        UNION
        SELECT ACCTNO, NOTENO FROM read_parquet('{BNM_LNWOD_PQ}')
    )
    SELECT keys.ACCTNO, keys.NOTENO, {', '.join(case_parts)}
    FROM keys
    LEFT JOIN loandm                            loandm ON keys.ACCTNO = loandm.ACCTNO AND keys.NOTENO IS NOT DISTINCT FROM loandm.NOTENO
    LEFT JOIN read_parquet('{BNM_LOAN_PRV_PQ}') prev   ON keys.ACCTNO = prev.ACCTNO   AND keys.NOTENO IS NOT DISTINCT FROM prev.NOTENO
    LEFT JOIN read_parquet('{BNM_LOAN_CUR_PQ}') mloan  ON keys.ACCTNO = mloan.ACCTNO  AND keys.NOTENO IS NOT DISTINCT FROM mloan.NOTENO
    LEFT JOIN read_parquet('{BNM_LNWOF_PQ}')    lnwof  ON keys.ACCTNO = lnwof.ACCTNO  AND keys.NOTENO IS NOT DISTINCT FROM lnwof.NOTENO
    LEFT JOIN read_parquet('{BNM_LNWOD_PQ}')    lnwod  ON keys.ACCTNO = lnwod.ACCTNO  AND keys.NOTENO IS NOT DISTINCT FROM lnwod.NOTENO
""").pl()

con.close()
gc.collect()
print(f"  loan_merged rows: {len(loan_merged):,}")

# ============================================================================
# STEP 5: DISPAY (rounded, filtered)  +  PREVDISPAY (%WKLY macro)
# ============================================================================
print("\nStep 5: Building DISPAY (rounded) and PREVDISPAY...")

con = duckdb.connect(database=":memory:")

dispay_rounded = con.execute(f"""
    SELECT
        ACCTNO, NOTENO,
        ROUND(DISBURSE, 2) AS DISBURSE,
        ROUND(REPAID,   2) AS REPAID
    FROM read_parquet('{DISPAY_PQ}')
    WHERE DISBURSE > 0 OR REPAID > 0
""").pl()

if NOWK == '1':
    # %WKLY: week 1 has no prior-week MTD figures to net against -- SAS
    # forces an empty (OBS=0) structure-only dataset.
    prevdispay = pl.DataFrame(
        schema={"ACCTNO": pl.Int64, "PREDISBURSE": pl.Float64,
                "PREREPAID": pl.Float64, "NOTENO": pl.Float64}
    )
else:
    prevdispay = con.execute(f"""
        SELECT
            ACCTNO,
            MTD_DISBURSED_AMT AS PREDISBURSE,
            MTD_REPAID_AMT    AS PREREPAID,
            CAST(NULL AS DOUBLE) AS NOTENO
        FROM read_parquet('{IDEPOSIT_CUR_PQ}')
        WHERE MTD_DISBURSED_AMT > 0 OR MTD_REPAID_AMT > 0
    """).pl()

con.close()
print(f"  DISPAY(rounded) rows: {len(dispay_rounded):,}   PREVDISPAY rows: {len(prevdispay):,}")

# ============================================================================
# STEP 6: DISPAY final = MERGE PREVDISPAY LOAN&REPTMON&NOWK(IN=A) DISPAY(IN=B DROP=PRODCD)
#         BY ACCTNO NOTENO; IF A & B;
# PRODCD is dropped from DISPAY(rounded) before merge to avoid clobbering
# the loan_merged PRODCD (SAS DROP= dataset option).
# ============================================================================
print("\nStep 6: Building final DISPAY dataset (inner-joined on loan A & dispay B)...")

con = duckdb.connect(database=":memory:")
con.register("loan_merged", loan_merged.to_arrow())
con.register("dispay_rounded", dispay_rounded.to_arrow())
con.register("prevdispay", prevdispay.to_arrow())

dispay_final = con.execute("""
    SELECT
        a.ACCTNO, a.NOTENO,
        a.FISSPURP, a.PRODUCT, a.DNBFISME, a.PRODCD, a.CUSTCD, a.AMTIND,
        a.SECTORCD, a.BRANCH, a.ACCTYPE,
        b.DISBURSE, b.REPAID,
        p.PREDISBURSE, p.PREREPAID
    FROM loan_merged a
    INNER JOIN dispay_rounded b ON a.ACCTNO = b.ACCTNO AND a.NOTENO IS NOT DISTINCT FROM b.NOTENO
    LEFT JOIN prevdispay p      ON a.ACCTNO = p.ACCTNO AND a.NOTENO IS NOT DISTINCT FROM p.NOTENO
""").pl()

con.close()
gc.collect()
print(f"  DISPAY(final) rows: {len(dispay_final):,}")

# ============================================================================
# STEP 7: LNCOMM  &  raw current LOAN (sorted-equivalent, by ACCTNO/COMMNO)
#   PROC SORT DATA=LOAN.LNCOMM OUT=LNCOMM(KEEP=ACCTNO COMMNO CUSEDAMT); BY ACCTNO COMMNO;
#   PROC SORT DATA=BNM.LOAN&REPTMON&NOWK OUT=LOAN; BY ACCTNO COMMNO;
# NOTE: "LOAN" here re-reads the RAW BNM.LOAN&REPTMON&NOWK source (same
# physical file as MLOAN above), NOT the work dataset LOAN&REPTMON&NOWK
# built in Step 4 -- the explicit "BNM." libref makes this a re-read.
# ============================================================================
print("\nStep 7: Building LNCOMM and raw current LOAN (for ALM/ALMBT)...")

con = duckdb.connect(database=":memory:")

lncomm = con.execute(f"""
    SELECT ACCTNO, COMMNO, CUSEDAMT
    FROM read_parquet('{LOAN_LNCOMM_PQ}')
""").pl()

_cur_cols = set(pq.read_schema(BNM_LOAN_CUR_PQ).names)
_sel7 = [c for c in LOAN_FAMILY_COLS if c != "ACCTYPE"]
_sel7.append("ACCTYPE" if "ACCTYPE" in _cur_cols else
             "CASE WHEN ACCTNO BETWEEN 3000000000 AND 3999999999 THEN 'OD' ELSE 'LN' END AS ACCTYPE")
_sel7.append("NOACCT" if "NOACCT" in _cur_cols else "CAST(NULL AS DOUBLE) AS NOACCT")

loan_raw_current = con.execute(f"""
    SELECT {', '.join(_sel7)}
    FROM read_parquet('{BNM_LOAN_CUR_PQ}')
""").pl()

con.close()
gc.collect()
print(f"  LNCOMM rows: {len(lncomm):,}   raw current LOAN rows: {len(loan_raw_current):,}")

# ============================================================================
# STEP 8: ALM / ALMBT split
# ============================================================================
print("\nStep 8: Building ALM / ALMBT (loan classification + NOACCT logic)...")

con = duckdb.connect(database=":memory:")
con.register("loan_raw_current", loan_raw_current.to_arrow())
con.register("lncomm", lncomm.to_arrow())

# SAS missing < any number, missing ^= 0: modelled with COALESCE(x, -1e300)
alm_base = con.execute("""
    WITH base AS (
        SELECT
            l.ACCTNO, l.NOTENO, l.FISSPURP, l.PRODUCT, l.NOTETERM, l.EARNTERM,
            l.BALANCE AS ORIBAL, l.BAL_AFT_EIR AS BALANCE,
            l.PAIDIND, l.APPRDATE, l.APPRLIM2, l.PRODCD, l.CUSTCD, l.AMTIND,
            l.SECTORCD, l.ACCTYPE, l.BRANCH, l.DNBFISME, l.COMMNO,
            l.EIR_ADJ, l.CJFEE, l.RLEASAMT, c.CUSEDAMT,
            l.NOACCT AS NOACCT_SRC,
            (COALESCE(l.PAIDIND, '') NOT IN ('P', 'C')) AS PNOTPC
        FROM loan_raw_current l
        LEFT JOIN lncomm c
               ON l.ACCTNO = c.ACCTNO AND l.COMMNO IS NOT DISTINCT FROM c.COMMNO
        WHERE COALESCE(l.PAIDIND, '') NOT IN ('P', 'C') OR l.EIR_ADJ IS NOT NULL
    ),
    kept AS (
        SELECT * FROM base
        WHERE (ORIBAL IS NULL OR ROUND(ORIBAL, 2) <> 0)                  -- IF ORIBAL=-.00 / BALX IN (0,-0) THEN DELETE
          AND (SUBSTR(PRODCD, 1, 2) = '34' OR PRODCD = '54120')          -- IF SUBSTR(PRODCD,1,2)='34' OR PRODCD='54120';
    ),
    step1 AS (
        SELECT *,
            CASE WHEN ACCTYPE = 'LN' THEN
                CASE WHEN (COALESCE(RLEASAMT, -1e300) <> 0 AND PNOTPC AND ORIBAL > 0
                           AND COALESCE(CJFEE, -1e300) <> COALESCE(ORIBAL, -1e300))
                       OR (COALESCE(RLEASAMT, -1e300) = 0 AND PNOTPC AND ORIBAL > 0
                           AND PRODUCT BETWEEN 600 AND 699)
                       OR (COALESCE(RLEASAMT, -1e300) = 0 AND PNOTPC AND ORIBAL > 0
                           AND COALESCE(COMMNO, -1e300) > 0 AND COALESCE(CUSEDAMT, -1e300) > 0)
                     THEN NOACCT_SRC ELSE 0 END
                 ELSE NOACCT_SRC END AS N1
        FROM kept
    )
    SELECT
        ACCTNO, NOTENO, FISSPURP, PRODUCT, NOTETERM, EARNTERM, ORIBAL, BALANCE,
        PAIDIND, APPRDATE, APPRLIM2, PRODCD, CUSTCD, AMTIND, SECTORCD, ACCTYPE,
        BRANCH, DNBFISME, COMMNO, EIR_ADJ, CJFEE, RLEASAMT, CUSEDAMT,
        CASE WHEN PNOTPC AND (N1 IS NULL OR N1 <> 0)
                  AND ORIBAL IS NOT NULL AND ROUND(ORIBAL, 2) <> 0
             THEN 1 ELSE N1 END AS NOACCT,
        COALESCE((ACCTNO BETWEEN 2850000000 AND 2859999999 AND NOTENO BETWEEN 40000 AND 49999)
                 OR PRODUCT = 444, FALSE) AS IS_ALMBT
    FROM step1
""").pl()

con.close()

# PROC SORT DATA=LOAN; BY ACCTNO COMMNO;  (stable; ties by NOTENO)
alm_base = alm_base.with_columns(pl.col("NOACCT").cast(pl.Int64)).sort(
    ["ACCTNO", "COMMNO", "NOTENO"], maintain_order=True)
alm_split   = alm_base.filter(~pl.col("IS_ALMBT")).drop("IS_ALMBT")
almbt_split = alm_base.filter(pl.col("IS_ALMBT")).drop("IS_ALMBT")

# DATA ALM; SET ALM; BY ACCTNO COMMNO;
#   IF FIRST.ACCTNO OR FIRST.COMMNO THEN UNQ=0;
#   IF PRODCD IN ('34170','34190','34690') THEN DO; UNQ+NOACCT; IF UNQ>1 THEN NOACCT=0; END;
_in_unq = pl.col("PRODCD").is_in(["34170", "34190", "34690"]).fill_null(False)
alm_split = (
    alm_split
    .with_columns(
        pl.when(_in_unq).then(pl.col("NOACCT").fill_null(0)).otherwise(0)
          .cum_sum().over(["ACCTNO", "COMMNO"]).alias("_UNQ"))
    .with_columns(
        pl.when(_in_unq & (pl.col("_UNQ") > 1)).then(0).otherwise(pl.col("NOACCT")).alias("NOACCT"))
    .drop("_UNQ")
)

# DATA ALMBT; SET ALMBT; BY ACCTNO; IF FIRST.ACCTNO THEN NOACCT=1; ELSE NOACCT=0;
almbt_split = almbt_split.with_columns(
    pl.col("ACCTNO").is_first_distinct().cast(pl.Int64).alias("NOACCT"))

alm = pl.concat([alm_split, almbt_split])
del alm_base, alm_split, almbt_split
gc.collect()
print(f"  ALM (combined) rows: {len(alm):,}")

# ============================================================================
# STEP 9: DISPAY filter/keep for the ALM merge
# ============================================================================
print("\nStep 9: Filtering DISPAY(final) for ALM merge...")

_prodcd_s = pl.col("PRODCD").cast(pl.Utf8)
dispay_for_alm = dispay_final.filter(
    (_prodcd_s.str.slice(0, 2) == "34").fill_null(False)
    | (_prodcd_s == "54120").fill_null(False)
    | pl.col("PRODUCT").cast(pl.Float64, strict=False).is_in([698.0, 699.0, 983.0]).fill_null(False)
)
print(f"  DISPAY(for ALM) rows: {len(dispay_for_alm):,}")

# ============================================================================
# STEP 10: DATA ALM; MERGE ALM(IN=B) DISPAY(IN=A); BY ACCTNO NOTENO;  (full outer merge)
# Assumes one row per ACCTNO/NOTENO on each side, as the SAS merge does.
# ============================================================================
print("\nStep 10: Final ALM merge with DISPAY + OD adjustment...")

_alm_cols = [c for c in alm.columns if c not in ("ACCTNO", "NOTENO")]
_dsp_cols = [c for c in dispay_for_alm.columns if c not in ("ACCTNO", "NOTENO")]
_sel = [
    "COALESCE(m.ACCTNO, d.ACCTNO) AS ACCTNO",
    "CASE WHEN m.ACCTNO IS NOT NULL THEN m.NOTENO ELSE d.NOTENO END AS NOTENO",
]
for c in _alm_cols:
    if c in _dsp_cols:      # common variable: DISPAY (later dataset) overwrites when it has the row
        _sel.append(f"CASE WHEN d.ACCTNO IS NOT NULL THEN d.{c} ELSE m.{c} END AS {c}")
    else:
        _sel.append(f"m.{c} AS {c}")
_sel += [f"d.{c} AS {c}" for c in _dsp_cols if c not in _alm_cols]

con = duckdb.connect(database=":memory:")
con.register("alm", alm.to_arrow())
con.register("dispay_for_alm", dispay_for_alm.to_arrow())
alm2 = con.execute(f"""
    SELECT {', '.join(_sel)}
    FROM alm m
    FULL OUTER JOIN dispay_for_alm d
      ON m.ACCTNO = d.ACCTNO AND m.NOTENO IS NOT DISTINCT FROM d.NOTENO
""").pl()
con.close()

alm2 = alm2.with_columns(
    pl.col("DISBURSE").alias("DISBURSE_ORI"),
    pl.col("REPAID").alias("REPAID_ORI"),
)


def _sas_sum_minus(a: str, b: str) -> pl.Expr:
    """ROUND(SUM(a, -1*b), 0.01): missing only when both are missing."""
    return (
        pl.when(pl.col(a).is_null() & pl.col(b).is_null()).then(None)
          .otherwise((pl.col(a).fill_null(0.0) - pl.col(b).fill_null(0.0)) * 100)
    ).round(0) / 100


_od = pl.col("ACCTYPE") == "OD"
alm2 = alm2.with_columns(
    pl.when(_od).then(_sas_sum_minus("REPAID", "PREREPAID")).otherwise(pl.col("REPAID")).alias("REPAID"),
    pl.when(_od).then(_sas_sum_minus("DISBURSE", "PREDISBURSE")).otherwise(pl.col("DISBURSE")).alias("DISBURSE"),
)
alm2 = alm2.with_columns(
    pl.when(pl.col("REPAID") > 0).then(1).otherwise(None).alias("REPAYNO"),
    pl.when(pl.col("DISBURSE") > 0).then(1).otherwise(None).alias("DISBNO"),
)
# SAS: missing < 0 is TRUE, so missing becomes 0 here
alm2 = alm2.with_columns(
    pl.when(pl.col("REPAID").is_null() | (pl.col("REPAID") < 0)).then(0.0).otherwise(pl.col("REPAID")).alias("REPAID"),
    pl.when(pl.col("DISBURSE").is_null() | (pl.col("DISBURSE") < 0)).then(0.0).otherwise(pl.col("DISBURSE")).alias("DISBURSE"),
)
del alm, dispay_for_alm
gc.collect()
print(f"  ALM (final, post-DISPAY) rows: {len(alm2):,}")

# ============================================================================
# STEP 11: PRODESC assignment + SECTTYPE/SECTGROUP  (explicit PUT() calls)
# ============================================================================
print("\nStep 11: Assigning PRODESC / SECTTYPE / SECTGROUP...")

_PERSONAL = {135, 136, 138, 419, 420, 422, 424, 426, 464, 465, 468, 469, 470,
             441, 443, 475, 477, 482, 483, 490, 491, 492, 493, 496, 497, 498,
             652, 653, 668, 669, 672, 673, 674, 675, 693}


def _prodesc(row: dict) -> Optional[str]:
    # --- sanitise inputs ---
    product_raw = row.get("PRODUCT")
    prodcd_raw  = row.get("PRODCD")
    acctype_raw = row.get("ACCTYPE")

    # Convert to string and strip
    prodcd  = str(prodcd_raw).strip() if prodcd_raw is not None else ""
    acctype = str(acctype_raw).strip() if acctype_raw is not None else ""

    # Convert product to int if it's a string; if it's bytes, decode first
    if product_raw is None:
        product = 0   # treat missing as 0 (but will likely be caught later)
    elif isinstance(product_raw, str):
        try:
            product = int(product_raw.strip())
        except ValueError:
            product = 0
    elif isinstance(product_raw, bytes):
        try:
            product = int(product_raw.decode('latin1').strip())
        except ValueError:
            product = 0
    else:
        product = product_raw   # assume it's already int/float

    # --- now the original logic (using cleaned variables) ---
    if product in _PERSONAL:
        return "PERSONAL LOANS"
    if (acctype == "LN" and prodcd == "34111") or (product in (698, 699, 983)):
        return "HIRE PURCHASE"
    if acctype == "LN" and prodcd == "54120":
        return "HOUSE FINANCING SOLD TO CAGAMAS"
    if (acctype == "LN" and prodcd == "34120") or (product in HLWOF):
        return "HOUSING LOANS"
    if acctype == "OD" and prodcd in ("34180", "34240") and product in ODCORP:
        return "OD CORPORATE"
    if acctype == "OD" and prodcd in ("34180", "34240") and product not in ODCORP:
        return "OD RETAIL"
    if acctype == "LN" and prodcd not in ("34111", "34120", "N", "M") and product in FLCORP:
        return "OTHERS CORPORATE"
    if (acctype == "LN" and prodcd not in ("34111", "34120", "N", "M") and product not in FLCORP) \
            or (product in REWOF):
        return "OTHERS RETAIL"
    return None


alm2 = alm2.with_columns([
    pl.struct(alm2.columns).map_elements(_prodesc, return_dtype=pl.Utf8).alias("PRODESC"),
    pl.col("SECTORCD").map_elements(format_fisstype, return_dtype=pl.Utf8).alias("SECTTYPE"),
    pl.col("SECTORCD").map_elements(format_fissgroup, return_dtype=pl.Utf8).alias("SECTGROUP"),
])

# ============================================================================
# STEP 12: PROC SUMMARY DATA=ALM NWAY MISSING; CLASS PRODESC; -> ALMLOAN
# ============================================================================
print("\nStep 12: Summarizing ALM by PRODESC...")


def summarize(df: pl.DataFrame, class_cols: list[str], var_cols: list[str]) -> pl.DataFrame:
    """PROC SUMMARY NWAY MISSING equivalent -- missing (not 0) when all values are missing."""
    return df.group_by(class_cols, maintain_order=True).agg([_ssum(c) for c in var_cols])


VAR_COLS = ["DISBURSE", "REPAID", "BALANCE", "DISBNO", "REPAYNO", "NOACCT"]

almloan = summarize(alm2, ["PRODESC"], VAR_COLS)

# DATA ALMLOAN ALMHFSC; SET ALMLOAN; IF PRODESC='HOUSE FINANCING SOLD TO CAGAMAS' THEN OUTPUT ALMHFSC; ELSE OUTPUT ALMLOAN;
almhfsc = almloan.filter(pl.col("PRODESC") == "HOUSE FINANCING SOLD TO CAGAMAS")
almloan = almloan.filter(pl.col("PRODESC") != "HOUSE FINANCING SOLD TO CAGAMAS")

# ============================================================================
# STEP 13: BANKERS-TRADE (BTBNM.IBTRAD) SECTION
# ============================================================================
print("\nStep 13: Building bankers-trade (BTRAD) section...")

BT_COLS = [
    "ACCTNO", "SUBACCT", "TRANSREF", "DIRCTIND", "CUSTCD", "RETAILID",
    "SECTORCD", "DNBFISME", "APPRLIMT", "DISBURSE", "REPAID", "BALANCE",
    "FISSPURP", "APPRLIM2", "PRODCD", "AMTIND",
]
_BT_KEYS1   = ["ACCTNO", "CUSTCD", "RETAILID", "SECTORCD", "DNBFISME"]
_BT_KEYS2   = ["ACCTNO", "CUSTCD", "RETAILID", "SECTORCD"]
_ALMBT_KEYS = ["ACCTNO", "TRANSREF", "CUSTCD", "FISSPURP", "SECTORCD"]

con = duckdb.connect(database=":memory:")

# PROC SORT DATA=BTBNM.IBTRAD&REPTMON&NOWK OUT=BTRAD; WHERE DIRCTIND='D' AND CUSTCD NE ' ';
btrad = con.execute(f"""
    SELECT {', '.join(BT_COLS)}
    FROM read_parquet('{BTBNM_CUR_PQ}')
    WHERE DIRCTIND = 'D' AND TRIM(CUSTCD) != ''
""").pl()

# PROC SUMMARY NWAY (no MISSING); CLASS ACCTNO CUSTCD RETAILID SECTORCD DNBFISME; VAR DISBURSE REPAID; -> BTRAD1
btrad1 = (btrad.filter(_present(btrad, _BT_KEYS1))
               .group_by(_BT_KEYS1)
               .agg([_ssum("DISBURSE"), _ssum("REPAID")])
               .sort(_BT_KEYS1))

# PROC SUMMARY NWAY (no MISSING); WHERE APPRLIMT>0; CLASS ACCTNO CUSTCD RETAILID SECTORCD; VAR BALANCE; -> BTRAD
btrad_bal = (btrad.filter(pl.col("APPRLIMT") > 0)
                  .filter(_present(btrad, _BT_KEYS2))
                  .group_by(_BT_KEYS2)
                  .agg(_ssum("BALANCE"))
                  .sort(_BT_KEYS2))

# %BTWKLY -- week 1: OBS=0 (structure only), taken from the current IBTRAD layout
_prv_src      = BTBNM_PRV_PQ if NOWK != '1' else BTBNM_CUR_PQ
_prv_names    = set(pq.read_schema(_prv_src).names)
_PRV_KEEP     = [c for c in ("ACCTNO", "CUSTCD", "RETAILID", "SECTORCD", "DNBFISME",
                             "DISBURSE", "REPAID", "BALANCE", "NOACCT") if c in _prv_names]
_prv_where    = "DIRCTIND = 'D' AND TRIM(CUSTCD) != ''" if NOWK != '1' else "FALSE"
_prvalm_where = "SUBSTR(PRODCD, 1, 2) = '34'"           if NOWK != '1' else "FALSE"

# PROC SORT DATA=PREVBTRAD; BY ACCTNO DESCENDING APPRLIMT;  (missing sorts last when descending)
prevbtrad = (
    con.execute(f"""
        SELECT {', '.join(_PRV_KEEP)}, APPRLIMT
        FROM read_parquet('{_prv_src}')
        WHERE {_prv_where}
    """).pl()
    .sort(["ACCTNO", pl.col("APPRLIMT").is_null(), "APPRLIMT"],
          descending=[False, False, True], maintain_order=True)
    .drop("APPRLIMT")
)

# PROC SORT DATA=IBTRAD(prev) OUT=PREVALMBT (KEEP=ACCTNO TRANSREF DISBURSE REPAID RENAME=...) BY ACCTNO TRANSREF;
prevalmbt = (
    con.execute(f"""
        SELECT ACCTNO, TRANSREF, DISBURSE AS PREDISBURSE, REPAID AS PREREPAID
        FROM read_parquet('{_prv_src}')
        WHERE {_prvalm_where}
    """).pl()
    .sort(["ACCTNO", "TRANSREF"], maintain_order=True)
)

# PROC SUMMARY DATA=PREVBTRAD ... OUTPUT OUT=PREVBTRAD1 SUM=PREDISBURSE PREREPAID;
#   -> PREVBTRAD1 is never used afterwards in the SAS program (the merge below uses PREVBTRAD),
#      so it is not computed here.

# DATA BTRAD1; MERGE PREVBTRAD(IN=A) BTRAD1(IN=B); BY ACCTNO; IF B;
btrad1 = (sas_merge(prevbtrad, btrad1, ["ACCTNO"])
          .filter(pl.col("__B") == 1).drop(["__A", "__B"])
          .sort(_BT_KEYS2, maintain_order=True))                 # PROC SORT DATA=BTRAD1; BY ACCTNO CUSTCD RETAILID SECTORCD;

# DATA OVC(KEEP=ACCTNO RETAILID) MAST(...); MERGE BTRAD(IN=A) BTRAD1(IN=B); BY ...; IF B;
#   PREDISBURSE / PREREPAID do not exist at this point in SAS (uninitialised -> missing),
#   so DISBURSE / REPAID are only rounded.
mast_base = sas_merge(btrad_bal, btrad1, _BT_KEYS2).filter(pl.col("__B") == 1)
if "NOACCT" not in mast_base.columns:
    mast_base = mast_base.with_columns(pl.lit(None, dtype=pl.Int64).alias("NOACCT"))
mast_base = mast_base.with_columns(
    pl.col("DISBURSE").round(2).alias("DISBURSE"),
    pl.col("REPAID").round(2).alias("REPAID"),
)
mast_base = mast_base.with_columns(
    pl.when(pl.col("DISBURSE") > 0).then(1).otherwise(None).alias("DISBNO"),
    pl.when(pl.col("REPAID") > 0).then(1).otherwise(None).alias("REPAYNO"),
)
mast_base = mast_base.with_columns(
    pl.when((pl.col("__A") == 1)
            & pl.col("BALANCE").is_not_null() & (pl.col("BALANCE").round(2) != 0)
            & (pl.col("NOACCT").is_null() | (pl.col("NOACCT") != 0)))
      .then(1).otherwise(pl.col("NOACCT")).alias("NOACCT")
)

ovc  = mast_base.select(["ACCTNO", "RETAILID"]).sort("ACCTNO", maintain_order=True)   # PROC SORT DATA=OVC; BY ACCTNO;
mast = mast_base.select(["ACCTNO", "CUSTCD", "BALANCE", "RETAILID", "DISBNO", "REPAYNO",
                         "NOACCT", "SECTORCD", "DNBFISME"])

# PROC SORT DATA=IBTRAD OUT=ALMBT(KEEP=...) BY ACCTNO SUBACCT TRANSREF CUSTCD FISSPURP SECTORCD; WHERE SUBSTR(PRODCD,1,2)='34';
almbt_raw = con.execute(f"""
    SELECT ACCTNO, SUBACCT, FISSPURP, BALANCE, APPRLIM2,
           PRODCD, CUSTCD, AMTIND, TRANSREF, SECTORCD, DISBURSE, REPAID, DNBFISME
    FROM read_parquet('{BTBNM_CUR_PQ}')
    WHERE SUBSTR(PRODCD, 1, 2) = '34'
""").pl().sort(["ACCTNO", "SUBACCT", "TRANSREF", "CUSTCD", "FISSPURP", "SECTORCD"], maintain_order=True)

# DATA ALMBT; MERGE OVC ALMBT(IN=A); BY ACCTNO; IF A;
almbt = (sas_merge(ovc, almbt_raw, ["ACCTNO"])
         .filter(pl.col("__B") == 1).drop(["__A", "__B"]))

# PROC SUMMARY NWAY MISSING; CLASS ACCTNO TRANSREF CUSTCD FISSPURP SECTORCD; VAR BALANCE; -> ALMBTX
almbtx = almbt.group_by(_ALMBT_KEYS).agg(_ssum("BALANCE"))

# PROC SORT DATA=ALMBT NODUPKEYS; BY ACCTNO TRANSREF CUSTCD FISSPURP SECTORCD;  (keeps the first row of each key)
almbt = (almbt.sort(_ALMBT_KEYS, maintain_order=True)
              .unique(subset=_ALMBT_KEYS, keep="first", maintain_order=True))

# DATA ALMBT; MERGE ALMBT ALMBTX; BY ...;
almbt = pl_join(almbt.drop("BALANCE"), almbtx, on=_ALMBT_KEYS, how="left")

# DATA ALMBT; MERGE PREVALMBT ALMBT(IN=A); IF A; BY ACCTNO TRANSREF;
almbt = (sas_merge(prevalmbt, almbt, ["ACCTNO", "TRANSREF"])
         .filter(pl.col("__B") == 1).drop(["__A", "__B"]))
almbt = almbt.with_columns(
    (((pl.col("REPAID").fill_null(0.0) - pl.col("PREREPAID").fill_null(0.0)) * 100).round(0) / 100).alias("REPAID"),
    (((pl.col("DISBURSE").fill_null(0.0) - pl.col("PREDISBURSE").fill_null(0.0)) * 100).round(0) / 100).alias("DISBURSE"),
)
almbt = almbt.with_columns(
    pl.when(pl.col("REPAID") < 0).then(0.0).otherwise(pl.col("REPAID")).alias("REPAID"),
    pl.when(pl.col("DISBURSE") < 0).then(0.0).otherwise(pl.col("DISBURSE")).alias("DISBURSE"),
)

# *** SUMMARY *** / *** NO OF A/C ***
almbt = almbt.with_columns(
    pl.when(pl.col("RETAILID") == "C").then(pl.lit("BILLS CORPORATE")).otherwise(pl.lit("BILLS RETAIL")).alias("PRODESC"),
    pl.col("SECTORCD").map_elements(format_fisstype, return_dtype=pl.Utf8).alias("SECTTYPE"),
    pl.col("SECTORCD").map_elements(format_fissgroup, return_dtype=pl.Utf8).alias("SECTGROUP"),
)
mast = mast.with_columns(
    pl.when(pl.col("RETAILID") == "C").then(pl.lit("BILLS CORPORATE")).otherwise(pl.lit("BILLS RETAIL")).alias("PRODESC"),
    pl.col("SECTORCD").map_elements(format_fisstype, return_dtype=pl.Utf8).alias("SECTTYPE"),
    pl.col("SECTORCD").map_elements(format_fissgroup, return_dtype=pl.Utf8).alias("SECTGROUP"),
)

con.close()
gc.collect()

almbtrd  = summarize(almbt, ["PRODESC"], ["DISBURSE", "REPAID", "BALANCE"])
mastloan = summarize(mast, ["PRODESC"], ["DISBNO", "REPAYNO", "NOACCT"])
almbtrd  = pl_join(almbtrd, mastloan, on="PRODESC", how="full", coalesce=True)
print(f"  ALMBTRD rows: {len(almbtrd):,}")

# ============================================================================
# STEP 14: ALM2 / ALMBTCR / ALMLOAN2 / ALM2CRF  (retail commercial breakdown)
# ============================================================================
print("\nStep 14: Building retail commercial (ALM2/ALMBTCR) breakdown...")

alm2_src = alm2.filter(pl.col("PRODESC").is_in(["OD RETAIL", "OTHERS RETAIL"]))

# FISSPURP IN &ODFISS : numeric macro list, so '0311' compares as 311
_is_odfiss = (pl.col("FISSPURP").cast(pl.Utf8).str.strip_chars()
              .cast(pl.Float64, strict=False).cast(pl.Int64, strict=False).is_in(sorted(ODFISS)))
_is_stfln  = (pl.col("PRODUCT").cast(pl.Float64, strict=False)
              .cast(pl.Int64, strict=False).is_in(sorted(STFLN)))

alm2_tbl = alm2_src.with_columns(
    pl.when(pl.col("PRODESC") == "OD RETAIL")
      .then(pl.when(_is_odfiss.fill_null(False))
              .then(pl.lit("PURCHASE OF RESIDENTIAL PROPERTY"))
              .otherwise(pl.lit("TOTAL COMMERCIAL RETAILS")))
      .otherwise(pl.when(_is_stfln.fill_null(False))
              .then(pl.lit("STAFF FINANCING"))
              .otherwise(pl.lit("TOTAL COMMERCIAL RETAILS")))
      .alias("_NEWDESC"),
    pl.when(pl.col("PRODESC") == "OD RETAIL")
      .then(pl.lit("CASH LINE FACILITY")).otherwise(pl.lit("FIXED FINANCING")).alias("TYPE"),
    _code_pl(alm2_src, "CUSTCD").alias("CUSTCD"),
).drop("PRODESC").rename({"_NEWDESC": "PRODESC"})

almbtcr = almbtrd.filter(pl.col("PRODESC") == "BILLS RETAIL").with_columns([
    pl.lit("TOTAL COMMERCIAL RETAILS").alias("PRODESC"),
    pl.lit("BANK TRADE").alias("TYPE"),
])

almloan2_raw = pl.concat(
    [alm2_tbl.select(["PRODESC", "TYPE", "CUSTCD"] + VAR_COLS),
     almbtcr.select(["PRODESC", "TYPE"] + VAR_COLS).with_columns(pl.lit(None).cast(pl.Utf8).alias("CUSTCD"))],
    how="diagonal_relaxed")

alm2crf_raw = almloan2_raw.filter(pl.col("PRODESC") == "TOTAL COMMERCIAL RETAILS").with_columns(
    pl.when(pl.col("CUSTCD").is_in(["77", "78", "95", "96"]))
      .then(pl.lit("COMMERCIAL RETAIL - IND"))
      .otherwise(pl.lit("COMMERCIAL RETAIL - NON IND"))
      .alias("PRODESC")
)

almloan2 = summarize(almloan2_raw, ["PRODESC"], VAR_COLS)
alm2crf  = summarize(alm2crf_raw, ["PRODESC"], VAR_COLS)

# ============================================================================
# STEP 15: SME / DBE / DNBFI / FBE breakdowns
# ============================================================================
print("\nStep 15: Building SME/DBE/DNBFI/FBE breakdowns...")

# ALM-based (SET ALM)
almsme, dbe, dnbfi, fbe = _sme_splits(alm2)
almsme_sum = summarize(almsme, ["PRODESC"], VAR_COLS)
dbe_sum    = summarize(dbe,    ["PRODESC"], VAR_COLS)
dnbfi_sum  = summarize(dnbfi,  ["PRODESC"], VAR_COLS)
fbe_sum    = summarize(fbe,    ["PRODESC"], VAR_COLS)

# ALM2-based (SET ALM2) -- DNBFISME is carried in ALM2, so DNBFI2 is real
almsme2, dbe2, dnbfi2, fbe2 = _sme_splits(alm2_tbl)
dnbfi2_sum = summarize(dnbfi2, ["PRODESC"], VAR_COLS)
fbe2_sum   = summarize(fbe2,   ["PRODESC"], VAR_COLS)

# BT side: DATA ALMSMEBT; SET ALMBT; IF SME... / DATA MASTSME; SET MAST; IF SME...
almsmebt = _sme_splits(almbt)[0]
mastsme  = _sme_splits(mast)[0]

almsmebt_sum = summarize(almsmebt, ["PRODESC", "CUSTCD", "DNBFISME"], ["DISBURSE", "REPAID", "BALANCE"])
mastsme_sum  = summarize(mastsme,  ["PRODESC", "CUSTCD", "DNBFISME"], ["DISBNO", "REPAYNO", "NOACCT"])

# DATA ALMSMEBT DBEBT DNBFIBT FBEBT; MERGE ALMSMEBT MASTSME; BY PRODESC CUSTCD DNBFISME;
almsmebt_full = pl_join(almsmebt_sum, mastsme_sum, on=["PRODESC", "CUSTCD", "DNBFISME"],
                        how="full", coalesce=True)
_, dbebt, dnbfibt, fbebt = _sme_splits(almsmebt_full)

almbtrd2    = summarize(almsmebt_full, ["PRODESC"], VAR_COLS)
dbebt_sum   = summarize(dbebt,   ["PRODESC"], VAR_COLS)
dnbfibt_sum = summarize(dnbfibt, ["PRODESC"], VAR_COLS)
fbebt_sum   = summarize(fbebt,   ["PRODESC"], VAR_COLS)

# DATA ALMBTCR2 DBEBT2; SET ALMSMEBT; WHERE PRODESC='BILLS RETAIL'; ...
almbtcr2 = almsmebt_full.filter(pl.col("PRODESC") == "BILLS RETAIL").with_columns(
    pl.lit("TOTAL COMMERCIAL RETAILS").alias("PRODESC"))
dbebt2 = _sme_splits(almbtcr2)[1]

almloan2_sme = summarize(pl.concat([almsme2, almbtcr2], how="diagonal_relaxed"), ["PRODESC"], VAR_COLS)
almloan3     = summarize(pl.concat([dbe2, dbebt2],      how="diagonal_relaxed"), ["PRODESC"], VAR_COLS)

print("  SME/DBE/DNBFI/FBE breakdowns complete.")

# ============================================================================
# STEP 16: PROC TABULATE approximations
#   - ALMPROD (ALM2 + ALMBTCR) by TYPE  -> facility totals + grand total
#   - ALMSEC  (ALM2 + ALMBTSEC) by SECTGROUP*SECTTYPE -> sector totals
# ============================================================================
print("\nStep 16: Building TABULATE-equivalent sector/facility tables...")

almprod = pl.concat([alm2_tbl.select(["TYPE", "BALANCE", "NOACCT"]),
                     almbtcr.select(["TYPE", "BALANCE", "NOACCT"])], how="diagonal_relaxed")
almprod = almprod.filter((pl.col("BALANCE").is_not_null()) & (pl.col("BALANCE") != 0))
tabulate_facility = (
    almprod.group_by("TYPE", maintain_order=True)
           .agg([pl.col("BALANCE").sum(), pl.col("NOACCT").sum()])
)
tabulate_facility = tabulate_facility.sort(
    pl.col("TYPE").map_elements(lambda x: {"BANK TRADE":1, "CASH LINE FACILITY":2, 
                                "FIXED FINANCING":3}.get(x, 99), return_dtype=pl.Int64))

_SECT = ["SECTGROUP", "SECTTYPE"]

mastsec = (mast.filter(_present(mast, _SECT))
               .group_by(_SECT, maintain_order=True).agg(_ssum("NOACCT")))
almbtsec_raw = (almbt.filter(_present(almbt, _SECT))
                     .group_by(_SECT, maintain_order=True).agg(_ssum("BALANCE")))
almbtsec = pl_join(mastsec, almbtsec_raw, on=_SECT, how="left").with_columns(
    pl.lit("TOTAL COMMERCIAL RETAILS").alias("PRODESC"))

almsec_src = pl.concat([
    alm2_tbl.select(["PRODESC", "SECTGROUP", "SECTTYPE", "BALANCE", "NOACCT"]),
    almbtsec.select(["PRODESC", "SECTGROUP", "SECTTYPE", "BALANCE", "NOACCT"]),
], how="diagonal_relaxed")
almsec_src = almsec_src.filter(
    (pl.col("PRODESC") == "TOTAL COMMERCIAL RETAILS")
    & pl.col("BALANCE").is_not_null() & (pl.col("BALANCE") != 0)
).filter(_present(almsec_src, _SECT))                    # TABULATE drops missing CLASS values

tabulate_sector = (
    almsec_src.group_by(_SECT, maintain_order=True)
              .agg([pl.col("BALANCE").sum(), pl.col("NOACCT").sum()])
              .sort(_SECT)
)

# ============================================================================
# REPORT FORMATTING  (replicates default SAS PROC PRINT / PROC TABULATE
# listing banner: TITLE1 + system time/date + page number, "=" sum-line
# under numeric columns, missing values printed as '.', plain (non-comma)
# numeric formatting, and TABULATE's BEST12. auto-shrinking format.)
# ============================================================================
LRECL = 133
DEFAULT_TITLE1 = "PUBLIC ISLAMIC BANK BERHAD"
DEFAULT_TITLE3 = "REPORT ID : EIIBNM01"

OBS_W   = 5
LABEL_W = 40
GAP     = "   "  # 3 spaces between columns

# (column, width, decimals) – widths derived from the sum‑line "====" lengths
NUM_SPECS = [
    ("DISBURSE", 16, 2),
    ("REPAID",   16, 2),
    ("BALANCE",  16, 2),
    ("DISBNO",    6, 0),
    ("REPAYNO",   7, 0),
    ("NOACCT",    6, 0),
]

_RUN_TS  = datetime.now()      # capture system time once per run
_PAGE_NO = [0]                 # shared page counter


def _fmt_plain(value, width: int, decimals: int) -> str:
    """SAS‑style: thousands separators, 2 decimals, missing -> '.'."""
    if value is None:
        return ".".rjust(width)
    # Build format string with thousands commas
    if decimals:
        s = f"{value:,.{decimals}f}"
    else:
        s = f"{int(round(value)):,}"
    # If too wide, fallback to plain (should not happen)
    if len(s) > width:
        s = f"{value:.{decimals}f}" if decimals else f"{int(round(value))}"
    return s.rjust(width)[:width]  # right‑align and truncate if needed


def _banner_line1(title1: str) -> str:
    """TITLE1 (left) + timestamp + page number (right‑aligned)."""
    _PAGE_NO[0] += 1
    date_str = _RUN_TS.strftime("%H:%M %A, %B %-d, %Y")
    # Page number goes in the final 4 columns
    line = f"{title1:<96}{date_str:>29}{_PAGE_NO[0]:>4}"
    return line[:LRECL].ljust(LRECL)


def _column_header_line() -> str:
    """Column headers: Obs (right‑aligned), PRODESC (left), then numeric headers."""
    line = f"{'Obs':<5}" + f"{'PRODESC':<{LABEL_W}}"
    for name, w, _ in NUM_SPECS:
        line += GAP + name.rjust(w)
    return line


def _sum_separator_line() -> str:
    """Line of '=' under each numeric column (exact SAS PROC PRINT sum line)."""
    line = " " * (OBS_W + LABEL_W)  # blank under Obs and PRODESC
    for _, w, _ in NUM_SPECS:
        line += GAP + "=" * w
    return line


def _page_header(title2: str, title3: str = DEFAULT_TITLE3) -> list[str]:
    """Three‑line header: title1+timestamp+page, title2, title3, then blank."""
    return [
        _banner_line1(DEFAULT_TITLE1),
        title2,
        title3,
        "",
    ]


def emit_report(output_lines: list[str], rows: list[dict], title2: str,
                title3: str = DEFAULT_TITLE3, label_col: str = "PRODESC") -> None:
    """Generate a report page with Obs, sorted rows, and sum line."""
    rows = sorted(rows, key=lambda r: PRODESC_ORDER.get(r.get(label_col, ""), 999))

    header = _page_header(title2, title3)
    # Insert column headers after the blank line (index 3)
    header.insert(4, _column_header_line())
    # Insert a blank line after the headers (as in original)
    header.insert(5, "")

    output_lines.extend(header)
    lines_used = len(header)
    totals = {c: None for c, _, _ in NUM_SPECS}
    obs = 0

    for row in rows:
        if lines_used >= PAGE_SIZE - 3:
            header = _page_header(title2, title3)
            header.insert(4, _column_header_line())
            header.insert(5, "")
            output_lines.extend(header)
            lines_used = len(header)

        obs += 1
        label = str(row.get(label_col, "") or "")[:LABEL_W]
        line = f"{obs:<{OBS_W}}" + f"{label:<{LABEL_W}}"
        for c, w, d in NUM_SPECS:
            v = row.get(c)
            if v is not None:
                totals[c] = (totals[c] or 0.0) + v
            line += GAP + _fmt_plain(v, w, d)
        output_lines.append(line)
        lines_used += 1

    # Sum line
    output_lines.append(_sum_separator_line())
    sum_line = " " * (OBS_W + LABEL_W)
    for c, w, d in NUM_SPECS:
        sum_line += GAP + _fmt_plain(totals[c], w, d)
    output_lines.append(sum_line)
    output_lines.append("")   # blank line after totals


def _best_format(value, width: int = 12) -> str:
    """Mimic SAS BEST12.: try 2,1,0 decimals to fit width; else integer."""
    if value is None:
        return " " * width
    # Try 2 decimals first
    for decimals in (2, 1, 0):
        s = f"{value:,.{decimals}f}" if decimals else f"{int(round(value)):,}"
        if len(s) <= width:
            return s.rjust(width)
    # Fallback: plain integer without commas
    return f"{int(round(value))}"[-width:].rjust(width)


def emit_tabulate(output_lines: list[str], rows: list[dict], class_cols: list[str],
                   value_col: str, count_col: str, title2: str, box: str) -> None:
    """Box‑style PROC TABULATE replica with BEST12.‑like widths."""
    LBL_W, VAL_W, CNT_W = 23, 12, 10
    border = "-" * (LBL_W + VAL_W + CNT_W + 4)

    def _emit_top(new_page: bool = True) -> None:
        if new_page:
            output_lines.append(_banner_line1(DEFAULT_TITLE1))
            output_lines.append(title2)
            output_lines.append("")
        output_lines.append(border)
        # Header rows
        output_lines.append(f"|{box:<{LBL_W}}|{'':<{VAL_W}}|{'NO. OF':^{CNT_W}}|")
        output_lines.append(f"|{'':<{LBL_W}}|{'AMOUNT':^{VAL_W}}|{'ACCT':^{CNT_W}}|")
        output_lines.append(f"|{'-'*LBL_W}+{'-'*VAL_W}+{'-'*CNT_W}|")

    _emit_top(new_page=True)
    lines_used = 6
    grand_bal, grand_cnt = 0.0, 0
    prev_group = None

    for row in rows:
        if lines_used >= PAGE_SIZE - 4:
            output_lines.append(border)
            output_lines.append("")
            output_lines.append("(Continued)")
            _emit_top(new_page=True)
            lines_used = 6
            prev_group = None

        if len(class_cols) == 2:
            g1, g2 = row.get(class_cols[0], ""), row.get(class_cols[1], "")
            if g1 != prev_group:
                label1 = f"{str(g1):<11}|{str(g2):<11}"
                prev_group = g1
            else:
                label1 = f"{'':<11}|{str(g2):<11}"
        else:
            label1 = f"{str(row.get(class_cols[0], '')):<{LBL_W}}"[:LBL_W]

        bal = row.get(value_col) or 0.0
        cnt = row.get(count_col) or 0
        grand_bal += bal
        grand_cnt += cnt
        output_lines.append(f"|{label1[:LBL_W]:<{LBL_W}}|{_best_format(bal, VAL_W)}|{cnt:>{CNT_W}}|")
        # Add a separator line for multi‑level groups (mimics original)
        if len(class_cols) == 2:
            output_lines.append(f"|{'':<11}|{'-'*11}+{'-'*VAL_W}+{'-'*CNT_W}|")
            lines_used += 1
        lines_used += 1

    output_lines.append(f"|{'-'*LBL_W}+{'-'*VAL_W}+{'-'*CNT_W}|")
    output_lines.append(f"|{'GRAND TOTAL':<{LBL_W}}|{_best_format(grand_bal, VAL_W)}|{grand_cnt:>{CNT_W}}|")
    output_lines.append(border)
    output_lines.append("")    


# ============================================================================
# STEP 17: WRITE ALL REPORT SECTIONS  (order follows the original PROC PRINT
# / PROC TABULATE sequence)
# ============================================================================
print("\nStep 17: Writing report sections...")

output_lines: list[str] = []

emit_report(output_lines, almloan.filter(pl.col("PRODESC") != "HOUSE FINANCING SOLD TO CAGAMAS").to_dicts(),
            f'ALL LOANS AS AT {FILDATE}')
emit_report(output_lines, almhfsc.to_dicts(), f'ALL LOANS AS AT {FILDATE}')

emit_report(output_lines, almloan2.to_dicts(), f'RETAILS LOANS AS AT {FILDATE}')
emit_report(output_lines, alm2crf.to_dicts(), f'COMMERCIAL RETAIL LOANS AS AT {FILDATE}')

emit_report(output_lines, almsme_sum.filter(pl.col("PRODESC") != "HOUSE FINANCING SOLD TO CAGAMAS").to_dicts(),
            f'SME LOANS AS AT {FILDATE}')
emit_report(output_lines, almsme_sum.filter(pl.col("PRODESC") == "HOUSE FINANCING SOLD TO CAGAMAS").to_dicts(),
            f'SME LOANS AS AT {FILDATE}')

emit_report(output_lines, almloan2_sme.to_dicts(), f'RETAILS SME LOANS AS AT {FILDATE}')

emit_report(output_lines, dbe_sum.filter(pl.col("PRODESC") != "HOUSE FINANCING SOLD TO CAGAMAS").to_dicts(),
            f'OF WHICH : SME DBE AS AT {FILDATE}')
emit_report(output_lines, dbe_sum.filter(pl.col("PRODESC") == "HOUSE FINANCING SOLD TO CAGAMAS").to_dicts(),
            f'OF WHICH : SME DBE AS AT {FILDATE}')

emit_report(output_lines, almloan3.to_dicts(), f'OF WHICH : RETAILS SME DBE AS AT {FILDATE}')

emit_report(output_lines, dnbfi_sum.filter(pl.col("PRODESC") != "HOUSE FINANCING SOLD TO CAGAMAS").to_dicts(),
            f'OF WHICH : SME DNBFI AS AT {FILDATE}')
emit_report(output_lines, dnbfi_sum.filter(pl.col("PRODESC") == "HOUSE FINANCING SOLD TO CAGAMAS").to_dicts(),
            f'OF WHICH : SME DNBFI AS AT {FILDATE}')

emit_report(output_lines, dnbfi2_sum.to_dicts(), f'OF WHICH : RETAILS SME DNBFI AS AT {FILDATE}')

emit_report(output_lines, fbe_sum.filter(pl.col("PRODESC") != "HOUSE FINANCING SOLD TO CAGAMAS").to_dicts(),
            f'OF WHICH : SME FE AS AT {FILDATE}')
emit_report(output_lines, fbe_sum.filter(pl.col("PRODESC") == "HOUSE FINANCING SOLD TO CAGAMAS").to_dicts(),
            f'OF WHICH : SME FE AS AT {FILDATE}')

emit_report(output_lines, fbe2_sum.to_dicts(), f'OF WHICH : RETAILS SME FE AS AT {FILDATE}')

emit_report(output_lines, almbtrd.to_dicts(), f'BANK TRADE AS AT {FILDATE}')
emit_report(output_lines, almbtrd2.to_dicts(), f'SME BANK TRADE AS AT {FILDATE}')

emit_report(output_lines, dbebt_sum.to_dicts(), f'OF WHICH : SME DBE BANK TRADE AS AT {FILDATE}')
emit_report(output_lines, dnbfibt_sum.to_dicts(), f'OF WHICH : SME DNBFI BANK TRADE AS AT {FILDATE}')
emit_report(output_lines, fbebt_sum.to_dicts(), f'OF WHICH : SME FE BANK TRADE AS AT {FILDATE}')

emit_tabulate(output_lines, tabulate_facility.to_dicts(), ["TYPE"], "BALANCE", "NOACCT",
              f'TOTAL COMMERCIAL RETAIL FINANCING BY FACILITY AS AT {RDATE}', "FACILITY")
emit_tabulate(output_lines, tabulate_sector.to_dicts(), ["SECTGROUP", "SECTTYPE"], "BALANCE", "NOACCT",
              f'TOTAL COMMERCIAL RETAIL FINANCING BY SECTOR AS AT {RDATE}', "SECTFISS")

# ============================================================================
# STEP 18: WRITE OUTPUT FILE
# ============================================================================
with open(OUTPUT_FILE, "w", encoding="latin1") as fh:
    for ln in output_lines:
        asa = "1" if ln.startswith(DEFAULT_TITLE1) else " "     # banner line = first line of a page
        fh.write(f"{asa}{ln[:LRECL - 1]:<{LRECL - 1}}\n")        # 1 ASA byte + 132 data bytes = LRECL 133

print(f"\n  Output written : {OUTPUT_FILE}")
print(f"  Total lines    : {len(output_lines):,}")

# ============================================================================
# STEP 19: SFTP TO DRR  (JCL step //RUNSFTP)
#   cd "/FD-BNM REPORTING/PIBB/BNM RPTG/BNM RPTG_SUB"
#   put //SAP.PIBB.EIIBNW01.TEXT EIIBNM01_WK&NOWK..TXT
# ============================================================================
def sftp_upload_to_drr(local_path: Path, remote_name: str) -> None:
    sftp_id, sftp_pw, host_ip, host_key = get_sftp_info(DRR_HOST_DESC)

    ssh = paramiko.SSHClient()
    # HOST_KEY format in the control file is not confirmed -- AutoAddPolicy used in the interim.
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    print(f"  Connecting to DRR host {host_ip} as {sftp_id} ...")
    ssh.connect(hostname=host_ip, username=sftp_id, password=sftp_pw)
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
        ssh.close()
    print("  DRR upload complete.")


print("\nUploading report to DRR via SFTP...")
sftp_upload_to_drr(OUTPUT_FILE, REMOTE_FILE)

# ============================================================================
# CLEAN-UP: drop all temporary Parquet files (all inputs are finished being used)
# ============================================================================
gc.collect()
_TEMP_ROOT.cleanup()
print("  Temporary Parquet files removed.")
print("\nEIIBNW01 complete.")
