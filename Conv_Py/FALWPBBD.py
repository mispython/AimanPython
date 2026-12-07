#!/usr/bin/env python3
"""
Program : FALWPBBD.py
Function: Filter out invalid customer code & product code — builds
          BNM.FDWKLY (fixed-deposit weekly extract) and BNM.UMA
          (unclaimed moneys account) datasets.

Original : FALWPBBD (invoked via %INC PGM(FALWPBBD), e.g. by EIIWREXL)

Dependency (format library):
    %INC PGM(PBBDPFMT);  -> already converted as PBBDPFMT_AII.py
    from PBBDPFMT_AII import (fdprod_format, fddenom_format, statecd_format,
                              fdcustcd_format, ifdcuscd_format)

============================================================================
INPUTS (supplied by the calling job, e.g. EIIWREXL.py — already converted to
temporary Parquet and already filtered to ENTITY_CD = 'PIBB' by the caller)
============================================================================
1. FD.FD       -> fd_cache   (MNIFD cert-level, restricted by the caller to
                              PIBB accounts through the account-level file)
2. DEPOSIT.UMA -> uma_cache  (ENTITY_CD = 'PIBB' applied by the caller)

This program has no physical output of its own (BNM is a temporary library
in the SAS job); it returns BNM_FDWKLY and BNM_UMA to the caller.
"""

import gc
from pathlib import Path

import duckdb
import polars as pl

from PBBDPFMT import (
    fdprod_format,
    fddenom_format,
    statecd_format,
    fdcustcd_format,
    ifdcuscd_format,
)


def build_fdwkly_uma(
    fd_cache: Path,
    uma_cache: Path,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """
    Builds BNM_FDWKLY / BNM_UMA (equivalent of BNM.FDWKLY and BNM.UMA) from
    PRE-CACHED parquet files owned and supplied by the calling job.

    Returns (BNM_FDWKLY, BNM_UMA) only.
    """
    FD_SAS_CACHE  = fd_cache
    UMA_SAS_CACHE = uma_cache

    # ========================================================================
    # STEP 1: BUILD BNM.FDWKLY  (input: FD.FD)
    # DATA BNM.FDWKLY(KEEP=BRANCH ACCTNO CUSTCODE NAME AMTIND ACCTTYPE OPENIND
    #                      CURBAL BIC INTPAY STATE TERM INTPLAN MATDATE);
    #   SET FD.FD;
    #   BIC = PUT(INTPLAN, FDPROD.);   AMTIND = PUT(INTPLAN, FDDENOM.);
    #   STATE = PUT(BRANCH, STATECD.);
    #   IF BIC IN ('42130','42630') THEN CUSTCODE = PUT(CUSTCD, FDCUSTCD.);
    #      ELSE CUSTCODE = PUT(CUSTCD, IFDCUSCD.);
    #   IF BIC = '42630' THEN <adjust PURPOSE>;   -- PURPOSE is not in the KEEP
    #      list, so this mutation has no effect on the final BNM.FDWKLY output;
    #      replicated below only for behavioral fidelity.
    #   IF ACCTTYPE IN (315,394) THEN BIC='42132'; ELSE
    #   IF ACCTTYPE IN (397,398) THEN BIC='42199';
    #   IF OPENIND = 'O' OR OPENIND = 'D' THEN OUTPUT;
    # ========================================================================
    print("\nStep 1: Building BNM_FDWKLY...")

    con = duckdb.connect(database=":memory:")
    _fd_raw = con.execute(f"""
        SELECT
            CAST(BRANCH   AS INTEGER) AS BRANCH,
            CAST(ACCTNO   AS BIGINT)  AS ACCTNO,
            CAST(CUSTCD   AS INTEGER) AS CUSTCD,
            CAST(NAME     AS VARCHAR) AS NAME,
            CAST(ACCTTYPE AS INTEGER) AS ACCTTYPE,
            CAST(OPENIND  AS VARCHAR) AS OPENIND,
            CAST(CURBAL   AS DOUBLE)  AS CURBAL,
            CAST(INTPAY   AS DOUBLE)  AS INTPAY,
            CAST(TERM     AS INTEGER) AS TERM,
            CAST(INTPLAN  AS INTEGER) AS INTPLAN,
            CAST(MATDATE AS DATE) AS MATDATE,
            CAST(PURPOSE  AS VARCHAR) AS PURPOSE
        FROM read_parquet('{FD_SAS_CACHE.as_posix()}')
        WHERE OPENIND = 'O' OR OPENIND = 'D'
    """).pl()
    con.close()

    _fd_raw = _fd_raw.with_columns([
        pl.col("INTPLAN").map_elements(fdprod_format, return_dtype=pl.Utf8).alias("BIC"),
        pl.col("INTPLAN").map_elements(fddenom_format, return_dtype=pl.Utf8).alias("AMTIND"),
        pl.col("BRANCH").map_elements(statecd_format, return_dtype=pl.Utf8).alias("STATE"),
    ])

    _fd_raw = _fd_raw.with_columns(
        pl.when(pl.col("BIC").is_in(["42130", "42630"]))
          .then(pl.col("CUSTCD").map_elements(fdcustcd_format, return_dtype=pl.Utf8))
          .otherwise(pl.col("CUSTCD").map_elements(ifdcuscd_format, return_dtype=pl.Utf8))
          .alias("CUSTCODE")
    )

    # PURPOSE adjustment — dead code w.r.t. output (PURPOSE dropped by KEEP=),
    # replicated only for behavioral fidelity; does not affect BNM_FDWKLY output.
    _is_resident_purpose = pl.col("CUSTCODE").is_in(["77", "78", "95"])
    _fd_raw = _fd_raw.with_columns(
        pl.when(pl.col("BIC") == "42630")
          .then(
              pl.when(_is_resident_purpose & ~pl.col("PURPOSE").is_in(["1", "2", "3"]))
                .then(pl.lit("1"))
                .when(~_is_resident_purpose & ~pl.col("PURPOSE").is_in(["4", "5"]))
                .then(pl.lit("4"))
                .otherwise(pl.col("PURPOSE"))
          )
          .otherwise(pl.col("PURPOSE"))
          .alias("PURPOSE")
    )

    _fd_raw = _fd_raw.with_columns(
        pl.when(pl.col("ACCTTYPE").is_in([315, 394])).then(pl.lit("42132"))
          .when(pl.col("ACCTTYPE").is_in([397, 398])).then(pl.lit("42199"))
          .otherwise(pl.col("BIC"))
          .alias("BIC")
    )

    BNM_FDWKLY = _fd_raw.select([
        "BRANCH", "ACCTNO", "CUSTCODE", "NAME", "AMTIND", "ACCTTYPE", "OPENIND",
        "CURBAL", "BIC", "INTPAY", "STATE", "TERM", "INTPLAN", "MATDATE",
    ])

    del _fd_raw
    gc.collect()
    print(f"  BNM_FDWKLY rows: {len(BNM_FDWKLY):,}")

    # ========================================================================
    # STEP 2: BUILD BNM.UMA  (input: DEPOSIT.UMA)
    # DATA BNM.UMA(KEEP=BRANCH ACCTNO CUSTCODE NAME AMTIND OPENIND CURBAL BIC STATE);
    #   SET DEPOSIT.UMA(RENAME=(CUSTCODE=CUSTCD));
    #   IF PRODUCT = 297 THEN DO; CUSTCODE=PUT(CUSTCD,FDCUSTCD.); AMTIND='D'; END;
    #   ELSE DO; CUSTCODE=PUT(CUSTCD,IFDCUSCD.); AMTIND='I'; END;
    #   STATE = PUT(BRANCH, STATECD.);  BIC='42199';
    #   IF OPENIND = 'O' OR OPENIND = 'D' THEN OUTPUT;
    # ========================================================================
    print("\nStep 2: Building BNM_UMA...")

    con = duckdb.connect(database=":memory:")
    _uma_raw = con.execute(f"""
        SELECT
            CAST(BRANCH   AS INTEGER) AS BRANCH,
            CAST(ACCTNO   AS BIGINT)  AS ACCTNO,
            CAST(CUSTCODE AS INTEGER) AS CUSTCD,   -- RENAME=(CUSTCODE=CUSTCD)
            CAST(NAME     AS VARCHAR) AS NAME,
            CAST(PRODUCT  AS INTEGER) AS PRODUCT,
            CAST(OPENIND  AS VARCHAR) AS OPENIND,
            CAST(CURBAL   AS DOUBLE)  AS CURBAL
        FROM read_parquet('{UMA_SAS_CACHE.as_posix()}')
        WHERE OPENIND = 'O' OR OPENIND = 'D'
    """).pl()
    con.close()

    _uma_raw = _uma_raw.with_columns([
        pl.when(pl.col("PRODUCT") == 297)
          .then(pl.col("CUSTCD").map_elements(fdcustcd_format, return_dtype=pl.Utf8))
          .otherwise(pl.col("CUSTCD").map_elements(ifdcuscd_format, return_dtype=pl.Utf8))
          .alias("CUSTCODE"),
        pl.when(pl.col("PRODUCT") == 297).then(pl.lit("D")).otherwise(pl.lit("I")).alias("AMTIND"),
        pl.col("BRANCH").map_elements(statecd_format, return_dtype=pl.Utf8).alias("STATE"),
        pl.lit("42199").alias("BIC"),
    ])

    BNM_UMA = _uma_raw.select([
        "BRANCH", "ACCTNO", "CUSTCODE", "NAME", "AMTIND", "OPENIND", "CURBAL",
        "BIC", "STATE",
    ])

    del _uma_raw
    gc.collect()
    print(f"  BNM_UMA rows: {len(BNM_UMA):,}")
    print("==================================================")
    return BNM_FDWKLY, BNM_UMA
