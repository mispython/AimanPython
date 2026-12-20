============================================================
EIBDLCRM - BNM LCR Reporting (Conventional Banking)
============================================================

NOTE: KALMLIQ logic lives in kalmliq.py (separate module,
      mirrors the original %INC PGM(KALMLIQ) SAS structure)
      - Reading from BNMK.K1TBL{mon}{week} and BNMK.K3TBL{mon}{week}
      - Using hardcoded FX rates
      - Column names normalized to lowercase on read
============================================================

Report Date: 19/12/2026
Week: 3, Month: 12
Expected K1/K3 files: k1tbl123.sas7bdat / k3tbl123.sas7bdat
Expected UTSAS files: utms261219.sas7bdat, utfx261219.sas7bdat, utrp261219.sas7bdat

============================================================
LOADING INPUTS
============================================================

1. FX Rates (HARDCODED)...
  Loaded 10 currencies: ['MYR', 'USD', 'SGD', 'HKD', 'AUD', 'JPY', 'XAU', 'GBP', 'EUR', 'CNY']

2. Loading WALK.TXT and TEMPL.TXT...
    Using WALK file: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDLCRM/walk/DAILY_NLF_20261219
    Read 73 records from DAILY_NLF_20261219
    NOTE: LCRCDGL format lookup not populated - 'item' will be blank for all WALK records until ITEM_LOOKUP is filled in.
  No TEMPL.TXT files found in /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDLCRM/list
  WALK: 73 records
  TEMPL: 0 records

3. Processing KALMLIQ (build_kalmliq: K1TBL + K3TBL)...
    [_build_k1tbl] reading /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDLCRM/bnmk/k1tbl123.sas7bdat
    [sas7bdat reader] k1tbl123.sas7bdat: 7199 rows
    [_build_k1tbl] columns: ['REPTDATE', 'GWAB', 'GWAN', 'GWAS', 'GWAPP', 'GWACS', 'GWBALA', 'GWBALC', 'GWPAIA', 'GWPAIC', 'GWSHN', 'GWCTP', 'GWACT', 'GWACD', 'GWSAC', 'GWNANC', 'GWCNAL', 'GWCCY', 'GWCNAR', 'GWCNAP', 'GWDIAA', 'GWDIAC', 'GWCIAA', 'GWCIAC', 'GWRATD', 'GWRATC', 'GWDIPA', 'GWDIPC', 'GWCIPA', 'GWCIPC', 'GWPL1D', 'GWPL2D', 'GWPL1C', 'GWPL2C', 'GWPALA', 'GWPALC', 'GWDLP', 'GWDLR', 'GWSDT', 'GWRDT', 'GWRRT', 'GWPDT', 'GWPRT', 'GWPCM', 'GWMOTC', 'GWMRTC', 'GWMRT', 'GWMDT', 'GWMCM', 'GWMWM', 'GWMVT', 'GWMVTS', 'GWSRC', 'GWUC1', 'GWUC2', 'GWC2R', 'GWAMAP', 'GWEXR', 'GWOPT', 'GWOCY', 'GWCBD']
    [_build_k1tbl] rows: 7199
    [_build_k1tbl] GWMDT sample: [None, datetime.date(2026, 8, 3), datetime.date(2026, 8, 3)]
    [_build_k1tbl] GWMDT dtype: Date
    [_build_k1tbl] after filter GWMVT='P': 7184
    [_build_k1tbl] emitted rows: 4785
    [_build_k3tbl] reading /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDLCRM/bnmk/k3tbl123.sas7bdat
    [sas7bdat reader] k3tbl123.sas7bdat: 20171 rows
    [_build_k3tbl] columns: ['REPTDATE', 'UTSTY', 'UTREF', 'UTDLP', 'UTDLR', 'UTSMN', 'UTCUS', 'UTCLC', 'UTCTP', 'UTFCV', 'UTIDT', 'UTLCD', 'UTNCD', 'UTMDT', 'UTCBD', 'UTCPR', 'UTQDS', 'UTPCP', 'UTAMOC', 'UTDPF', 'UTAICT', 'UTAICY', 'UTAIT', 'UTDPET', 'UTDPEY', 'UTDPE', 'UTASN', 'UTOSD', 'UTCA2', 'UTSAC', 'UTCNAP', 'UTCNAR', 'UTCNAL', 'UTCCY', 'UTAMTS', 'MATDT', 'ISSDT', 'DDATE', 'XDATE']
    [_build_k3tbl] rows: 20171
    [_build_k3tbl] MATDT sample: [None, datetime.date(2032, 7, 30), datetime.date(2028, 8, 7)]
    [_build_k3tbl] MATDT dtype: Date
    [_build_k3tbl] emitted rows: 1498
    [build_kalmliq] ktbl rows: 12566
    [sas7bdat reader] k1tbl123.sas7bdat: 7199 rows
    [sas7bdat reader] k3tbl123.sas7bdat: 20171 rows
  KTBLALL rows: 12,566
  Total treasury records: 12,566

4. Processing DCIWH.DCID...
  No DCI files found
  DCI records: 0

5. Processing CIS.CUSTDLY (parquet)...
  Using CIS file: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDLCRM/cis/year=2026/month=12/day=19/CIS_CUST_DAILY.parquet
    Successfully read: CIS_CUST_DAILY.parquet (33514029 rows, 99 columns)
    CIS equity rows after filter: 18116
  CIS records: 18,102

6. Processing EQUA.UTMS/UTFX/UTRP...
  Looking for UTSAS files in: /sas/python/virt_edw/Data_Warehouse/MIS/XMIS/input/prod/EIBDLCRM/equa
    RPTDT format: 261219 (261219)
    Total files in directory: 3
    First 20 files:
      - utfx261219.sas7bdat
      - utms261219.sas7bdat
      - utrp261219.sas7bdat

    Looking for utms files...
      Pattern 'utms261219.sas7bdat' matched 1 file(s):
        - utms261219.sas7bdat
      Using: utms261219.sas7bdat
    Successfully read: utms261219.sas7bdat (20096 rows, 99 columns)
      Columns in utms261219.sas7bdat (99): ['branch', 'dealref', 'dealtype', 'portref', 'depotid', 'depotfd', 'custno', 'custloc', 'custname', 'custeqno', 'custeqtp', 'custacc', 'custid', 'custfiss', 'secno', 'currency', 'sectype', 'secdesc', 'secissr', 'issrloc', 'issrname', 'issracpn', 'issreqtp', 'issracc', 'issrid', 'issrtp2', 'couponrt', 'capvalue', 'dealdesc', 'faltvalu', 'facevalu', 'capprice', 'discquot', 'saledp', 'tranno', 'trantype', 'qtyldmat', 'custanal', 'custsana', 'custresc', 'custprtc', 'custrskc', 'issrprat', 'issrarat', 'dealrcd', 'brokrcd', 'brokamt', 'sundref', 'intacr', 'acprft', 'acprftys', 'amtacrin', 'camtowne', 'amtowned', 'bookvalu', 'discprm', 'mrktvalu', 'discpltd', 'discprtd', 'undiscpr', 'discprmn', 'discprpf', 'orgdisc', 'yieldmat', 'porttype', 'baserate', 'capflat', 'coupfreq', 'couprate', 'coupspre', 'issrsund', 'issrresc', 'issrprtc', 'issracpt', 'intbear', 'issprice', 'isssize', 'priceind', 'seclegcd', 'secorgcd', 'mrktmkr1', 'stdsecdc', 'race', 'busdate', 'trddate', 'valudate', 'matdate', 'issdate', 'lstcpndt', 'nxtcpndt', 'cstlc', 'cltlc', 'deal_folder', 'reval_accrued_amt', 'type_of_deal', 'fo_deal_id', 'unrealise_profit_loss', 'exp_credit_loss', 'capital_instrument_type']
      Added 20096 records from utms261219.sas7bdat

    Looking for utfx files...
      Pattern 'utfx261219.sas7bdat' matched 1 file(s):
        - utfx261219.sas7bdat
      Using: utfx261219.sas7bdat
    Successfully read: utfx261219.sas7bdat (6061 rows, 39 columns)
      Columns in utfx261219.sas7bdat (39): ['branch', 'dealtype', 'dealref', 'applcode', 'basictyp', 'custno', 'custloc', 'custname', 'custeqno', 'custeqtp', 'custacc', 'custid', 'custfiss', 'movetype', 'movesub', 'purchcur', 'salescur', 'amtpay', 'mmpriamt', 'amtrecei', 'exchrate', 'custanal', 'custsana', 'custresc', 'custprtc', 'custrskc', 'custgrp', 'dealcode', 'brokrcd', 'brokamt', 'intlsnbd', 'totint', 'optdeal', 'custpart', 'race', 'mayeqamt', 'busdate', 'strtdate', 'matdate']
      Added 6061 records from utfx261219.sas7bdat

    Looking for utrp files...
      Pattern 'utrp261219.sas7bdat' matched 1 file(s):
        - utrp261219.sas7bdat
      Using: utrp261219.sas7bdat
    Successfully read: utrp261219.sas7bdat (66 rows, 79 columns)
      Columns in utrp261219.sas7bdat (79): ['branch', 'dealtype', 'dealref', 'portref', 'depotid', 'custno', 'custloc', 'custname', 'custeqno', 'custeqtp', 'custacc', 'custid', 'custfiss', 'secno', 'currency', 'sectype', 'secdesc', 'secissr', 'issrloc', 'issrname', 'issracpn', 'issreqtp', 'issracc', 'issrid', 'issrtp2', 'pchpric', 'salepric', 'cernvalu', 'certpchp', 'cersalep', 'trantype', 'facevalu', 'tpchproc', 'tsalproc', 'rpintrat', 'custanal', 'custsana', 'custresc', 'custprtc', 'custrskc', 'brokrcd', 'brokamt', 'porttype', 'origport', 'baserate', 'capflat', 'coupfreq', 'couprate', 'coupspre', 'issranal', 'issrsund', 'issrresc', 'issrprtc', 'issracpt', 'issprice', 'seclegcd', 'secorgcd', 'stdpoors', 'mrktmkr1', 'rrepref', 'rrbrpamt', 'rrsosamt', 'curowamt', 'curboamt', 'intacrdt', 'custpart', 'custfutu', 'indprc', 'indyld', 'busdate', 'reposrtd', 'repomatd', 'dealdate', 'issdate', 'matdate', 'nxtcpndt', 'lstcpndt', 'tpchproc_fcy', 'tsalproc_fcy']
      Added 66 records from utrp261219.sas7bdat

    Total UTSAS records: 26,223
  UTSAS records: 26,200

7. Processing LCR.FD/SA/CA/FCYCA...
  Banking records: 0

8. Processing CISDP/CISCA.DEPOSIT...
    Successfully read: cisr1sa261219.sas7bdat (8152700 rows, 6 columns)
    [cisr1sa] 6,725,834 rows with SECCUST=901 (+6,725,834 new accounts)
    Successfully read: cisr1fd261219.sas7bdat (2684641 rows, 6 columns)
    [cisr1fd] 1,876,778 rows with SECCUST=901 (+1,876,778 new accounts)
    Successfully read: cisr1ca261219.sas7bdat (1228023 rows, 6 columns)
    [cisr1ca] 1,118,269 rows with SECCUST=901 (+1,118,269 new accounts)
  CIS info records: 9,720,881

9. Processing LIST.LCR_ECP...
  ECP records: 0

============================================================
PROCESSING DATA
============================================================

Combined treasury + DCI: 12,566 records
Enhanced treasury: 12,566 records
Enhanced banking: 0 records

Applying insurance split...
Banking after insurance split: 0 records

Total records before consolidation: 12,566

Consolidating...
  Consolidated to 126 BNM code x currency combinations

Generating LCR report (text format)...
  ✓ lcr19.txt: 12 items x 4 columns

============================================================
SUMMARY
============================================================

Total: RM 291,720,516K

By Source:
  k1tbl: RM 161,137,078K
  k3tbl: RM 130,583,438K

============================================================
✓ EIBDLCRM Complete
============================================================
