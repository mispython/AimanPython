==================== PBB ====================

LIBNAME LN_ENRH '/sas/ln/dwh/enrichment';
LIBNAME STG	'/sas/ln/dwh/staging';

/*GET LNCOMM*/
DATA LNNOTE;
	SET LN_ENRH.ENRH_LN_NOTE_D&REPTDAY;
	IF ENTITY_CD NE 'PIBB';
	KEEP ACCTNO COMMNO;
RUN;
PROC SORT DATA=LNNOTE NODUPKEY; BY ACCTNO COMMNO;RUN; 
       
DATA LNCOMM;
	SET STG.STG_LN_COMTFILE;

	KEEP ACCTNO COMMNO CUSEDAMT;
RUN;
PROC SORT DATA=LNCOMM; BY ACCTNO COMMNO;RUN;                                           

DATA LNCOMM;                                         
   MERGE LNCOMM(IN=A) LNNOTE(IN=B); 
   BY ACCTNO COMMNO;       
   IF A AND B THEN OUTPUT;                                
   IF A AND NOT B THEN DO;                                
      IF (2000000000<=ACCTNO<=2899999999) OR              
         (8000000000<=ACCTNO<=8899999999) THEN OUTPUT;    
   END;                                                   
RUN;
PROC SORT DATA=LNCOMM; BY ACCTNO COMMNO;RUN;  

/*END LNCOMM*/




-------------------------------------------------------------------

==================== PIBB ====================

LIBNAME LN_ENRH '/sas/ln/dwh/enrichment';
LIBNAME STG	'/sas/ln/dwh/staging';

/*GET LNCOMM*/
DATA LNNOTE;
	SET LN_ENRH.ENRH_LN_NOTE_D&REPTDAY;
	IF ENTITY_CD EQ 'PIBB';
	KEEP ACCTNO COMMNO;
RUN;
PROC SORT DATA=LNNOTE NODUPKEY; BY ACCTNO COMMNO;RUN; 
       
DATA LNCOMM;
	SET STG.STG_LN_COMTFILE;

	KEEP ACCTNO COMMNO CUSEDAMT;
RUN;
PROC SORT DATA=LNCOMM; BY ACCTNO COMMNO;RUN;                                           

DATA LNCOMM;                                         
   MERGE LNCOMM(IN=A) LNNOTE(IN=B); 
   BY ACCTNO COMMNO;       
   IF A AND B THEN OUTPUT;                                
   IF A AND NOT B THEN DO;                                
      IF (2900000000<=ACCTNO<=2999999999) OR
         (8900000000<=ACCTNO<=8999999999)THEN OUTPUT;   
   END;                                                   
RUN;
PROC SORT DATA=LNCOMM; BY ACCTNO COMMNO;RUN;  

/*END LNCOMM*/
