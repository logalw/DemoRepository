/* stand-in for the SAS sample library and the ADLS caslib, so the DATA steps run on their own */
libname sampsio "%sysfunc(pathname(work))";
libname adls "%sysfunc(pathname(work))";
data sampsio.hmeq;
   input Bad Loan Mortdue Value Reason $ Job $ YoJ Derog Delinq CLAge nInq CLNo DebtInc;
   datalines;
1 1100 25860 39025 HomeImp Other 10.5 0 0 94.37 1 9 .
0 2300 70053 68400 HomeImp Other 7 0 2 121.83 0 14 .
0 4500 40000 55000 DebtCon Office 4 0 0 150.2 2 20 33.1
1 5600 60100 75000 DebtCon Mgr 2 1 1 80.5 3 8 41.2
0 7000 80000 120000 DebtCon ProfExe 12 0 0 200.1 0 25 29.4
0 8100 45000 62000 HomeImp Sales 1 0 0 60.0 1 5 38.8
1 9900 30000 41000 HomeImp Other 3 2 3 99.9 4 6 45.5
0 12000 90000 150000 DebtCon Mgr 15 0 0 250.4 1 30 27.3
;
run;

data adls.hmeq_train adls.hmeq_test ;
   length RECORD_PK 8 ;
   set sampsio.hmeq ;
   record_pk+1 ;
   if _n_<=4172 then output adls.hmeq_train ;
   else output adls.hmeq_test ;
run ;

data adls.hmeq_prod(drop=i) ;
   length RECORD_PK 8 ;
   set sampsio.hmeq ;
   do i=1 to 2 ;
      record_pk+1 ;
      output ;
   end ;
run ;
proc print data=adls.hmeq_prod(obs=5); run;
