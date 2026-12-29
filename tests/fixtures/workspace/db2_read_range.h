static void read_range(db2LRI start, db2LRI end, const char *path) {
    FILE *pages=fopen(path,"wx");
    if(!pages) exit(8);
    db2ReadLogInfoStruct info = {0};
    db2ReadLogStruct req = {0};
    req.iCallerAction=DB2READLOG_READ;
    req.piStartLRI=&start;
    req.piEndLRI=&end;
    req.poLogBuffer=buffer;
    req.iLogBufferSize=sizeof(buffer);
    req.iFilterOption=DB2READLOG_FILTER_ON;
    req.poReadLogInfo=&info;
    for(int page=0;page<64;page++){
        db2ReadLog(db2Version1010,&req,&sqlca);
        check();
        db2LRI next=info.nextStartLRI;
        if(sqlca.sqlcode==SQLU_RLOG_READ_TO_CURRENT) next=end;
        if(info.logRecsWritten && fprintf(pages,"%llu/%llu %llu/%llu %u\n",
                (unsigned long long)start.part1,(unsigned long long)start.part2,
                (unsigned long long)next.part1,(unsigned long long)next.part2,
                (unsigned)info.logRecsWritten)<0) exit(8);
        records(info.logBytesWritten,info.logRecsWritten);
        if(sqlca.sqlcode==SQLU_RLOG_READ_TO_CURRENT || !info.logRecsWritten) {
            printf("%llu/%llu\n",(unsigned long long)end.part1,(unsigned long long)end.part2);
            if(fclose(pages) || fflush(stdout) || ferror(stdout)) exit(8);
            return;
        }
        start=info.nextStartLRI;
    }
    exit(4);
}
