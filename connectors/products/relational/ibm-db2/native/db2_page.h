/* One page per poll. The SDK owns all coordinates, including the idle frontier. */
static int read_page(const char *request,const char *chain) {
    db2ReadLogInfoStruct info={0};
    db2ReadLogStruct req={0};
    req.iCallerAction=DB2READLOG_QUERY;
    req.iFilterOption=DB2READLOG_FILTER_ON;
    req.poReadLogInfo=&info;
#ifdef DB2_SDK_POLL
    db2ReadLog(db2Version11580,&req,&sqlca);
    ok();
    char generation[128];
    snprintf(generation,sizeof(generation),"sdk-%u-%llu-%llu",(unsigned)info.timeOfLRIReuse,
             (unsigned long long)info.firstReusedLRI.part1,(unsigned long long)info.firstReusedLRI.part2);
    chain=generation;
    /* A QUERY on older clients may not populate the exclusive end. Never start at zero. */
    if(!info.nextStartLRI.part1 && !info.nextStartLRI.part2) return 24;
#else
    db2ReadLog(db2Version1010,&req,&sqlca);
    ok();
#endif
    db2LRI head=info.nextStartLRI, start=head, next=head;
    unsigned count=0;
    size_t bytes=0;
    if(strcmp(request,"HEAD")) {
        unsigned long long high,low;
        char extra;
        if(sscanf(request,"%llu/%llu%c",&high,&low,&extra)!=2) return 2;
        start.part1=high;
        start.part2=low;
        if(high>head.part1 || (high==head.part1 && low>head.part2)) return 3;
        if(high!=head.part1 || low!=head.part2) {
            req.iCallerAction=DB2READLOG_READ;
            req.piStartLRI=&start;
            req.piEndLRI=&head;
            req.poLogBuffer=buffer;
            req.iLogBufferSize=sizeof(buffer);
            db2ReadLog(db2Version1010,&req,&sqlca);
            if(sqlca.sqlcode!=SQLU_RLOG_READ_TO_CURRENT) ok();
            if(sqlca.sqlcode!=SQLU_RLOG_READ_TO_CURRENT) next=info.nextStartLRI;
            count=info.logRecsWritten;
            bytes=info.logBytesWritten;
            if(!count) return 4;
        }
    }
    printf("%s %s %s %s %d %d %llu/%llu %llu/%llu %u\n",server,owner,relation,chain,
        space_id,object_id,(unsigned long long)head.part1,(unsigned long long)head.part2,
        (unsigned long long)next.part1,(unsigned long long)next.part2,count);
    records(bytes,count);
    return fflush(stdout) || ferror(stdout);
}
