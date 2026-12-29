/* Exercise the shared SDK loop without a Db2 installation. This is not an ABI test. */
#define DB2_FIXTURE_IMAGES
#include "db2_records.h"
typedef struct { unsigned long long part1,part2; } db2LRI;
typedef struct { db2LRI nextStartLRI; unsigned logBytesWritten,logRecsWritten; } db2ReadLogInfoStruct;
typedef struct {
    int iCallerAction,iFilterOption;
    db2LRI *piStartLRI,*piEndLRI;
    char *poLogBuffer;
    unsigned iLogBufferSize;
    db2ReadLogInfoStruct *poReadLogInfo;
} db2ReadLogStruct;
enum { DB2READLOG_QUERY, DB2READLOG_READ, DB2READLOG_FILTER_ON, db2Version1010, SQLU_RLOG_READ_TO_CURRENT };
struct status { int sqlcode; };
static struct status sqlca;
static unsigned chunk;
#ifdef CONTINUOUS
static unsigned head;
#else
static void check(void) { if(sqlca.sqlcode<0) exit(9); }
#endif
static void db2ReadLog(int version, db2ReadLogStruct *req, struct status *state) {
    db2ReadLogInfoStruct *info=req->poReadLogInfo;
#ifdef CONTINUOUS
    if(req->iCallerAction==DB2READLOG_QUERY){
        info->nextStartLRI=(db2LRI){7,head};
        return;
    }
#endif
    db2LRI cursor=*req->piStartLRI;
    unsigned at=0;
    for(unsigned i=0;i<chunk;i++){
        db2ReadLogFilterData prefix;
        unsigned size;
        if(fread(&prefix,sizeof(prefix),1,stdin)!=1 ||
           prefix.recordLRIType1.part1!=cursor.part1 || prefix.recordLRIType1.part2!=cursor.part2 ||
           fread(&size,sizeof(size),1,stdin)!=1 || size<40 || size>req->iLogBufferSize-at-sizeof(prefix)) exit(9);
        memcpy(req->poLogBuffer+at,&prefix,sizeof(prefix));
        at+=sizeof(prefix);
        memcpy(req->poLogBuffer+at,&size,sizeof(size));
        if(fread(req->poLogBuffer+at+4,1,size-4,stdin)!=size-4) exit(9);
        at+=size;
        cursor.part2++;
    }
    info->nextStartLRI=cursor;
    info->logBytesWritten=at;
    info->logRecsWritten=chunk;
    state->sqlcode=cursor.part2==req->piEndLRI->part2 ? SQLU_RLOG_READ_TO_CURRENT : 0;
}
#ifdef CONTINUOUS
static const char *server="fixture", *owner="FIXTURE", *relation="EVENTS";
static int space_id=3, object_id=7;
static void ok(void) { if(sqlca.sqlcode) exit(9); }
#include "db2_page.h"
int main(int argc,char **argv) {
    if(argc!=4) return 9;
    chunk=1;
    head=atoi(argv[1]);
    return read_page(argv[3],argv[2]);
}
#else
#include "db2_read_range.h"
int main(int argc,char **argv) {
    if(argc!=2 || (strcmp(argv[1],"1") && strcmp(argv[1],"7"))) return 9;
    chunk=atoi(argv[1]);
    puts("RANGE");
    read_range((db2LRI){7,0},(db2LRI){7,7},argv[1]);
    return 0;
}
#endif
