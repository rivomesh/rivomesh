#include "db2_records.h"
/* SDK-native prefix layout, synthetic records. Deliberately cross the signed LRI boundary. */
static void replay(void) {
    const unsigned long long offsets[]={9223372036854775807ULL,9223372036854775821ULL,0,17,19,23,29};
    const unsigned char units[]={10,10,11,11,12,12,12};
    const unsigned char types[]={0x4e,0x84,0x4e,0x41,0x4e,0x4e,0x84};
    const unsigned char ops[]={165,0,163,0,163,161,0};
    size_t at=0;
    for(int i=0;i<7;i++){
        db2ReadLogFilterData f={0};
        f.recordLRIType1.part1=i<2?7:8;
        f.recordLRIType1.part2=offsets[i];
        memcpy(buffer+at,&f,sizeof(f));
        at+=sizeof(f);
        unsigned char *r=(unsigned char *)buffer+at;
        r[0]=46;
        r[4]=types[i];
        r[37]=units[i];
        r[40]=1;
        r[41]=ops[i];
        at+=46;
    }
    puts("RANGE");
    records(at,7);
}
int main(int argc,char **argv){
    if(argc==2 && !strcmp(argv[1],"replay")){ replay(); replay(); return 0; }
    db2ReadLogFilterData prefix={0};
    prefix.recordLRIType1.part1=7;
    prefix.recordLRIType1.part2=29;
    memcpy(buffer,&prefix,sizeof(prefix));
    unsigned char *record=(unsigned char *)buffer+sizeof(prefix);
    record[0]=46;
    record[4]=0x4e;
    record[32]=0xab;
    record[40]=1;
    record[41]=161;
    if(argc>1 && !strcmp(argv[1],"payload")) record[0]=45;
    if(argc>1 && !strcmp(argv[1],"trailing")) record[0]=46;
    records(sizeof(prefix)+(argc==1?46:!strcmp(argv[1],"trailing")?47:45),1);
    return 0;
}
