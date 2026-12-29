/* Layout shared by the SDK fixture and its offline test on little-endian LUW. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <db2ApiDf.h>
#include <sqlutil.h>
static char buffer[1024*1024];
static void records(size_t bytes,unsigned count) {
    if(bytes>sizeof(buffer)) exit(2);
    size_t at=0;
    for(unsigned i=0;i<count;i++){
        db2ReadLogFilterData f;
        if(bytes-at<sizeof(f)+40) exit(2);
        memcpy(&f,buffer+at,sizeof(f));
        at+=sizeof(f);
        unsigned char *r=(unsigned char *)buffer+at;
        unsigned int size;
        unsigned short type;
        memcpy(&size,r,4);
        memcpy(&type,r+4,2);
        if(size<40 || size>bytes-at || f.sqlcode<0) exit(3);
        if(type==0x4e && (size<41 || (r[40]==1 && size<46))) exit(3);
        printf("%llu/%llu ",(unsigned long long)f.recordLRIType1.part1,
               (unsigned long long)f.recordLRIType1.part2);
        for(int n=32;n<38;n++) printf("%02x",r[n]);
        printf(" %04x %u",type,(type==0x4e && size>=46 && r[40]==1)?r[41]:0);
#ifdef DB2_FIXTURE_IMAGES
        putchar(' ');
        if(type==0x4e) {
            for(unsigned int j=40;j<size;j++) printf("%02x",r[j]);
        } else putchar('-');
#endif
        putchar('\n');
        at+=size;
    }
    if(at!=bytes) exit(3);
}
