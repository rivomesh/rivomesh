/* One private checkpoint per disposable instance, never a portable SDK encoding. */
#include <stdio.h>
#include <string.h>

static int store_bounds(const db2LRI *bounds) {
    FILE *file=fopen("fixture.lri","wbx");
    if(!file) return 0;
    int ok=fwrite(bounds,sizeof(*bounds),2,file)==2;
    return fclose(file)==0 && ok;
}
static int load_bounds(db2LRI *bounds) {
    FILE *file=fopen("fixture.lri","rb");
    if(!file) return 0;
    db2LRI tmp[2];
    int ok=fread(tmp,sizeof(*tmp),2,file)==2 && fgetc(file)==EOF && !ferror(file);
    if(fclose(file) || !ok) return 0;
    memcpy(bounds,tmp,sizeof(tmp));
    return 1;
}
