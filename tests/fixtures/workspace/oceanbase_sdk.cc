#include <cstdio>
#include <cstdlib>
#include <string>
#include <fstream>
#include <map>
#include "libobcdc/libobcdc.h"
using namespace oceanbase::libobcdc;
using namespace oceanbase::logmessage;
int main(int argc,char **argv){
  bool follow=argc==4 && std::string(argv[3])=="--follow";
  if(argc!=3 && !follow) return 1;
  // libobcdc redirects stdout during init. Keep fixture data separate from vendor logs.
  FILE *result=fopen("events","wx");
  if(!result) return 2;
  ObCDCFactory factory;
  auto *cdc=factory.construct_obcdc();
  if(!cdc) return 2;
  std::ifstream config(argv[1]);
  std::map<std::string,std::string> settings;
  std::string line;
  while(std::getline(config,line)){
    auto pos=line.find('=');
    if(pos==std::string::npos || !pos || !settings.emplace(line.substr(0,pos),line.substr(pos+1)).second) return 3;
  }
  if(!config.eof() || settings.empty()) return 3;
  if(cdc->init_with_start_tstamp_usec(settings,strtoull(argv[2],nullptr,10)) || cdc->launch()) return 3;
  int commits=0;
  while(follow || commits<3){
    ICDCRecord *r=nullptr;
    uint64_t tenant=0;
    int32_t version=0;
    int rc=cdc->next_record(&r,version,tenant,30000000);
    if(rc||!r) {fprintf(stderr,"read %d\n",rc);return 4;}
    int type=r->recordType();
    if(follow && type==4){
      if(fputs("HEARTBEAT\n",result)==EOF || fflush(result)) return 5;
      cdc->release_record(r);
      continue;
    }
    if(follow && type==8) return 8;
    fprintf(result,"EVENT %d %llu %llu",type,(unsigned long long)tenant,
      (unsigned long long)r->getTimestamp()*1000000000ULL+r->getNanoTimestamp());
    if(type!=6 && type!=7) fprintf(result," %s %s",r->dbname()?r->dbname():"-",r->tbname()?r->tbname():"-");
    if(type>=0&&type<=2){
      for(int side=0;side<2;side++){
        unsigned n=0;
        auto *cols=side?r->newCols(n):r->oldCols(n);
        if(n>3 || (n && !cols)) return 6;
        fprintf(result," %u",n);
        for(unsigned i=0;i<n;i++){
          if(cols[i].buf_used_size>32 || (!cols[i].buf && cols[i].buf_used_size)) return 7;
          if(!cols[i].buf_used_size){ fprintf(result,cols[i].buf?" EMPTY":" NULL"); continue; }
          fprintf(result," ");
          for(size_t j=0;j<cols[i].buf_used_size;j++)fprintf(result,"%02x",(unsigned char)cols[i].buf[j]);
        }
      }
    }
    if(fputc(10,result)==EOF || fflush(result)) return 5;
    if(!follow && type==ECOMMIT) commits++;
    cdc->release_record(r);
  }
  fclose(result);
  cdc->stop();
  factory.deconstruct(cdc);
}
