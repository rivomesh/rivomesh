/* Db2 LUW 11.5.9. One connection per process. Credentials arrive only through stdin. */
#define DB2_FIXTURE_IMAGES
#include "db2_records.h"
#include <sqlcli1.h>
#include <sqlca.h>
static struct sqlca sqlca;
static char server[129], owner[129], relation[129];
static int space_id,object_id;
static void ok(void){
    if(sqlca.sqlcode==-551 || sqlca.sqlcode==-552 || sqlca.sqlcode==-1092) exit(23);
    if(sqlca.sqlcode!=0) exit(24);
}
#define DB2_SDK_POLL
#include "db2_page.h"

static void require(SQLRETURN result,int code) {
    if(!SQL_SUCCEEDED(result)) exit(code);
}
static void field(char *value,size_t cap) {
    if(!fgets(value,cap,stdin)) exit(20);
    char *nl=strchr(value,'\n');
    if(!nl || nl==value) exit(20);
    *nl=0;
}
int main(int argc,char **argv) {
    SQLHENV env;
    SQLHDBC dbc;
    SQLHSTMT stmt;
    char user[258], password[4098], sql[512], version[128];
    require(SQLAllocHandle(SQL_HANDLE_ENV,SQL_NULL_HANDLE,&env),21);
    require(SQLAllocHandle(SQL_HANDLE_DBC,env,&dbc),21);
    if(argc==2 && !strcmp(argv[1],"--check")) return 0;
    if(argc!=2) return 20;
    field(user,sizeof(user));
    field(password,sizeof(password));
    field(owner,sizeof(owner));
    field(relation,sizeof(relation));
    require(SQLSetConnectAttr(dbc,SQL_ATTR_LOGIN_TIMEOUT,(SQLPOINTER)10,0),21);
    require(SQLConnect(dbc,(SQLCHAR*)"RMLOG",SQL_NTS,(SQLCHAR*)user,SQL_NTS,
                       (SQLCHAR*)password,SQL_NTS),22);
    memset(password,0,sizeof(password));
    require(SQLSetConnectAttr(dbc,SQL_ATTR_AUTOCOMMIT,(SQLPOINTER)SQL_AUTOCOMMIT_ON,0),21);
    require(SQLGetInfo(dbc,SQL_DBMS_VER,version,sizeof(version),NULL),21);
    int major,minor,fix;
    if(sscanf(version,"%d.%d.%d",&major,&minor,&fix)!=3 || major!=11 || minor!=5 || fix<8) return 25;
    require(SQLAllocHandle(SQL_HANDLE_STMT,dbc,&stmt),21);
    strcpy(sql,"SELECT RTRIM(CURRENT SERVER), TBSPACEID, TABLEID FROM SYSCAT.TABLES "
               "WHERE TABSCHEMA=? AND TABNAME=? AND TYPE='T' AND DATACAPTURE='Y'");
    require(SQLPrepare(stmt,(SQLCHAR*)sql,SQL_NTS),23);
    SQLLEN n=SQL_NTS;
    require(SQLBindParameter(stmt,1,SQL_PARAM_INPUT,SQL_C_CHAR,SQL_VARCHAR,128,0,owner,sizeof(owner),&n),21);
    require(SQLBindParameter(stmt,2,SQL_PARAM_INPUT,SQL_C_CHAR,SQL_VARCHAR,128,0,relation,sizeof(relation),&n),21);
    require(SQLExecute(stmt),23);
    require(SQLFetch(stmt),26);
    require(SQLGetData(stmt,1,SQL_C_CHAR,server,sizeof(server),NULL),21);
    require(SQLGetData(stmt,2,SQL_C_SLONG,&space_id,sizeof(space_id),NULL),21);
    require(SQLGetData(stmt,3,SQL_C_SLONG,&object_id,sizeof(object_id),NULL),21);
    SQLFreeHandle(SQL_HANDLE_STMT,stmt);
    int rc=read_page(argv[1],"sdk");
    SQLEndTran(SQL_HANDLE_DBC,dbc,SQL_ROLLBACK);
    SQLDisconnect(dbc);
    SQLFreeHandle(SQL_HANDLE_DBC,dbc);
    SQLFreeHandle(SQL_HANDLE_ENV,env);
    return rc;
}
