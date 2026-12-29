import io.github.rivomesh.cdc.HiveSqlClient;
class HiveFixtureSql {
    public static void main(String[] args) throws Exception {
        try(var hive=new HiveSqlClient(args[0],"hive","",210,65536,4*1024*1024)){
            for(String part:new String(System.in.readAllBytes(),java.nio.charset.StandardCharsets.UTF_8).split(";")){
                String statement=part.trim();
                if(statement.isEmpty()) continue;
                if(statement.startsWith("SELECT")){
                    hive.runStatement(statement,(rows,count)->{
                        while(rows.next()){
                            for(int i=1;i<=rows.getMetaData().getColumnCount();i++) {
                                if(i>1) System.out.print("\t");
                                System.out.print(rows.getString(i));
                            }
                            System.out.println();
                        }
                        return null;
                    });
                }else hive.execute(statement);
            }
        }
    }
}
