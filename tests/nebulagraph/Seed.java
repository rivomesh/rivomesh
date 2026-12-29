package io.github.rivomesh.nebula;

import io.github.rivomesh.api.NativeSnapshotProvider.Login;

/** Run only against the fresh isolated containers in live.sh. */
final class Seed {
    interface Action { void execute() throws Exception; }
    static void await(Action action) throws Exception {
        for (int i=0;;i++) {
            try { action.execute(); return; }
            catch(Exception error) {if(i>=45)throw error;Thread.sleep(2000);}
        }
    }
    public static void main(String[] args) throws Exception {
        var login=new Login("nebula://127.0.0.1:"+Integer.parseInt(args[0]),"root","nebula",null);
        if(!args[1].matches("rm-ng-[a-f0-9]{12}-storaged"))throw new IllegalArgumentException();
        await(()->{try(var g=new GraphSession(login)){g.run("SHOW SPACES");}});
        try(var g=new GraphSession(login)){
            g.run("ADD HOSTS \""+args[1]+"\":9779");
            for(String space:new String[]{"lab","dst","mirror"}){
                await(()->g.run("CREATE SPACE IF NOT EXISTS "+space+"(partition_num=1,replica_factor=1,vid_type=FIXED_STRING(64))"));
                await(()->g.use(space));
                if(space.equals("lab")){
                    g.run("CREATE TAG person(name string, age int)");
                    g.run("CREATE EDGE knows(label string)");
                    g.run("CREATE TAG rm_feed_tag_person(payload string)");
                }else {
                    g.run("CREATE TAG rm_row(payload string)");
                    await(()->GraphSink.identity(g,space));
                }
            }
            g.use("lab");
            await(()->g.run("INSERT VERTEX person(name,age) VALUES \"a\":(\"Ada\",30),\"b\":(\"Bob\",42)"));
            await(()->g.run("INSERT EDGE knows(label) VALUES \"a\"->\"b\"@1:(\"knows\")"));
        }
    }
}
