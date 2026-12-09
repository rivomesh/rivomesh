package io.github.rivomesh.platform;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;

abstract class GlobalTaskStoreFixture {
    static final String TOKEN="global-control-test-token-at-least-32-bytes";
    static String key(int n){byte[] bytes=new byte[32];Arrays.fill(bytes,(byte)n);return Base64.getEncoder().encodeToString(bytes);}
    PlatformConfig config;SharedAccessStore access;GlobalTaskStore a,b;AccessControl.Principal admin;
    final String directory=UUID.randomUUID().toString();
    @BeforeEach void initialize()throws Exception{
        config=new PlatformConfig();config.authToken=TOKEN;config.cluster=new ClusterConfig();config.cluster.id="test";config.cluster.nodeId="a";config.cluster.sharedAccess=true;config.cluster.driver="org.h2.Driver";config.cluster.url="jdbc:h2:mem:global_"+UUID.randomUUID().toString().replace("-","")+";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1";config.cluster.username="sa";config.cluster.password="";
        access=new SharedAccessStore(config,AccountDirectory.configured(config),null,Collections.emptyMap());admin=AccountDirectory.authenticate(access.accounts(),"Bearer "+TOKEN);a=new GlobalTaskStore(config.cluster,access,key(1),null,100);b=new GlobalTaskStore(config.cluster,access,key(1),a.identity,100);
    }
    Connection connection()throws Exception{return DriverManager.getConnection(config.cluster.url,"sa","");}
}
