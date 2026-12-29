package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.NativeSnapshotProvider.Preview;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.params.ScanParams;
import java.util.*;
import java.nio.charset.StandardCharsets;

import static io.github.rivomesh.api.DataWorkspaceProvider.invalidRequest;

/** Scan one bounded page on one primary. Never connect to an address solely on the broker's say-so. */
final class RedisPrimaryScan {
    private record Node(String id, String address, boolean local, String slots) {}
    private RedisPrimaryScan() {}

    private static List<Node> primaries(Jedis seed) {
        List<Node> nodes=new ArrayList<>();
        for(String line:seed.clusterNodes().split("\\R")){
            String[] fields=line.trim().split(" +");
            if(fields.length<9)continue;
            var flags=Arrays.asList(fields[2].split(","));
            if(!flags.contains("master"))continue;
            nodes.add(new Node(fields[0],fields[1].split("[@,]")[0],flags.contains("myself"),
                    fields[6]+" "+fields[7]+" "+String.join(" ",Arrays.copyOfRange(fields,8,fields.length))));
        }
        nodes.sort(Comparator.comparing(Node::id));
        return nodes;
    }

    // Semicolon separated groups, each a comma separated list of exact trusted Redis URIs.
    private static String peer(String endpoint,Node node){
        if(node.local())return endpoint;
        String seed=RedisConnections.addressKey(endpoint);
        String dest=seed.substring(0,seed.indexOf("://")+3)+node.address()+"/0";
        for(String group:System.getenv().getOrDefault("RIVOMESH_REDIS_SCAN_NODES","").split(";")){
            var entries=Arrays.asList(group.split(","));
            if(entries.contains(seed)&&entries.contains(dest))return dest;
        }
        return null;
    }

    static Jedis forKey(String endpoint,String user,String password,String key) throws SyncFailure {
        var seed=RedisKeyValueWorkspace.connect(endpoint,user,password);
        if(key==null || System.getenv("RIVOMESH_REDIS_SCAN_NODES")==null)return seed;
        try{
            int slot=redis.clients.jedis.util.JedisClusterCRC16.getSlot(key);
            if("1".equals(RedisConnections.info(seed.info("cluster")).get("cluster_enabled"))){
                for(Node node:primaries(seed)){
                    if(node.local())continue;
                    for(String range:node.slots().split(" ",3)[2].split(" ")){
                        if(!range.matches("[0-9]+(-[0-9]+)?"))continue;
                        String[] bounds=range.split("-");
                        if(slot<Integer.parseInt(bounds[0])||slot>Integer.parseInt(bounds[bounds.length-1]))continue;
                        String uri=peer(endpoint,node);
                        if(uri==null)return seed;
                        seed.close();
                        return RedisKeyValueWorkspace.connect(uri,user,password);
                    }
                }
            }
        }catch(redis.clients.jedis.exceptions.JedisDataException denied){
            // ACL may grant local key access without granting discovery.
            return seed;
        }catch(RuntimeException failure){
            seed.close();
            throw failure;
        }
        return seed;
    }

    static Preview scan(Jedis seed,String endpoint,String user,String password,String cursor,ScanParams params,String type)
            throws SyncFailure {
        List<Node> nodes;
        try {
            if("0".equals(RedisConnections.info(seed.info("cluster")).get("cluster_enabled")))
                return page(seed,cursor,params,type,null,0,1);
            nodes=primaries(seed);
        } catch(redis.clients.jedis.exceptions.JedisDataException denied) {
            nodes=List.of();
        }
        if(nodes.isEmpty())return page(seed,cursor,params,type,"partial",0,1);
        String signature=UUID.nameUUIDFromBytes((RedisConnections.addressKey(endpoint)+nodes).getBytes(StandardCharsets.UTF_8)).toString();
        int index=0;
        if(!cursor.equals("0")){
            if(!cursor.matches("[a-f0-9-]{36}:[0-9]{1,5}:[0-9]{1,20}"))throw invalidRequest();
            String[] parts=cursor.split(":");
            index=Integer.parseInt(parts[1]);
            if(!parts[0].equals(signature)||index>=nodes.size())
                return marker("0","drift");
            cursor=parts[2];
        }
        Node node=nodes.get(index);
        if(node.local())return page(seed,cursor,params,type,signature,index,nodes.size());
        String address=peer(endpoint,node);
        String next=next(signature,index,nodes.size(),"0");
        if(address==null)return marker(next,"partial");
        try(var remote=RedisKeyValueWorkspace.connect(address,user,password)){
            if(primaries(remote).stream().noneMatch(n->n.local()&&n.id().equals(node.id())))return marker("0","drift");
            return page(remote,cursor,params,type,signature,index,nodes.size());
        }catch(redis.clients.jedis.exceptions.JedisException unavailable){
            return marker(next,"partial");
        }
    }

    private static Preview marker(String cursor,String scope){
        return new Preview(List.of("cursor","key","scope"),List.of(Arrays.asList(cursor,null,scope)),false);
    }

    private static String next(String signature,int index,int count,String cursor){
        if(signature==null||signature.equals("partial"))return cursor;
        if(cursor.equals("0")&&++index==count)return "0";
        return signature+":"+index+":"+cursor;
    }

    private static Preview page(Jedis db,String cursor,ScanParams params,String type,String signature,int index,int count)
            throws SyncFailure {
        if(!cursor.matches("[0-9]{1,20}"))throw invalidRequest();
        // Older servers and proxies may reject SCAN TYPE. Filter one bounded page,
        // preserving the original cursor even if none of this page's keys match.
        var result=db.scan(cursor,params);
        if(result.getResult().size()>200)throw RedisKeyValueWorkspace.refused("SQL_WORKSPACE_RESPONSE_LIMIT");
        List<String> keys=result.getResult();
        if(type!=null && !keys.isEmpty()){
            List<String> matches=new ArrayList<>();
            try(var pipeline=db.pipelined()){
                var replies=keys.stream().map(pipeline::type).toList();
                pipeline.sync();
                for(int i=0;i<keys.size();i++)
                    if(type.equals(replies.get(i).get()))matches.add(keys.get(i));
            }
            keys=matches;
        }
        String after=next(signature,index,count,result.getCursor());
        String scope="partial".equals(signature)?"partial":(index+1)+"/"+count;
        List<List<String>> rows=new ArrayList<>();
        for(String key:keys.isEmpty()?Collections.<String>singletonList(null):keys){
            String name=key==null?null:Preview.clipCell(key);
            rows.add(signature==null?Arrays.asList(after,name):Arrays.asList(after,name,scope));
        }
        return new Preview(signature==null?List.of("cursor","key"):List.of("cursor","key","scope"),rows,false);
    }
}
