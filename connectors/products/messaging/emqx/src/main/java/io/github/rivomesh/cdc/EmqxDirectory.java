package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.*;
import io.github.rivomesh.api.MessageDirectory.*;
import io.github.rivomesh.api.MessageSourceProvider.Login;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** A management-only login. Never reuse MQTT credentials for HTTP. */
final class EmqxDirectory {
    private static final ObjectMapper JSON = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final int LIMIT = 50;
    private static final int MAX_BYTES = 1048576;
    private final URI base;
    private final String auth;

    static boolean management(String endpoint) {
        return endpoint!=null && (endpoint.startsWith("https://") || endpoint.startsWith("http://"));
    }

    EmqxDirectory(Login login) {
        base=URI.create(login.endpoint());
        if (!management(login.endpoint()) || base.getHost()==null || base.getUserInfo()!=null
                || base.getQuery()!=null || base.getFragment()!=null || !Set.of("","/").contains(base.getRawPath())
                || base.getPort()>65535 || base.getPort()==0
                || ("http".equals(base.getScheme()) && !"127.0.0.1".equals(base.getHost()))
                || login.username()==null || !login.username().matches("[A-Za-z0-9_-]{1,128}")
                || login.credential()==null || login.credential().isBlank()
                || login.brokerCa()!=null && !login.brokerCa().isBlank())
            throw new IllegalArgumentException("EMQX_SOURCE_CONFIG_INVALID");
        auth="Basic "+Base64.getEncoder().encodeToString((login.username()+":"+login.credential()).getBytes(StandardCharsets.UTF_8));
    }

    private enum Section {
        NODES(Kind.NODE,"node",false,"version","node_status","uptime","connections","live_connections","memory_used","memory_total"),
        CLIENTS(Kind.CLIENT,"clientid",true,"connected","clean_start","connected_at","subscriptions_cnt","inflight_cnt","mqueue_len","recv_msg","send_msg","send_msg.dropped"),
        SUBSCRIPTIONS(Kind.SUBSCRIPTION,"topic",true,"clientid","qos","nl","rap","rh","durable"),
        ROUTES(Kind.ROUTE,"topic",true,"node"),
        METRICS(Kind.METRICS,"node",false,"messages.received","messages.sent","messages.dropped","delivery.dropped","client.connected","client.disconnected");
        final Kind kind;
        final String id;
        final boolean paged;
        final List<String> fields;
        Section(Kind kind,String id,boolean paged,String... fields) {
            this.kind=kind; this.id=id; this.paged=paged; this.fields=List.of(fields);
        }
        String nameKey(){return name().toLowerCase(Locale.ROOT);}
    }

    Page read(Request request) throws Exception {
        if (request.kind()==Kind.ROOT)
            return Page.of(request,Arrays.stream(Section.values()).map(s->
                    new Item(Kind.valueOf(s.name()),s.nameKey(),true,Map.of())).toList());
        Section section=Arrays.stream(Section.values()).filter(s->s.name().equals(request.kind().name())
                && s.nameKey().equals(request.name())).findFirst().orElseThrow(()->new IllegalArgumentException("MESSAGE_CURSOR_INVALID"));
        if (request.offset()%LIMIT!=0) throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        int page=request.offset()/LIMIT+1;
        String path=section==Section.ROUTES?"topics":section.nameKey();
        JsonNode response=get(path+(section.paged?"?page="+page+"&limit="+LIMIT:""));
        JsonNode rows=section.paged?response.path("data"):response;
        if (!rows.isArray() || section.paged && (rows.size()>LIMIT || response.path("meta").path("page").asInt()!=page))
            throw new Failure(Problem.UNAVAILABLE);
        List<Item> items=new ArrayList<>();
        for (JsonNode row:rows) {
            String name=row.path(section.id).asText("");
            if (name.isBlank() || name.length()>512 || name.chars().anyMatch(Character::isISOControl)) continue;
            var fields=new LinkedHashMap<String,String>();
            for(String field:section.fields){
                var value=row.path(field);
                fields.put(field,value.isValueNode()&&!value.isNull()&&value.asText().length()<=512
                        && value.asText().chars().noneMatch(Character::isISOControl)?value.asText():"MISSING");
            }
            items.add(new Item(section.kind,name,false,fields));
        }
        if (!section.paged) return Page.of(request,items);
        boolean more=response.path("meta").path("hasnext").asBoolean(false);
        return new Page(List.copyOf(items),more&&request.offset()<100000?request.offset()+LIMIT:null,java.time.Instant.now().toString());
    }

    private JsonNode get(String path) throws Failure {
        HttpURLConnection http=null;
        try {
            http=(HttpURLConnection)base.resolve("/api/v5/"+path).toURL().openConnection(Proxy.NO_PROXY);
            http.setInstanceFollowRedirects(false);
            http.setUseCaches(false);
            http.setConnectTimeout(2500);
            http.setReadTimeout(4000);
            http.setRequestProperty("Authorization",auth);
            http.setRequestProperty("Accept","application/json");
            switch(http.getResponseCode()){
                case 200 -> {}
                case 401 -> throw new Failure(Problem.AUTHENTICATION);
                case 403 -> throw new Failure(Problem.AUTHORIZATION);
                case 404 -> throw new Failure(Problem.ADMIN_ENDPOINT);
                default -> throw new Failure(Problem.UNAVAILABLE);
            }
            try(var stream=http.getInputStream()){
                byte[] data=stream.readNBytes(MAX_BYTES+1);
                if (data.length>MAX_BYTES) throw new Failure(Problem.UNAVAILABLE);
                return JSON.readTree(data);
            }
        } catch (javax.net.ssl.SSLException e) {throw new Failure(Problem.TLS);}
        catch (SocketTimeoutException e) {throw new Failure(Problem.TIMEOUT);}
        catch (java.io.IOException e) {throw new Failure(Problem.UNREACHABLE);}
        finally {if(http!=null)http.disconnect();}
    }
}
