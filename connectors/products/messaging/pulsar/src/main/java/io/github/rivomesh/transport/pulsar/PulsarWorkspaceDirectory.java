package io.github.rivomesh.transport.pulsar;

import io.github.rivomesh.api.MessageDirectory.*;
import java.util.*;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.policies.data.TopicStats;

/** Admin metadata only. Never create a reader, subscription, cursor or topic. */
public final class PulsarWorkspaceDirectory {
    private PulsarWorkspaceDirectory() {}
    private static final String NAME="[A-Za-z0-9_-][A-Za-z0-9_.-]{0,126}";
    private static final String NS=NAME+"/"+NAME;
    private static final String TOPIC="persistent://"+NS+"/"+NAME;

    public static Page explore(PulsarTransport.Settings settings, Request request) throws Exception {
        var name=request.name();
        if (!switch(request.kind()) {
            case ROOT -> true;
            case TENANT -> name.matches(NAME);
            case NAMESPACE -> name.matches(NS);
            case TOPIC -> name.matches(TOPIC);
            default -> false;
        }) throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
        try (var admin=PulsarTransport.admin(settings.adminUrl,settings)) {
            return switch(request.kind()) {
                case ROOT -> Page.of(request,admin.tenants().getTenants().stream().sorted()
                        .map(t->new Item(Kind.TENANT,t,true,Map.of())).toList());
                case TENANT -> Page.of(request,admin.namespaces().getNamespaces(name).stream().sorted()
                        .map(n->new Item(Kind.NAMESPACE,n,true,Map.of())).toList());
                case NAMESPACE -> {
                    var topics=admin.topics();
                    var names=new TreeSet<>(topics.getPartitionedTopicList(name));
                    for (var topic:topics.getList(name)) {
                        if (!names.contains(topic.replaceFirst("-partition-[0-9]+$",""))) names.add(topic);
                    }
                    yield Page.of(request,names.stream().filter(t->t.matches(TOPIC))
                            .map(t->new Item(Kind.TOPIC,t,true,Map.of())).toList());
                }
                case TOPIC -> {
                    var topics=admin.topics();
                    var items=new ArrayList<Item>();
                    int partitions=topics.getPartitionedTopicMetadata(name).partitions;
                    TopicStats summary;
                    try {
                        if (partitions==0) summary=topics.getStats(name);
                        else {
                            var stats=topics.getPartitionedStats(name,true);
                            summary=stats;
                            new TreeMap<>(stats.getPartitions()).forEach((key,value)->
                                    items.add(new Item(Kind.PARTITION,key,false,fields(value))));
                        }
                    } catch (PulsarAdminException failure) {
                        String status=switch(failure.getStatusCode()){
                            case 401,403 -> "FORBIDDEN";
                            case 408,504 -> "TIMEOUT";
                            case 404 -> "MISSING";
                            default -> failure instanceof PulsarAdminException.TimeoutException ? "TIMEOUT" : "UNAVAILABLE";
                        };
                        yield Page.of(request,List.of(new Item(Kind.TOPIC,name,false,
                                Map.of("partitions",String.valueOf(partitions),"statistics",status))));
                    }
                    var totals=fields(summary);
                    totals.put("partitions",String.valueOf(partitions));
                    items.add(0,new Item(Kind.TOPIC,name,false,totals));
                    new TreeMap<>(summary.getSubscriptions()).forEach((key,value)->
                            items.add(new Item(Kind.SUBSCRIPTION,key,false,Map.of(
                                "backlog",String.valueOf(value.getMsgBacklog()),
                                "unacked",String.valueOf(value.getUnackedMessages()),
                                "consumers",String.valueOf(value.getConsumers().size()),
                                "redeliveryPerSecond",String.valueOf(value.getMsgRateRedeliver())))));
                    yield Page.of(request,items);
                }
                default -> throw new IllegalArgumentException("MESSAGE_CURSOR_INVALID");
            };
        } catch (PulsarAdminException failure) {
            var problem=switch(failure.getStatusCode()) {
                case 401 -> Problem.AUTHENTICATION;
                case 403 -> Problem.AUTHORIZATION;
                case 404,405 -> Problem.ADMIN_ENDPOINT;
                case 408,504 -> Problem.TIMEOUT;
                default -> failure instanceof PulsarAdminException.TimeoutException ? Problem.TIMEOUT : null;
            };
            if (problem==null) throw failure;
            throw new Failure(problem);
        }
    }

    private static Map<String,String> fields(TopicStats stats) {
        var fields=new TreeMap<String,String>();
        fields.put("messagesInPerSecond",String.valueOf(stats.getMsgRateIn()));
        fields.put("messagesOutPerSecond",String.valueOf(stats.getMsgRateOut()));
        fields.put("bytesInPerSecond",String.valueOf(stats.getMsgThroughputIn()));
        fields.put("bytesOutPerSecond",String.valueOf(stats.getMsgThroughputOut()));
        fields.put("storageBytes",String.valueOf(stats.getStorageSize()));
        return fields;
    }
}
