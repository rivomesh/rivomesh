package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.api.NativeMessageRelay;
import java.util.function.Supplier;
import java.util.*;

/** Real broker clients with durable publication acknowledgments. */
public final class MessagePublishers {
    private MessagePublishers(){}
    public static ConfirmedPublisher open(PipelineConfig.Target target, String binding) throws Exception {
        var entry = provider(target);
        return MessageConnectors.open(entry, settings(target, entry), binding);
    }

    public static boolean usesNativeRelay(PipelineConfig config, PipelineConfig.Target target) {
        return BrokerMessageBindings.nativeRelay(config.effectiveSourceType(), target.productId());
    }

    public static void probeRelay(PipelineConfig config, PipelineConfig.Target target) throws Exception {
        relay(target).probeRelay(BrokerMessageBindings.savedSourceSettings(config.effectiveSourceType(), config.source),
                BrokerMessageBindings.targetSettings(target));
    }

    public static SinkAdapter openRelay(PipelineConfig config, PipelineConfig.Target target, PublicationStore store,
                                        Supplier<? extends RuntimeException> leaseLost) throws Exception {
        return relay(target).openRelay(BrokerMessageBindings.savedSourceSettings(config.effectiveSourceType(), config.source),
                BrokerMessageBindings.targetSettings(target), store, leaseLost);
    }

    private static NativeMessageRelay relay(PipelineConfig.Target target) {
        if (provider(target).provider() instanceof NativeMessageRelay relay) return relay;
        throw new IllegalArgumentException("MESSAGE_NATIVE_RELAY_UNAVAILABLE");
    }

    public static String binding(String pipeline,String subscription,String generation){return "rivomesh:"+Codec.sha256(pipeline+":"+subscription+":"+generation);}
    private static MessageConnectors.Entry provider(PipelineConfig.Target target) {
        if (target.product == TargetProduct.PROVIDED_MESSAGE || MessageConnectorV1.known(target.productId())
                || BrokerMessageBindings.target(target.productId()))
            return MessageConnectors.require(target.productId());
        throw new IllegalArgumentException("MESSAGE_PRODUCT_NOT_ENABLED");
    }

    static ConnectorProvider.Settings settings(PipelineConfig.Target target, MessageConnectors.Entry entry) {
        if (target.product == TargetProduct.PROVIDED_MESSAGE) return target.providedMessageSettings(entry);
        if (BrokerMessageBindings.target(target.productId())) return BrokerMessageBindings.targetSettings(target);
        return streamSettings(target);
    }
    public static ConnectorProvider.Settings streamSettings(PipelineConfig.Target target) {
        var messaging = target.messaging;
        var options = new TreeMap<String,String>();
        if (messaging.tlsTrustCertsFilePath != null) options.put("tlsTrustCertsFilePath", messaging.tlsTrustCertsFilePath);
        if (messaging.stream != null) options.put("stream",messaging.stream);
        options.put("replicas",Integer.toString(messaging.replicas));
        return new ConnectorProvider.Settings(target.url,target.username,target.password,messaging.token,messaging.endpoints,
                Set.copyOf(target.mappings.values()),options,messaging.connectTimeoutMillis,messaging.requestTimeoutMillis,messaging.autoCreate);
    }
    /** Checks connection capabilities without creating business resources. */
    public static void check(PipelineConfig.Target target) throws Exception {
        var entry = provider(target);
        MessageConnectors.probe(entry, settings(target, entry));
    }
}
