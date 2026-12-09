(() => {
  const nats = {
  "products": {
    "NATS_JETSTREAM": {
      "name": "NATS JetStream",
      "source": {
        "group": "natsJetStream",
        "namespace": "jetstream",
        "explorer": "LOCAL_NATS_STREAMS",
        "endpointExample": "tls://nats:4222",
        "fallbackExample": "tls://backup:4222",
        "nativeRelay": true,
        "consumerOption": "durable",
        "consumerLabel": "legacyStreamSourceDurable",
        "requirements": "legacyStreamSourceRequirements"
      },
      "destination": {
        "endpointExample": "nats://127.0.0.1:4222",
        "gaussCapture": true,
        "retainedReview": true,
        "tokenWithoutUsername": true,
        "stream": true
      },
      "schemes": [
        "nats",
        "tls"
      ]
    }
  },
  "messages": {
    "zh": {
      "JETSTREAM_PRECEDING_RECEIPT_LOST": "JetStream 上次已确认的消息缺失或正文已变化。请核对原流存储和消费者位点，恢复并校验原消息后再恢复投递。",
      "JETSTREAM_OFFLINE_START_REQUIRES_EMPTY_STREAM": "用于新增目标的 JetStream 流已经有过写入。请使用专用的新流，并核对候选配置。",
      "JETSTREAM_METADATA_REJECTED": "JetStream 拒绝元数据读取。请核对当前账号对该流的读取权限。",
      "JETSTREAM_METADATA_UNAVAILABLE": "暂时无法读取 JetStream 元数据，服务会自动重试。",
      "legacyStreamSourceEndpoints": "其他 NATS 地址（逗号分隔，可选）",
      "legacyStreamSourceDurable": "任务专用持久消费者前缀",
      "legacyStreamSourceCredential": "密码或令牌",
      "legacyStreamSourceRequirements": "使用已创建、文件持久化的 JetStream。用户名留空时使用令牌。消息在写入同步日志后确认，可写入 PostgreSQL 或转发为 Kafka 的 RivoMesh 事件。",
      "JETSTREAM_CONFIGURATION_REQUIRES_PLAN": "JetStream 所有权、持久化或保留策略不符，需要调整配置。",
      "TARGET_ADDITION_JETSTREAM_STREAM_OBSERVED": "集群中已有任务配置了同名 JetStream 流。请为新目标使用独立的流名称。",
      "TARGET_ADDITION_JETSTREAM_STREAM_OWNED": "集群中已有任务占用了该保留流名，请为新目标选择其他名称。",
      "TARGET_ADDITION_JETSTREAM_SUBJECT_OWNED": "集群中已有任务占用了该保留主题范围，请更改目标映射。",
      "TARGET_ADDITION_JETSTREAM_BROKER_STREAM_EXISTS": "Broker 上已经存在这个流，请为新目标使用未创建的流名称。",
      "TARGET_ADDITION_JETSTREAM_BROKER_SUBJECT_EXISTS": "Broker 上已有流接收该主题范围，请选择独立的范围。",
      "TARGET_ADDITION_JETSTREAM_BROKER_UNVERIFIED": "无法核对 Broker 上的流或主题范围，请检查连接和查看权限。",
      "TARGET_ADDITION_JETSTREAM_CLAIMS_UNAVAILABLE": "无法核对集群资源占用。请检查集群多数派状态后重试。",
      "JETSTREAM_RESERVED_ROUTE_CREATE_OR_APPEND_ONLY": "改动保留流名或主题范围需要新建任务，或按停机追加流程添加独立目标。",
      "TARGET_ADDITION_JETSTREAM_SUBJECT_OBSERVED": "集群中已有任务使用该 JetStream 消息主题范围。请修改目标映射，使用独立的命名空间。",
      "TARGET_ADDITION_JETSTREAM_ISOLATION_UNCONFIRMED": "尚未确认 JetStream 流和消息主题范围的独占使用。请按离线新增流程核对资源。"
    },
    "en": {
      "JETSTREAM_PRECEDING_RECEIPT_LOST": "The last confirmed JetStream message is missing or its contents have changed. Verify the original stream storage and consumer positions, then restore and verify the original message before resuming.",
      "JETSTREAM_OFFLINE_START_REQUIRES_EMPTY_STREAM": "The JetStream stream already has publication history. Use a new dedicated stream and review the candidate configuration.",
      "JETSTREAM_METADATA_REJECTED": "JetStream rejected the metadata request. Verify that the current writer can read the stream.",
      "JETSTREAM_METADATA_UNAVAILABLE": "JetStream metadata is temporarily unavailable. The service retries automatically.",
      "legacyStreamSourceEndpoints": "Additional NATS endpoints (optional, comma-separated)",
      "legacyStreamSourceDurable": "Durable consumer prefix for this task",
      "legacyStreamSourceCredential": "Password or token",
      "legacyStreamSourceRequirements": "Use a pre-created file-backed JetStream. A blank username selects token authentication. Records are acknowledged after journaling. Choose PostgreSQL for database rows or Kafka for RivoMesh events.",
      "JETSTREAM_CONFIGURATION_REQUIRES_PLAN": "JetStream ownership, persistence or retention differs; review its configuration.",
      "TARGET_ADDITION_JETSTREAM_STREAM_OBSERVED": "A registered task already uses this JetStream stream name. Choose a dedicated stream name for the new destination.",
      "TARGET_ADDITION_JETSTREAM_STREAM_OWNED": "Another task holds this reserved stream name. Choose a different name.",
      "TARGET_ADDITION_JETSTREAM_SUBJECT_OWNED": "Another task holds this reserved subject range. Change the destination mapping.",
      "TARGET_ADDITION_JETSTREAM_BROKER_STREAM_EXISTS": "This stream exists on the broker. Choose a name that has never been provisioned.",
      "TARGET_ADDITION_JETSTREAM_BROKER_SUBJECT_EXISTS": "An existing broker stream receives this subject range. Choose a separate range.",
      "TARGET_ADDITION_JETSTREAM_BROKER_UNVERIFIED": "The broker stream or subject scope is unconfirmed. Check connectivity and catalog permissions.",
      "TARGET_ADDITION_JETSTREAM_CLAIMS_UNAVAILABLE": "Cluster reservations could not be verified. Check the control majority and retry.",
      "JETSTREAM_RESERVED_ROUTE_CREATE_OR_APPEND_ONLY": "Create a new task or append a separate destination to change a reserved stream or subject range.",
      "TARGET_ADDITION_JETSTREAM_SUBJECT_OBSERVED": "A registered task already uses this JetStream subject range. Use a separate target mapping namespace.",
      "TARGET_ADDITION_JETSTREAM_ISOLATION_UNCONFIRMED": "Exclusive ownership of the JetStream stream and subject range has yet to be verified. Check the resources before an offline addition."
    }
  }
};
  const catalog = window.RivomeshLegacyMessages;
  Object.assign(catalog.products, nats.products);
  for (const locale of Object.keys(nats.messages)) Object.assign(catalog.messages[locale], nats.messages[locale]);
})();
