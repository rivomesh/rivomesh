window.RivomeshLegacyMessages.brands ??= {};
Object.assign(window.RivomeshLegacyMessages.brands, {
  "PULSAR": {
    "name": "Pulsar",
    "mark": [
      "pulsar.png",
      "https://pulsar.apache.org/"
    ]
  }
});

Object.assign(window.RivomeshLegacyMessages.brokerWizards, {
  "PULSAR": {
    "source": {
      "fields": [
        {
          "label": "connectionEndpoint",
          "name": "pulsarSourceUrl",
          "attributes": {
            "required": true,
            "maxlength": "4096",
            "placeholder": "pulsar+ssl://broker:6651"
          }
        },
        {
          "label": "pulsarAdmin",
          "name": "pulsarSourceAdmin",
          "attributes": {
            "required": true,
            "maxlength": "4096",
            "placeholder": "https://broker:8443"
          }
        },
        {
          "label": "pulsarCluster",
          "name": "pulsarSourceCluster",
          "attributes": {
            "required": true,
            "maxlength": "128",
            "value": "standalone"
          }
        },
        {
          "label": "messageTopic",
          "name": "pulsarSourceTopic",
          "attributes": {
            "required": true,
            "maxlength": "384",
            "placeholder": "persistent://public/default/orders"
          }
        },
        {
          "label": "pulsarSourceSubscription",
          "name": "pulsarSourceSubscription",
          "attributes": {
            "required": true,
            "maxlength": "63",
            "pattern": "[A-Za-z][A-Za-z0-9_.\\-]{0,62}"
          }
        },
        {
          "label": "connectionPulsarListener",
          "name": "pulsarSourceListener",
          "attributes": {
            "maxlength": "128"
          }
        },
        {
          "label": "kafkaSourceCa",
          "name": "pulsarSourceCa",
          "attributes": {
            "maxlength": "4096",
            "placeholder": "/run/secrets/pulsar-ca.pem"
          }
        }
      ],
      "label": "Pulsar",
      "order": 2,
      "namespace": "pulsar",
      "requirements": "pulsarSourceRequirements",
      "configuration": {
        "group": "pulsar",
        "fields": {
          "topic": "pulsarSourceTopic",
          "subscription": "pulsarSourceSubscription"
        }
      },
      "startLabel": "wizardStartEarliest"
    },
    "target": {
      "form": {
        "controls": [
          {
            "order": 5,
            "name": "adminUrl",
            "label": "pulsarAdmin",
            "value": "http://127.0.0.1:8080"
          },
          {
            "order": 6,
            "name": "cluster",
            "label": "pulsarCluster",
            "value": "standalone"
          },
          {"order": 8, "name": "pulsarPartitions", "label": "pulsarPartitions", "value": "",
           "type": "number", "min": 2, "max": 30, "optional": true},
          {
            "order": 16,
            "name": "listenerName",
            "label": "pulsarListenerName",
            "value": "",
            "maxLength": 128,
            "optional": true
          }
        ],
        "visible": [
          "topic",
          "routeByKey",
          "adminUrl",
          "cluster",
          "listenerName",
          "pulsarPartitions"
        ],
        "whenChecked": {"routeByKey": []},
        "optionalNumber": ["pulsarPartitions"],
        "text": [
          "topic",
          "adminUrl",
          "cluster"
        ],
        "optionalText": [
          "listenerName"
        ],
        "labels": {
          "replicas": "pulsarCopies"
        },
        "reset": {
          "routeByKey": false,
          "cluster": "standalone",
          "adminUrl": "http://127.0.0.1:8080",
          "pulsarPartitions": ""
        },
        "adjust": {
          "topic": {
            "requirePrefix": "persistent://",
            "value": "persistent://public/default/rivomesh_events"
          }
        }
      },
      "label": "Pulsar",
      "order": 6,
      "endpointExample": "pulsar://127.0.0.1:6650",
      "extraOrder": 6,
      "retainedReview": true
    },
    "revisionSource": true,
    "savedCaInput": {"role":"SINK","field":"tlsTrustCertsFilePath","label":"managedFileCa","maxLength":4096},
    "savedRoleInput": {
      "role": "SINK",
      "field": "listenerName",
      "label": "connectionPulsarListener",
      "maxLength": 128
    },
    "unboundToken": true,
    "savedSource": {
      "key": "pulsar",
      "fields": [
        [
          "adminUrl",
          "pulsarAdmin",
          false,
          {
            "required": true,
            "maxLength": 4096,
            "empty": null
          }
        ],
        [
          "cluster",
          "pulsarCluster",
          false,
          {
            "required": true,
            "maxLength": 128,
            "initial": "standalone",
            "empty": null
          }
        ],
        [
          "listenerName",
          "connectionPulsarListener",
          false,
          {
            "required": false,
            "maxLength": 128,
            "empty": null
          }
        ],
        [
          "tlsTrustCertsFilePath",
          "kafkaSourceCa",
          false,
          {
            "required": false,
            "maxLength": 4096,
            "empty": null
          }
        ]
      ]
    },
    "taskConnection": {
      "fields": [
        "pulsarSourceUrl",
        "pulsarSourceAdmin",
        "pulsarSourceCluster",
        "pulsarSourceListener",
        "pulsarSourceCa"
      ],
      "savedGroup": "pulsar",
      "options": [
        "adminUrl",
        "cluster",
        "listenerName",
        "tlsTrustCertsFilePath"
      ]
    }
  }
});

window.RivomeshLegacyMessages.brokerWizards.PULSAR.source.validate=(f,t)=>{
   const endpoint=f.pulsarSourceUrl.value.trim(),admin=f.pulsarSourceAdmin.value.trim();
   const tls=endpoint.startsWith('pulsar+ssl://');
   f.pulsarSourceUrl.setCustomValidity(/^(?:pulsar|pulsar\+ssl):\/\//.test(endpoint)
    &&admin.startsWith(tls?'https://':'http://')?'':t('pulsarSourceEndpointInvalid'));
};

Object.assign(window.RivomeshLegacyMessages.messages.zh, {
  "pulsarPartitions": "Pulsar Topic 分区数（可选，2–30）",
  "PULSAR_PARTITION_COUNT_INVALID": "请输入 2 到 30 个分区，或留空使用非分区 Topic。",
  "PULSAR_PARTITION_PROFILE_INCOMPATIBLE": "Pulsar 多分区目标暂不兼容专用离线追加档案或缺口通知。",
  "PULSAR_PARTITION_TOPIC_CHANGED": "原 Pulsar Topic 的分区布局或归属已变化，请核对原资源。",
  "PULSAR_PARTITION_TOPIC_NONEMPTY": "首次配置需要空的 Pulsar 分区。",
  "PULSAR_PARTITION_RECEIPT_CHANGED": "已有确认的 Pulsar 分区记录缺失或发生变化，发布已暂停。",
  "pulsarSourceSubscription": "任务专用订阅前缀",
  "pulsarSourceRequirements": "使用预先创建的持久非分区 Topic，从最早保留的消息开始。RivoMesh 通过独占订阅采集，写入同步日志后逐条确认，并追加写入 PostgreSQL。",
  "pulsarSourceEndpointInvalid": "请填写 Pulsar 二进制地址和匹配的管理地址。",
  "pulsarListenerName": "Pulsar 监听器名称（可选）",
  "PULSAR_LISTENER_NAME_INVALID": "请输入 Broker 已配置的 Pulsar 监听器名称。",
  "pulsarAdmin": "Pulsar 管理 API 地址",
  "pulsarCluster": "Pulsar 集群名称",
  "pulsarCopies": "BookKeeper 最少确认副本数",
  "PULSAR_TOPIC_CONFIGURATION_REQUIRES_PLAN": "Pulsar 持久化、副本、过期或保留策略不符，需要配置计划。",
  "PULSAR_AUTO_CREATION_MUST_BE_DISABLED": "请在所有 Broker 和命名空间关闭自动创建 Topic，避免历史丢失后被误建空。",
  "PULSAR_ADMIN_TIMEOUT": "Pulsar 管理请求在客户端超时，请检查网络、Broker 负载和资源；这不表示收到 HTTP 500。",
  "PULSAR_ADMIN_CONNECT_RETRY": "Pulsar 管理连接未建立，正在重试，请检查地址、网络和服务状态。",
  "connectionPulsarListener": "Pulsar 监听器名称（可选）",
  "CONNECTION_PULSAR_LISTENER_NAME_INVALID": "请输入 Broker 已配置的监听器名称，首字符须为字母或数字。",
  "TARGET_ADDITION_PULSAR_ISOLATION_UNCONFIRMED": "尚未确认 Pulsar Topic 只由当前任务使用。请核对 Broker 的不同访问地址是否指向同一 Topic，再按单机离线新增流程处理。"
});

Object.assign(window.RivomeshLegacyMessages.messages.en, {
  "pulsarPartitions": "Pulsar topic partitions (optional, 2–30)",
  "PULSAR_PARTITION_COUNT_INVALID": "Enter 2 to 30 partitions or leave the field blank for a nonpartitioned topic.",
  "PULSAR_PARTITION_PROFILE_INCOMPATIBLE": "The Pulsar partitioned profile is unavailable for prepared offline append or gap notices.",
  "PULSAR_PARTITION_TOPIC_CHANGED": "The original Pulsar topic changed ownership or partition layout. Verify the original resources.",
  "PULSAR_PARTITION_TOPIC_NONEMPTY": "Use empty Pulsar partitions for first provisioning.",
  "PULSAR_PARTITION_RECEIPT_CHANGED": "Publication is paused because a confirmed Pulsar partition record is missing or has changed.",
  "pulsarSourceSubscription": "Subscription prefix for this task",
  "pulsarSourceRequirements": "Use a pre-created persistent, non-partitioned topic. An exclusive subscription starts at the earliest retained message, acknowledges each record after journaling and appends to PostgreSQL.",
  "pulsarSourceEndpointInvalid": "Enter a Pulsar binary endpoint and a matching admin endpoint.",
  "pulsarListenerName": "Pulsar listener name (optional)",
  "PULSAR_LISTENER_NAME_INVALID": "Use a listener name configured on the Pulsar broker.",
  "pulsarAdmin": "Pulsar admin API URL",
  "pulsarCluster": "Pulsar cluster name",
  "pulsarCopies": "Minimum BookKeeper ACK copies",
  "PULSAR_TOPIC_CONFIGURATION_REQUIRES_PLAN": "Pulsar persistence, copies, expiration or retention differs; review the configuration.",
  "PULSAR_AUTO_CREATION_MUST_BE_DISABLED": "Disable topic auto-creation on every broker and namespace to prevent empty recreation after loss.",
  "PULSAR_ADMIN_TIMEOUT": "Pulsar admin request timed out at the client. Check network, broker load and resources; this does not imply an HTTP 500 response.",
  "PULSAR_ADMIN_CONNECT_RETRY": "Pulsar admin connection failed and is retrying. Check endpoint, network and service state.",
  "connectionPulsarListener": "Pulsar listener name (optional)",
  "CONNECTION_PULSAR_LISTENER_NAME_INVALID": "Enter a broker listener name that starts with a letter or number.",
  "TARGET_ADDITION_PULSAR_ISOLATION_UNCONFIRMED": "Pulsar Topic ownership is unconfirmed. Check whether broker aliases reach the same Topic before using the standalone offline workflow."
});
