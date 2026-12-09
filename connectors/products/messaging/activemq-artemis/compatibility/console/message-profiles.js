window.RivomeshLegacyMessages.brands ??= {};
Object.assign(window.RivomeshLegacyMessages.brands, {
  "ACTIVEMQ_ARTEMIS": {
    "name": "ActiveMQ Artemis",
    "mark": [
      "artemis.png",
      "https://artemis.apache.org/"
    ],
    "endpointExample": "artemis://broker.example:61616"
  }
});

Object.assign(window.RivomeshLegacyMessages.brokerWizards, {
  "ACTIVEMQ_ARTEMIS": {
    "source": {
      "fields": [
        {
          "label": "messageQueue",
          "name": "artemisSourceQueue",
          "attributes": {
            "required": true,
            "maxlength": "128",
            "pattern": "[A-Za-z][A-Za-z0-9_.\\-]{0,127}",
            "autocomplete": "off"
          }
        },
        {
          "label": "brokerSourceLimit",
          "name": "artemisSourceMaxKiB",
          "attributes": {
            "type": "number",
            "min": "1",
            "max": "1024",
            "step": "1",
            "value": "256"
          }
        }
      ],
      "label": "ActiveMQ Artemis",
      "order": 8,
      "namespace": "artemis",
      "requirements": "artemisSourceRequirements",
      "configuration": {
        "group": "artemis",
        "fields": {
          "queue": "artemisSourceQueue",
          "maxMessageBytes": {
            "input": "artemisSourceMaxKiB",
            "scale": 1024
          }
        },
        "optional": [
          "maxMessageBytes"
        ]
      }
    },
    "target": {
      "form": {
        "controls": [
          {
            "order": 1,
            "name": "stream",
            "label": "messageStream",
            "value": "RIVOMESH"
          }
        ],
        "visible": [
          "stream",
          "broker"
        ],
        "text": [
          "stream",
          "broker"
        ],
        "optionalControls": [
          "broker"
        ],
        "reset": {
          "broker": "",
          "stream": "rivomesh"
        },
        "labels": {
          "stream": "artemisQueuePrefix",
          "broker": "artemisBrokerName",
          "replicas": "artemisCopies"
        },
        "fixed": {
          "replicas": 1
        },
        "replicaLimit": 1,
        "help": "artemisHelp"
      },
      "label": "Artemis",
      "order": 9,
      "endpointExample": "artemis://127.0.0.1:61616",
      "extraOrder": 8,
      "retainedReview": true
    },
    "savedSource": {
      "key": "artemis",
      "fields": [
        [
          "brokerName",
          "connectionSourceBrokerName"
        ]
      ]
    },
    "revisionSource": true
  }
});

Object.assign(window.RivomeshLegacyMessages.messages.zh, {
  "artemisSourceRequirements": "选择已保存的 Artemis 连接与持久独占队列。仅消费字节消息，写入同步日志后提交接收确认。",
  "artemisQueuePrefix": "保留历史队列前缀（自动追加任务代次标识）",
  "artemisBrokerName": "Broker 名称（可选校验）",
  "artemisCopies": "本地同步存储副本数",
  "artemisHelp": "首批 Artemis 配置：单入口 Core 协议、持久非破坏队列、同步提交；消费确认仍保留历史。需要管理权限并使用临时管理回复通道。下游需去重并按协议核对完成；集群/TLS 尚待验收。",
  "ARTEMIS_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED": "最后确认消息缺失，目标可能还原了旧备份；请核验并制定重建计划。",
  "ARTEMIS_CONFIRMED_HISTORY_CHANGED_REBUILD_REQUIRED": "最后确认消息内容改变，请核验目标历史并制定重建计划。",
  "ARTEMIS_PROGRESS_INVALID": "Artemis 原生回执格式或队列绑定不符，请核验元数据。",
  "ARTEMIS_QUEUE_CONFIGURATION_REQUIRES_PLAN": "队列持久化、非破坏、路由或保留设置不符，需要配置/重建计划。",
  "ARTEMIS_SECURITY_EXCEPTION": "Artemis 认证或权限被拒绝，请检查目标账号及临时管理通道权限。",
  "ARTEMIS_AUTOMATIC_RESOURCE_CHANGES_MUST_BE_DISABLED": "请关闭业务地址的自动创建/删除，使用专用前缀策略。"
});

Object.assign(window.RivomeshLegacyMessages.messages.en, {
  "artemisSourceRequirements": "Choose a saved Artemis connection and a durable exclusive queue. Rivomesh consumes binary messages and commits acknowledgements after journaling.",
  "artemisQueuePrefix": "Retained queue prefix (generation suffix added)",
  "artemisBrokerName": "Broker name (optional check)",
  "artemisCopies": "Local synchronous storage copies",
  "artemisHelp": "Initial Artemis profile: single Core endpoint, persistent non-destructive queue and synchronous commit. Consumer ACK retains history. Management permission and a temporary reply channel are required. Consumers must deduplicate and verify completion; cluster/TLS acceptance is pending.",
  "ARTEMIS_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED": "The last confirmed record is missing. Verify an older backup/target history and create a rebuild plan.",
  "ARTEMIS_CONFIRMED_HISTORY_CHANGED_REBUILD_REQUIRED": "The last confirmed record changed. Verify target history before rebuilding.",
  "ARTEMIS_PROGRESS_INVALID": "Artemis native receipt format or queue binding differs; verify metadata.",
  "ARTEMIS_QUEUE_CONFIGURATION_REQUIRES_PLAN": "Queue durability, non-destructive mode, routing or retention differs; review a configuration/rebuild plan.",
  "ARTEMIS_SECURITY_EXCEPTION": "Artemis rejected authentication or permissions; check credentials and temporary management-channel grants.",
  "ARTEMIS_AUTOMATIC_RESOURCE_CHANGES_MUST_BE_DISABLED": "Disable business-address auto-creation/deletion using a dedicated prefix policy."
});
