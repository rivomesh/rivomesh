window.RivomeshLegacyMessages.brands ??= {};
Object.assign(window.RivomeshLegacyMessages.brands, {
  "ACTIVEMQ_CLASSIC": {
    "name": "ActiveMQ Classic",
    "mark": [
      "activemq-classic.png",
      "https://activemq.apache.org/"
    ],
    "endpointExample": "activemq://broker.example:61616"
  }
});

Object.assign(window.RivomeshLegacyMessages.brokerWizards, {
  "ACTIVEMQ_CLASSIC": {
    "source": {
      "fields": [
        {
          "label": "messageQueue",
          "name": "classicSourceQueue",
          "attributes": {
            "required": true,
            "maxlength": "128",
            "pattern": "[A-Za-z][A-Za-z0-9_.\\-]{0,127}",
            "autocomplete": "off"
          }
        },
        {
          "label": "brokerSourceLimit",
          "name": "classicSourceMaxKiB",
          "attributes": {
            "type": "number",
            "min": "1",
            "max": "1024",
            "step": "1",
            "value": "256"
          }
        }
      ],
      "label": "ActiveMQ Classic",
      "order": 9,
      "namespace": "classic",
      "requirements": "classicSourceRequirements",
      "configuration": {
        "group": "classic",
        "fields": {
          "queue": "classicSourceQueue",
          "maxMessageBytes": {
            "input": "classicSourceMaxKiB",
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
        "visible": [
          "stream",
          "broker",
          "adminUrl"
        ],
        "text": [
          "stream",
          "broker",
          "adminUrl"
        ],
        "reset": {
          "broker": "rivomesh-core",
          "stream": "rivomesh",
          "adminUrl": "http://127.0.0.1:8161/api/jolokia/"
        },
        "labels": {
          "stream": "artemisQueuePrefix",
          "broker": "classicBroker",
          "adminUrl": "classicAdmin"
        },
        "fixed": {
          "replicas": 1
        },
        "replicaLimit": 1,
        "help": "classicHelp"
      },
      "label": "ActiveMQ Classic",
      "order": 8,
      "endpointExample": "activemq://127.0.0.1:61616",
      "extraOrder": 9,
      "retainedReview": true
    },
    "savedSource": {
      "key": "classic",
      "fields": [
        [
          "brokerName",
          "connectionSourceBrokerName"
        ],
        [
          "adminUrl",
          "classicAdmin"
        ]
      ]
    },
    "revisionSource": true
  }
});

Object.assign(window.RivomeshLegacyMessages.messages.zh, {
  "classicSourceRequirements": "选择已保存的 Classic 连接与专用持久队列。仅消费字节消息，写入同步日志后提交接收确认。",
  "classicBroker": "Classic Broker 名称",
  "classicAdmin": "Classic Jolokia 管理地址",
  "classicHelp": "Classic 使用持久队列和独立保留回执。消费者必须使用选择器 rivomesh_record_type = 'EVENT'，按事件ID去重并按事务重组；禁止消费或清理 OWNER/回执。首次接入仅支持固定单Broker及KahaDB同步刷盘。",
  "CLASSIC_CONSUMER_SELECTOR_REQUIRED": "消费者未使用规定的 EVENT 选择器，或正在消费回执队列；请修复后恢复此目标。",
  "CLASSIC_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED": "Classic 已确认回执缺失，可能回退了旧备份；需核验并制定重建计划。",
  "CLASSIC_PUBLICATION_MANIFEST_MISSING_OR_CHANGED": "Classic 控制消息缺失或改变，不能沿旧断点创建空队列继续。"
});

Object.assign(window.RivomeshLegacyMessages.messages.en, {
  "classicSourceRequirements": "Choose a saved Classic connection and a dedicated durable queue. Rivomesh consumes binary messages and commits acknowledgements after journaling.",
  "classicBroker": "Classic broker name",
  "classicAdmin": "Classic Jolokia URL",
  "classicHelp": "Classic uses persistent event queues and separate retained receipts. Consumers must use selector rivomesh_record_type = 'EVENT', deduplicate event IDs and assemble transactions. Do not consume/clear OWNER or receipts. Initial profile: one fixed broker and synchronously flushed KahaDB.",
  "CLASSIC_CONSUMER_SELECTOR_REQUIRED": "A consumer lacks the required EVENT selector or consumes receipts. Repair it before resuming this target.",
  "CLASSIC_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED": "A confirmed Classic receipt is missing, possibly after restoring an older backup. Verify history and create a rebuild plan.",
  "CLASSIC_PUBLICATION_MANIFEST_MISSING_OR_CHANGED": "Classic ownership records are missing/changed. Empty queues cannot reuse old checkpoints."
});
