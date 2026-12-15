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
        "controls": [
          {"order": 5, "name": "classicVirtualTopic", "label": "classicVirtualTopic", "value": "", "type": "text", "optional": true}
        ],
        "optionalText": ["classicVirtualTopic"],
        "visible": [
          "stream",
          "broker",
          "adminUrl",
          "classicVirtualTopic"
        ],
        "text": [
          "stream",
          "broker",
          "adminUrl"
        ],
        "reset": {
          "broker": "rivomesh-core",
          "stream": "rivomesh",
          "classicVirtualTopic": "",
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
  "classicHelp": "Classic 单队列要求 EVENT 选择器。使用 Virtual Topic 时，请先创建 Topic 和各业务的持久队列，业务消费者可直接订阅各自的队列。两种配置均通过私有回执验证恢复。",
  "classicVirtualTopic": "预建 Virtual Topic（可选）",
  "CLASSIC_VIRTUAL_TOPIC_CONFIG_INVALID": "请填写以 VirtualTopic. 开头的预建主题名。",
  "CLASSIC_VIRTUAL_TOPIC_MISSING": "找不到预建的 Virtual Topic，请核对目标 Broker。",
  "CLASSIC_VIRTUAL_TOPIC_NO_BUSINESS_QUEUE": "Virtual Topic 下没有匹配的持久业务队列。请检查 Consumer.<业务名>.<Virtual Topic> 队列。",
  "CLASSIC_CONSUMER_SELECTOR_REQUIRED": "消费者未使用规定的 EVENT 选择器，或正在消费回执队列；请修复后恢复此目标。",
  "CLASSIC_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED": "Classic 已确认回执缺失，可能回退了旧备份；需核验并制定重建计划。",
  "CLASSIC_PUBLICATION_MANIFEST_MISSING_OR_CHANGED": "Classic 控制消息缺失或改变，不能沿旧断点创建空队列继续。"
});

Object.assign(window.RivomeshLegacyMessages.messages.en, {
  "classicSourceRequirements": "Choose a saved Classic connection and a dedicated durable queue. Rivomesh consumes binary messages and commits acknowledgements after journaling.",
  "classicBroker": "Classic broker name",
  "classicAdmin": "Classic Jolokia URL",
  "classicHelp": "Classic single-queue consumers use the EVENT selector. For a Virtual Topic, create the topic and the durable business queues first. Each business consumes its own queue directly. Both profiles use private receipts for recovery.",
  "classicVirtualTopic": "Precreated Virtual Topic (optional)",
  "CLASSIC_VIRTUAL_TOPIC_CONFIG_INVALID": "Enter a precreated topic whose name starts with VirtualTopic.",
  "CLASSIC_VIRTUAL_TOPIC_MISSING": "The precreated Virtual Topic was not found. Check the target broker.",
  "CLASSIC_VIRTUAL_TOPIC_NO_BUSINESS_QUEUE": "No matching durable business queue was found. Check the Consumer.<group>.<Virtual Topic> queues.",
  "CLASSIC_CONSUMER_SELECTOR_REQUIRED": "A consumer lacks the required EVENT selector or consumes receipts. Repair it before resuming this target.",
  "CLASSIC_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED": "A confirmed Classic receipt is missing, possibly after restoring an older backup. Verify history and create a rebuild plan.",
  "CLASSIC_PUBLICATION_MANIFEST_MISSING_OR_CHANGED": "Classic ownership records are missing/changed. Empty queues cannot reuse old checkpoints."
});
