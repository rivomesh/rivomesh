window.RivomeshLegacyMessages.brands ??= {};
Object.assign(window.RivomeshLegacyMessages.brands, {
  "IBM_MQ": {
    "name": "IBM MQ",
    "mark": [
      "ibm-mq.png",
      "https://www.ibm.com/products/mq"
    ],
    "endpointExample": "ibmmq://broker.example:1414/QM1/APP.SVRCONN"
  }
});

Object.assign(window.RivomeshLegacyMessages.brokerWizards, {
  "IBM_MQ": {
    "endpointHelp": "connectionIbmMqEndpointHelp",
    "source": {
      "fields": [
        {
          "label": "messageQueue",
          "name": "ibmMqSourceQueue",
          "attributes": {
            "required": true,
            "maxlength": "48",
            "pattern": "[A-Z][A-Z0-9_.\\-]{0,47}",
            "autocomplete": "off"
          }
        },
        {
          "label": "brokerSourceLimit",
          "name": "ibmMqSourceMaxKiB",
          "attributes": {
            "type": "number",
            "required": true,
            "min": "1",
            "max": "1024",
            "step": "1",
            "value": "256"
          }
        }
      ],
      "label": "IBM MQ",
      "order": 4,
      "namespace": "ibmmq",
      "requirements": "ibmMqSourceRequirements",
      "configuration": {
        "group": "ibmMq",
        "fields": {
          "queue": "ibmMqSourceQueue",
          "maxMessageBytes": {
            "input": "ibmMqSourceMaxKiB",
            "scale": 1024
          }
        }
      }
    },
    "target": {
      "form": {
        "controls": [{"order": 7, "name": "ibmTopic", "label": "ibmTopic", "value": "", "optional": true}],
        "reset": {"ibmTopic": ""},
        "settings": (field, result) => {
          const topic = field("ibmTopic").value.trim();
          if (topic) result.topic = topic;
        },
        "visible": [
          "ibmTopic",
          "stream"
        ],
        "text": [
          "stream"
        ],
        "fixed": {
          "autoCreate": false,
          "replicas": 1
        },
        "hideReplicas": true,
        "replicaReadOnly": true,
        "maxKiB": 1024,
        "labels": {
          "stream": "messageQueue"
        },
        "patterns": {
          "stream": "[A-Z][A-Z0-9_.\\\\-]{0,47}"
        },
        "help": "ibmMqTargetHelp"
      },
      "label": "IBM MQ",
      "order": 4,
      "endpointExample": "ibmmq://broker.example:1414/QM1/APP.SVRCONN",
      "extraOrder": 2,
      "sourceProducts": [
        "MYSQL"
      ],
      "changesOnly": true
    },
    "savedSource": {
      "fields": []
    }
  }
});

Object.assign(window.RivomeshLegacyMessages.messages.zh, {
  "ibmMqSourceRequirements": "选择已保存的 IBM MQ 连接和专用持久本地队列。联系队列管理员登记队列身份。目标选择 PostgreSQL。",
  "ibmTopic": "主题路径（可选，例如 orders/events）",
  "ibmMqTargetHelp": "留空时向本地队列投递。填写主题路径后，队列必须是独立的私有回执队列，需预建持久订阅。投递成功以 Broker 持久提交为准。消费应用按事件 ID 去重。",
  "IBM_MQ_SDK_UNAVAILABLE": "请让部署管理员将 IBM MQ Java 客户端和依赖加入当前执行节点的 classpath 后重启。",
  "IBM_MQ_QUEUE_IDENTITY_REQUIRED": "请联系 IBM MQ 管理员在专用队列描述设置唯一的 rivomesh:UUID 标识，再试一次。",
  "IBM_MQ_QUEUE_PERMISSION_REQUIRED": "请让 IBM MQ 管理员检查队列管理器的查询权限和该队列的 GET 或 PUT、INQ 权限。",
  "IBM_MQ_SOURCE_QUEUE_CHANGED": "当前队列身份与原位点不一致。请联系 IBM MQ 管理员恢复原队列和数据卷，核对缺口后再继续。",
  "IBM_MQ_TARGET_QUEUE_CHANGED": "当前目标队列身份已改变。请恢复原队列，并核对尚未投递的消息。",
  "connectionIbmMqEndpointHelp": "填写主机、端口、队列管理器和 SVRCONN 通道。TLS 用 ibmmqs，并在 URL 指定 cipherSuite 和编码后的 peerName。"
});

Object.assign(window.RivomeshLegacyMessages.messages.en, {
  "ibmMqSourceRequirements": "Choose a saved IBM MQ connection and a dedicated persistent local queue. Ask the queue administrator to assign its identity. Select PostgreSQL as the target.",
  "ibmTopic": "Optional topic path, e.g. orders/events",
  "ibmMqTargetHelp": "Leave blank for local queue delivery. For a topic, pre-create durable subscriptions and use a private receipt queue. A successful persistent broker commit confirms delivery. Consumers deduplicate using the event ID.",
  "IBM_MQ_SDK_UNAVAILABLE": "Ask the deployment administrator to add the IBM MQ Java client and dependencies to the executor classpath and restart it.",
  "IBM_MQ_QUEUE_IDENTITY_REQUIRED": "Ask the IBM MQ administrator to set a unique rivomesh:UUID description on the dedicated queue.",
  "IBM_MQ_QUEUE_PERMISSION_REQUIRED": "Ask the IBM MQ administrator to check queue manager inquiry and the queue’s GET or PUT and INQ permissions.",
  "IBM_MQ_SOURCE_QUEUE_CHANGED": "The queue identity differs from the checkpoint. Ask the IBM MQ administrator to restore the original queue and volume and check for gaps.",
  "IBM_MQ_TARGET_QUEUE_CHANGED": "The destination queue identity changed. Restore the original queue and check pending publications.",
  "connectionIbmMqEndpointHelp": "Enter the host, port, queue manager and SVRCONN channel. For TLS use ibmmqs with cipherSuite and URL-encoded peerName."
});
