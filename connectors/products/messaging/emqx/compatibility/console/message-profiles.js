window.RivomeshLegacyMessages.brands ??= {};
Object.assign(window.RivomeshLegacyMessages.brands, {
  "EMQX": {
    "name": "EMQX (MQTT)",
    "mark": [
      "emqx.png",
      "https://www.emqx.com/"
    ],
    "endpointExample": "mqtts://broker.example:8883"
  }
});

Object.assign(window.RivomeshLegacyMessages.brokerWizards, {
  "EMQX": {
    "endpointHelp": "emqxEndpointHelp",
    "source": {
      "fields": [
        {
          "label": "messageTopic",
          "name": "emqxSourceTopic",
          "attributes": {
            "required": true,
            "maxlength": "256",
            "autocomplete": "off"
          }
        },
        {
          "label": "emqxSourceSessionExpiry",
          "name": "emqxSourceSessionExpiry",
          "attributes": {
            "type": "number",
            "required": true,
            "min": "60",
            "max": "604800",
            "step": "1",
            "value": "86400"
          }
        },
        {
          "label": "brokerSourceLimit",
          "name": "emqxSourceMaxKiB",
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
      "label": "EMQX (MQTT)",
      "order": 3,
      "namespace": "emqx",
      "requirements": "emqxSourceRequirements",
      "configuration": {
        "group": "emqx",
        "fields": {
          "topic": "emqxSourceTopic",
          "sessionExpirySeconds": {
            "input": "emqxSourceSessionExpiry",
            "scale": 1
          },
          "maxMessageBytes": {
            "input": "emqxSourceMaxKiB",
            "scale": 1024
          }
        }
      }
    },
    "target": {
      "form": {
        "visible": [
          "topic"
        ],
        "text": [
          "topic"
        ],
        "fixed": {
          "autoCreate": false,
          "replicas": 1
        },
        "hideReplicas": true,
        "replicaReadOnly": true,
        "help": "emqxTargetHelp"
      },
      "label": "EMQX (MQTT)",
      "order": 3,
      "endpointExample": "mqtts://broker.example:8883",
      "extraOrder": 1,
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
  "emqxEndpointHelp": "同步使用 mqtts://broker:8883。浏览目录请另建仅源端连接，填写 https://管理主机:端口，账号填 API Key，密码填 API Secret。使用系统信任的证书。",
  "emqxSourceSessionExpiry": "离线会话保留时间（秒）",
  "emqxSourceRequirements": "选择已保存的 EMQX 连接和一个明确的主题。启用 Broker 持久会话，发布者使用 MQTT 5 QoS 1 和唯一事件 ID。目标选择 PostgreSQL。",
  "EMQX_SOURCE_SESSION_LOST": "原持久会话已丢失。请联系 EMQX 管理员恢复原会话存储，核对离线缺口后再恢复采集。",
  "EMQX_SOURCE_EVENT_ID_REQUIRED": "请让发布应用为每条消息设置一个唯一的 MQTT 5 用户属性 rivomesh-event-id。重投时沿用原 ID。",
  "EMQX_SOURCE_SUBSCRIPTION_REJECTED": "请让 EMQX 管理员检查当前账号对该主题的 QoS 1 订阅权限。",
  "EMQX_SOURCE_SUBSCRIPTION_CHANGED": "请让 EMQX 管理员核对原有主题订阅及 MQTT 5 订阅标识。",
  "EMQX_SOURCE_DURABLE_QOS1_REQUIRED": "请让发布应用使用 QoS 1，关闭保留标记和消息过期时间。",
  "EMQX_SOURCE_MESSAGE_TOO_LARGE": "请核对发布消息大小和任务中设置的消息大小上限。",
  "emqxTargetHelp": "指定一个 MQTT 主题。任务使用 QoS 1。先启动匹配的订阅，消费者可用事件 ID 对重放去重。",
  "EMQX_SUBSCRIBER_UNAVAILABLE": "Broker 报告没有匹配订阅。请检查主题和订阅，恢复匹配的订阅后任务会自动重试。",
  "EMQX_PUBLISH_FORBIDDEN": "Broker 拒绝发布。请让 EMQX 管理员授予连接账号对该主题的发布权限，再恢复目标。"
});

Object.assign(window.RivomeshLegacyMessages.messages.en, {
  "emqxEndpointHelp": "Use mqtts://broker:8883 for sync. For browsing, create a separate source-only connection with https://host:port, API key as username and API secret as password. Use a system-trusted certificate.",
  "emqxSourceSessionExpiry": "Offline session expiry (seconds)",
  "emqxSourceRequirements": "Choose a saved EMQX connection and one exact topic. Enable durable sessions on the broker, publish with MQTT 5 QoS 1 and a unique event ID, and select PostgreSQL as the target.",
  "EMQX_SOURCE_SESSION_LOST": "The durable session is missing. Ask your EMQX administrator to restore the original session store and check for gaps before resuming.",
  "EMQX_SOURCE_EVENT_ID_REQUIRED": "Set one unique rivomesh-event-id MQTT 5 user property on each message. Reuse its value on retries.",
  "EMQX_SOURCE_SUBSCRIPTION_REJECTED": "Ask your EMQX administrator to check the account’s permission to subscribe to the topic at QoS 1.",
  "EMQX_SOURCE_SUBSCRIPTION_CHANGED": "Ask your EMQX administrator to check the original topic subscription and MQTT 5 subscription identifier.",
  "EMQX_SOURCE_DURABLE_QOS1_REQUIRED": "Ask the publisher to use QoS 1 and disable the retain flag and message expiry.",
  "EMQX_SOURCE_MESSAGE_TOO_LARGE": "Check the published message size and the task’s message size limit.",
  "emqxTargetHelp": "Enter an MQTT topic for QoS 1 delivery. Start a matching subscriber first. Consumers can deduplicate retries by event ID.",
  "EMQX_SUBSCRIBER_UNAVAILABLE": "The broker reports no matching subscription. Check the topic and restore a matching subscriber for automatic retry.",
  "EMQX_PUBLISH_FORBIDDEN": "The broker rejected publishing. Ask the EMQX administrator to grant the connection account access to the topic, then resume."
});
