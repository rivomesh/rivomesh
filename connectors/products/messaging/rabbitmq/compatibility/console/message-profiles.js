window.RivomeshLegacyMessages.brands ??= {};
Object.assign(window.RivomeshLegacyMessages.brands, {
  "RABBITMQ": {
    "name": "RabbitMQ",
    "mark": [
      "rabbitmq.svg",
      "https://www.rabbitmq.com/"
    ],
    "endpointExample": "amqps://broker.example:5671/%2F"
  },
  "RABBITMQ_QUEUE": {
    "name": "RabbitMQ Queue",
    "mark": [
      "rabbitmq.svg",
      "https://www.rabbitmq.com/"
    ],
    "endpointExample": "amqps://broker.example:5671/%2F"
  },
  "RABBITMQ_STREAM": {
    "name": "RabbitMQ Stream",
    "mark": [
      "rabbitmq.svg",
      "https://www.rabbitmq.com/"
    ],
    "endpointExample": "rabbitmq-stream://broker.example:5552/%2F"
  }
});

Object.assign(window.RivomeshLegacyMessages.brokerWizards, {
  "RABBITMQ_QUEUE": {
    "protocol": {
      "caption": "connectionRabbitProtocol",
      "family": "RABBITMQ",
      "id": "AMQP",
      "label": "connectionRabbitAmqp",
      "endpointHelp": "connectionRabbitAmqpEndpoint"
    },
    "source": {
      "fields": [
        {
          "label": "messageQueue",
          "name": "rabbitQueueSourceQueue",
          "attributes": {
            "required": true,
            "maxlength": "255",
            "pattern": "[A-Za-z0-9][A-Za-z0-9_.\\-]{0,254}",
            "autocomplete": "off"
          }
        }
      ],
      "label": "RabbitMQ Queue",
      "order": 5,
      "namespace": "rabbitmq",
      "requirements": "rabbitQueueSourceRequirements",
      "configuration": {
        "group": "rabbitQueue",
        "fields": {
          "queue": "rabbitQueueSourceQueue"
        }
      }
    },
    "savedSource": {
      "key": "rabbitQueue",
      "fields": [
        [
          "adminUrl",
          "rabbitAdmin"
        ]
      ]
    },
    "revisionSource": true,
    "savedConnectionAlias": "RABBITMQ"
  },
  "RABBITMQ_STREAM": {
    "protocol": {
      "caption": "connectionRabbitProtocol",
      "family": "RABBITMQ",
      "id": "STREAM",
      "label": "connectionRabbitStream",
      "endpointHelp": "connectionRabbitStreamEndpoint"
    },
    "source": {
      "fields": [
        {
          "label": "messageStream",
          "name": "rabbitStreamSourceStream",
          "attributes": {
            "required": true,
            "maxlength": "128",
            "pattern": "[A-Za-z][A-Za-z0-9_.:\\-]{0,127}",
            "autocomplete": "off"
          }
        },
        {
          "label": "rabbitSuperStreamPartitions",
          "name": "rabbitStreamSourcePartitions",
          "attributes": {
            "type": "number",
            "min": "2",
            "max": "8",
            "step": "1",
            "placeholder": "3",
            "aria-describedby": "rabbit-super-stream-source-hint"
          },
          "hint": {
            "id": "rabbit-super-stream-source-hint",
            "label": "rabbitSuperStreamHint"
          }
        },
        {
          "label": "rabbitSourceConsumer",
          "name": "rabbitStreamSourceConsumer",
          "attributes": {
            "required": true,
            "maxlength": "63",
            "pattern": "[A-Za-z][A-Za-z0-9_.\\-]{0,62}",
            "autocomplete": "off"
          }
        },
        {
          "label": "brokerSourceLimit",
          "name": "rabbitStreamSourceMaxKiB",
          "attributes": {
            "type": "number",
            "min": "1",
            "max": "1024",
            "step": "1",
            "value": "256"
          }
        }
      ],
      "label": "RabbitMQ Stream",
      "order": 6,
      "namespace": "rabbitmq",
      "requirements": "rabbitStreamSourceRequirements",
      "configuration": {
        "group": "rabbitStream",
        "fields": {
          "stream": "rabbitStreamSourceStream",
          "consumer": "rabbitStreamSourceConsumer",
          "superStreamPartitions": {
            "input": "rabbitStreamSourcePartitions",
            "scale": 1
          },
          "maxMessageBytes": {
            "input": "rabbitStreamSourceMaxKiB",
            "scale": 1024
          }
        },
        "optional": [
          "superStreamPartitions",
          "maxMessageBytes"
        ]
      },
      "startLabel": "wizardStartEarliest"
    },
    "target": {
      "form": {
        "controls": [
          {
            "order": 2,
            "name": "superStreamPartitions",
            "label": "rabbitSuperStreamPartitions",
            "value": "",
            "type": "number",
            "optional": true,
            "min": 2,
            "max": 8
          }
        ],
        "visible": [
          "stream",
          "superStreamPartitions"
        ],
        "text": [
          "stream"
        ],
        "optionalNumber": [
          "superStreamPartitions"
        ],
        "fixed": {
          "autoCreate": false,
          "replicas": 1
        },
        "replicaReadOnly": true,
        "help": "rabbitNativeTargetHelp"
      },
      "label": "RabbitMQ Stream",
      "order": 2,
      "endpointExample": "rabbitmq-stream://127.0.0.1:5552/%2F",
      "extraOrder": 4,
      "sourceProducts": [
        "MYSQL",
        "@jdbcWorkspace",
        "ORACLE",
        "SQLSERVER",
        "ROCKETMQ"
      ],
      "changesOnly": true
    },
    "savedSource": {
      "fields": []
    },
    "revisionSource": true
  },
  "RABBITMQ": {
    "capabilityGroup": {
      "verifiedRoles": [
        "RABBITMQ:SINK",
        "RABBITMQ_QUEUE:SOURCE",
        "RABBITMQ_STREAM:SOURCE",
        "RABBITMQ_STREAM:SINK"
      ]
    },
    "protocol": {
      "caption": "connectionRabbitProtocol",
      "family": "RABBITMQ",
      "id": "AMQP",
      "label": "connectionRabbitAmqp",
      "endpointHelp": "connectionRabbitAmqpEndpoint"
    },
    "target": {
      "form": {
        "controls": [
          {
            "order": 4,
            "name": "rabbitReceiptStream",
            "label": "rabbitReceiptStream",
            "value": "",
            "type": "checkbox",
            "optional": true,
            "refresh": true
          },
          {
            "order": 5,
            "name": "rabbitExchange",
            "label": "rabbitExchange",
            "value": "",
            "type": "text",
            "maxLength": 255,
            "optional": true
          }
        ],
        "visible": [
          "rabbitReceiptStream",
          "rabbitExchange"
        ],
        "optionalText": [
          "rabbitExchange"
        ],
        "conditional": {
          "adminUrl": {
            "field": "rabbitReceiptStream",
            "checked": true
          }
        },
        "labels": {
          "adminUrl": "rabbitAdmin"
        },
        "reset": {
          "adminUrl": "http://127.0.0.1:15672",
          "rabbitReceiptStream": false,
          "rabbitExchange": ""
        },
        "fixed": {
          "queueType": "quorum"
        },
        "whenChecked": {
          "rabbitReceiptStream": [
            "adminUrl"
          ]
        }
      },
      "label": "RabbitMQ",
      "order": 1,
      "endpointExample": "amqp://127.0.0.1:5672",
      "extraOrder": 3,
      "retainedReviewFlag": "rabbitReceiptReviewAvailable"
    },
    "savedSourceAlias": "RABBITMQ_QUEUE"
  }
});

Object.assign(window.RivomeshLegacyMessages.messages.zh, {
  "adapterRecovery_OPTIONAL_RABBIT_RECEIPT_STREAM": "可选 RabbitMQ 回执流",
  "rabbitReceiptStream": "启用 RabbitMQ 回执流",
  "rabbitExchange": "预建交换机（可选，需启用回执流）",
  "RABBIT_EXCHANGE_CONFIG_INVALID": "请填写有效的预建交换机名称并启用回执流。专用离线队列配置不适用于交换机。",
  "RABBIT_EXCHANGE_MISSING_REQUIRES_PLAN": "找不到原交换机。恢复原交换机及其绑定，或按切换方案恢复投递。",
  "RABBIT_EXCHANGE_TOPOLOGY_CHANGED": "交换机类型、持久化配置或归属标记有误。请核对原交换机，再恢复投递。",
  "rabbitAdmin": "RabbitMQ 管理 API 地址",
  "rabbitSourceConsumer": "任务专用消费者名称",
  "rabbitQueueSourceRequirements": "选择保存的 RabbitMQ 连接和专用 Quorum 队列。发布者必须为每条持久消息设置唯一消息 ID。",
  "rabbitSuperStreamPartitions": "Super Stream 分区数（可选）",
  "rabbitSuperStreamHint": "留空时使用单个 Stream。使用 Super Stream 时填写已创建的 2 到 8 个分区。",
  "rabbitStreamSourceRequirements": "选择保存的 RabbitMQ Stream 连接和专用消费者。首次从最早保留的位点开始，重启后沿用原位点。",
  "RABBIT_UNROUTABLE": "RabbitMQ 未找到路由队列，投递已暂停。检查交换机绑定或目标队列后恢复。",
  "rabbitNativeTargetHelp": "填写管理员预先创建的空 Stream 或 Super Stream。Super Stream 需要填写分区数。请为此任务保留各分区从第一条消息起的历史，以便重启后核对发布位点。",
  "RABBIT_SUPER_STREAM_PARTITION_CONFIG_INVALID": "分区数填 2 到 8，或留空使用单个 Stream。请填写 RabbitMQ 已创建的逻辑名称。",
  "RABBIT_STREAM_SOURCE_SUPER_STREAM_PARTITIONS_CHANGED": "源分区与任务配置不一致。请 RabbitMQ 管理员核对 vhost，并恢复原 Super Stream 分区和绑定，再恢复任务。",
  "RABBIT_STREAM_TARGET_SUPER_STREAM_PARTITIONS_CHANGED": "目标分区与任务配置不一致。请 RabbitMQ 管理员核对 vhost，并恢复原分区、绑定和消息历史，再恢复目标。",
  "RABBIT_STREAM_SOURCE_TLS_REJECTED": "Stream 源证书校验失败。请执行节点管理员核对 CA、证书有效期和 Broker 公布的地址。",
  "RABBIT_STREAM_TARGET_TLS_REJECTED": "Stream 目标证书校验失败。请执行节点管理员核对 CA、证书有效期和 Broker 公布的地址。",
  "RABBIT_STREAM_TARGET_STREAM_MISSING": "找不到目标 Stream。首次运行请让 Broker 管理员预建任务专用 Stream。续传时请恢复原来的 Stream 和存储。",
  "RABBIT_STREAM_TARGET_ORIGIN_MISSING": "当前 Stream 缺少原发布历史。请让 Broker 管理员恢复原存储，并由 RivoMesh 运维核对原回执。",
  "RABBIT_STREAM_TARGET_ALREADY_OWNED": "目标 Stream 已有其他发布历史。请让 Broker 管理员提供任务独占的空 Stream。",
  "RABBIT_STREAM_TARGET_ORIGIN_EXPIRED": "目标 Stream 的第一条记录已过保留期。请让 Broker 管理员恢复原历史，或与 RivoMesh 运维制定重建方案。",
  "connectionRabbitProtocol": "RabbitMQ 协议",
  "connectionRabbitAmqp": "AMQP 队列",
  "connectionRabbitStream": "原生 Stream",
  "connectionRabbitAmqpEndpoint": "填写 AMQP 监听地址，使用 amqp:// 或 amqps://。",
  "connectionRabbitStreamEndpoint": "填写 Broker 公布的 Stream 地址。多个地址用英文逗号连接，不加空格。TLS 使用 rabbitmq-stream+tls://，证书由执行节点校验。",
  "TARGET_ADDITION_RABBIT_OPERATOR_REQUIRED": "请在通过验收的 RabbitMQ 4.3.8 Broker 主机上使用 add-prepared-rabbit-target 核验并追加准备好的目标。",
  "RABBIT_OFFLINE_RATIS_OWNER_REQUIRED": "请在准备好的 RabbitMQ 目标中填入当前任务所属节点的 ID。",
  "RABBIT_OFFLINE_RATIS_WRONG_OWNER": "当前任务所属节点与 RabbitMQ 准备记录不符。请在 Broker 主机上的原所属节点恢复任务，再重新预检。",
  "RABBIT_OFFLINE_RATIS_TOOLS_REQUIRED": "请让管理员为 Broker 主机上的任务所属节点配置 RabbitMQ 命令和只读审计凭据，再重新预检。",
  "RABBIT_OFFLINE_RATIS_VHOST_RESERVED": "该 vhost 已为另一个管理操作保留。请核对目标地址和进行中的追加记录。",
  "RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED": "请检查 Broker 健康状态、集群成员及流副本，待相关节点状态一致后再预检。",
  "RABBIT_OFFLINE_BROKER_PROTOCOL_UNSUPPORTED": "请核对各 Broker 的监听协议。三 Broker 档案已验收 AMQP、Stream、HTTP 管理及集群监听。",
  "RABBIT_OFFLINE_EXCLUSIVE_WRITER_REQUIRED": "请核对发布账号的连接上限和专用 vhost 的维护权限。三 Broker 档案需要在追加期间保持发布关闭。",
  "RABBIT_OFFLINE_WRITER_DRAIN_UNVERIFIED": "专用 vhost 中仍可能有其他连接。请排空旧客户端和 Stream 连接，再重新预检。",
  "RABBIT_OFFLINE_VHOST_ACL_UNVERIFIED": "请核对专用 vhost 在各节点上的账号权限，并保持维护期间的权限配置。",
  "RABBIT_OFFLINE_ORIGIN_HEAD_CHANGED": "起点标记或流末尾已经变化。请核对原生回执和各副本，保留原任务位点。"
});

Object.assign(window.RivomeshLegacyMessages.messages.en, {
  "adapterRecovery_OPTIONAL_RABBIT_RECEIPT_STREAM": "Optional RabbitMQ receipt stream",
  "rabbitReceiptStream": "Enable RabbitMQ receipt stream",
  "rabbitExchange": "Precreated exchange (optional, requires receipt stream)",
  "RABBIT_EXCHANGE_CONFIG_INVALID": "Enter a valid precreated exchange name and enable the receipt stream. The prepared offline queue profile does not support exchanges.",
  "RABBIT_EXCHANGE_MISSING_REQUIRES_PLAN": "The original exchange is missing. Restore it and its bindings or follow the target cutover plan.",
  "RABBIT_EXCHANGE_TOPOLOGY_CHANGED": "The exchange type, durability or ownership marker is invalid. Verify the original exchange before resuming.",
  "rabbitAdmin": "RabbitMQ management API URL",
  "rabbitSourceConsumer": "Dedicated consumer name",
  "rabbitQueueSourceRequirements": "Choose a saved RabbitMQ connection and a dedicated quorum queue. The publisher must assign every persistent message a unique ID.",
  "rabbitSuperStreamPartitions": "Super Stream partitions (optional)",
  "rabbitSuperStreamHint": "Leave blank for a single stream. For a Super Stream, enter its existing partition count from 2 to 8.",
  "rabbitStreamSourceRequirements": "Choose a saved RabbitMQ Stream connection and a dedicated consumer. The first run starts at the earliest retained offset. Restarts use the saved position.",
  "RABBIT_UNROUTABLE": "RabbitMQ returned an unroutable publication. Check the exchange bindings or destination queue before resuming.",
  "rabbitNativeTargetHelp": "Enter an empty Stream or Super Stream created by the broker administrator. For a Super Stream, enter its partition count. Dedicate the destination to this task and retain each partition from its first message.",
  "RABBIT_SUPER_STREAM_PARTITION_CONFIG_INVALID": "Enter a count from 2 to 8 or leave it blank for a single stream. Use the logical name already created in RabbitMQ.",
  "RABBIT_STREAM_SOURCE_SUPER_STREAM_PARTITIONS_CHANGED": "The source partitions differ from the task configuration. Ask the RabbitMQ administrator to check the vhost and restore the original partitions and bindings before resuming.",
  "RABBIT_STREAM_TARGET_SUPER_STREAM_PARTITIONS_CHANGED": "The destination partitions differ from the task configuration. Ask the RabbitMQ administrator to check the vhost and restore the original partitions, bindings and retained messages before resuming.",
  "RABBIT_STREAM_SOURCE_TLS_REJECTED": "Stream source certificate verification failed. Ask the executor administrator to check the CA, certificate validity and advertised broker address.",
  "RABBIT_STREAM_TARGET_TLS_REJECTED": "Stream destination certificate verification failed. Ask the executor administrator to check the CA, certificate validity and advertised broker address.",
  "RABBIT_STREAM_TARGET_STREAM_MISSING": "The target stream is missing. Ask the broker administrator to provision a dedicated stream for a new task or restore the original stream and storage for a restart.",
  "RABBIT_STREAM_TARGET_ORIGIN_MISSING": "The stream lacks its original publication history. Ask the broker administrator to restore the original store and RivoMesh operations to verify the saved receipt.",
  "RABBIT_STREAM_TARGET_ALREADY_OWNED": "The target stream has another publication history. Ask the broker administrator for a dedicated empty stream.",
  "RABBIT_STREAM_TARGET_ORIGIN_EXPIRED": "The first stream record is past retention. Ask the broker administrator to restore its history, or plan a rebuild with RivoMesh operations.",
  "connectionRabbitProtocol": "RabbitMQ protocol",
  "connectionRabbitAmqp": "AMQP queues",
  "connectionRabbitStream": "Native Stream",
  "connectionRabbitAmqpEndpoint": "Enter the AMQP listener address using amqp:// or amqps://.",
  "connectionRabbitStreamEndpoint": "Enter the advertised Stream addresses separated by commas without spaces. Use rabbitmq-stream+tls:// for TLS with executor certificate verification.",
  "TARGET_ADDITION_RABBIT_OPERATOR_REQUIRED": "Run add-prepared-rabbit-target on the verified RabbitMQ 4.3.8 broker host to verify and append the prepared destination.",
  "RABBIT_OFFLINE_RATIS_OWNER_REQUIRED": "Enter the current task owner ID in the prepared RabbitMQ destination.",
  "RABBIT_OFFLINE_RATIS_WRONG_OWNER": "The task owner differs from the RabbitMQ preparation. Recover the task on its original owner on the broker host and review again.",
  "RABBIT_OFFLINE_RATIS_TOOLS_REQUIRED": "Ask an administrator to configure the RabbitMQ tools and read-only audit credentials for the owner on the broker host, then review again.",
  "RABBIT_OFFLINE_RATIS_VHOST_RESERVED": "Another management operation reserved this vhost. Check the destination and in-progress additions.",
  "RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED": "Check broker health, membership and stream replicas. Run the review again when the relevant nodes agree.",
  "RABBIT_OFFLINE_BROKER_PROTOCOL_UNSUPPORTED": "Check the listeners on each broker. This profile covers AMQP, Stream, management HTTP and cluster listeners.",
  "RABBIT_OFFLINE_EXCLUSIVE_WRITER_REQUIRED": "Check the publisher connection limit and maintenance permissions on the dedicated vhost. Keep publishing disabled during a three-broker addition.",
  "RABBIT_OFFLINE_WRITER_DRAIN_UNVERIFIED": "Drain previous clients and Stream connections on the dedicated vhost, then review again.",
  "RABBIT_OFFLINE_VHOST_ACL_UNVERIFIED": "Check account permissions on the dedicated vhost on each node and retain the maintenance permissions.",
  "RABBIT_OFFLINE_ORIGIN_HEAD_CHANGED": "The origin marker or stream tail changed. Check the native receipt and its replicas and retain the original task position."
});
