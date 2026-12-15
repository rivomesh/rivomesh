window.RivomeshLegacyMessages.brands ??= {};
Object.assign(window.RivomeshLegacyMessages.brands, {
  "ROCKETMQ": {
    "name": "RocketMQ",
    "mark": [
      "rocketmq.png",
      "https://rocketmq.apache.org/"
    ],
    "endpointExample": "rocketmq://nameserver.example:9876"
  }
});

Object.assign(window.RivomeshLegacyMessages.brokerWizards, {
  "ROCKETMQ": {
    "source": {
      "fields": [
        {
          "label": "messageTopic",
          "name": "rocketSourceTopic",
          "attributes": {
            "required": true,
            "maxlength": "127",
            "pattern": "[A-Za-z0-9][A-Za-z0-9_\\-]{0,126}",
            "autocomplete": "off"
          }
        },
        {
          "label": "kafkaSourceGroup",
          "name": "rocketSourceGroup",
          "attributes": {
            "required": true,
            "maxlength": "62",
            "pattern": "[A-Za-z0-9][A-Za-z0-9_\\-]{0,61}",
            "autocomplete": "off"
          }
        },
        {
          "label": "messageSourceStart",
          "name": "rocketSourceStart",
          "choices": [
            {
              "value": "EARLIEST",
              "label": "messageStartEarliest"
            },
            {
              "value": "LATEST",
              "label": "messageStartLatest"
            }
          ]
        }
      ],
      "label": "RocketMQ",
      "order": 7,
      "namespace": "rocketmq",
      "requirements": "rocketSourceRequirements",
      "configuration": {
        "group": "rocketmq",
        "fields": {
          "topic": "rocketSourceTopic",
          "groupId": "rocketSourceGroup",
          "start": "rocketSourceStart"
        }
      },
      "nativeRelay": true
    },
    "target": {
      "form": {
        "controls": [
          {
            "order": 7,
            "name": "broker",
            "label": "rocketBroker",
            "value": "broker-a"
          },
          {
            "order": 8,
            "name": "minimumRetentionHours",
            "label": "rocketRetention",
            "value": "87600",
            "type": "number",
            "min": 1,
            "max": 2147483647
          },
          {
            "order": 10, "name": "rocketmqQueues", "label": "rocketmqQueues",
            "type": "number", "min": 2, "max": 24, "optional": true, "value": ""
          },
          {
            "order": 9,
            "name": "rocketmqControllerEndpoints",
            "label": "rocketControllerEndpoints",
            "value": "",
            "optional": true
          }
        ],
        "visible": [
          "topic",
          "routeByKey",
          "cluster",
          "broker",
          "rocketmqQueues",
          "minimumRetentionHours",
          "rocketmqControllerEndpoints"
        ],
        "text": [
          "topic",
          "cluster",
          "broker"
        ],
        "whenChecked": {"routeByKey": []},
        "optionalNumber": ["rocketmqQueues"],
        "number": [
          "minimumRetentionHours"
        ],
        "reset": {
          "routeByKey": false,
          "rocketmqQueues": "",
          "cluster": "BusinessCluster"
        },
        "labels": {
          "topic": "rocketTopicPrefix",
          "cluster": "rocketCluster"
        },
        "adjust": {
          "topic": {
            "pattern": "^[A-Za-z][A-Za-z0-9_-]{0,47}$",
            "value": "rivomesh_events"
          }
        },
        "replicaLimit": 1,
        "replicaReadOnly": true,
        "help": "rocketHelp"
      },
      "label": "RocketMQ",
      "order": 7,
      "endpointExample": "rocketmq://127.0.0.1:9876",
      "extraOrder": 7,
      "retainedReview": true
    },
    "savedSource": {
      "key": "rocketmq",
      "fields": [
        [
          "cluster",
          "rocketCluster"
        ],
        [
          "broker",
          "rocketBroker"
        ],
        [
          "endpoints",
          "rocketSourceEndpoints",
          true
        ]
      ]
    },
    "revisionSource": true,
    "sourceCredentialLabels": {
      "username": "connectionRocketAccessKey",
      "credential": "connectionRocketSecretKey"
    }
  }
});

(() => {
 const form=window.RivomeshLegacyMessages.brokerWizards.ROCKETMQ.target.form;
 function endpoints(control){
  const configured=control.value.trim();
  return configured?configured.split(',').map(endpoint=>endpoint.trim()):[];
 }
 form.validate=(field,t)=>{
  const controller=field('rocketmqControllerEndpoints'),replicas=field('replicas');
  const values=endpoints(controller);
  const valid=values.length<=5&&new Set(values).size===values.length&&values.every(endpoint=>{
   if(endpoint.length>384||!/^[!-~]+$/.test(endpoint))return false;
   try{
    const url=new URL(endpoint);
    return url.protocol==='rocketmq:'&&Boolean(url.hostname)&&Number(url.port)>0
     &&!url.username&&!url.password&&!url.pathname&&!url.search&&!url.hash;
   }catch{return false;}
  });
  controller.setCustomValidity(valid?'':t('ROCKETMQ_CONTROLLER_ENDPOINTS_INVALID'));
  replicas.min=replicas.max=replicas.value=values.length?'2':'1';
 };
 form.validateOnInput='rocketmqControllerEndpoints';
 form.settings=(field,result)=>{
  const values=endpoints(field('rocketmqControllerEndpoints'));
  result.replicas=values.length?2:1;
  if(values.length)result.rocketmqControllerEndpoints=values;
 };
})();

Object.assign(window.RivomeshLegacyMessages.messages.zh, {
  "rocketSourceRequirements": "选择保存的 RocketMQ 连接、单队列主题和任务专用消费组。重启后沿用已保存位点。使用 ACL 2.0 时，在连接的源端账号中保存 AccessKey 和 SecretKey。",
  "ROCKETMQ_SOURCE_CREDENTIAL_PAIR_REQUIRED": "启用 RocketMQ ACL 时，源端账号和凭据必须同时填写。",
  "ROCKETMQ_SOURCE_ACCESS_REJECTED": "RocketMQ Broker 拒绝了源端请求。请让 Broker 管理员检查 AccessKey、SecretKey 和 Broker 配置、主题及消费组权限。",
  "ROCKETMQ_SOURCE_ACL2_REQUIRED": "已配置源端凭据。请让 RocketMQ 管理员检查 Broker 是否已启用 ACL 2.0 认证和授权。",
  "rocketControllerEndpoints": "全部 RocketMQ Controller 地址（可选，逗号分隔）",
  "ROCKETMQ_CONTROLLER_ENDPOINTS_INVALID": "填写带端口的 rocketmq://地址，最多五个且不能重复。",
  "ROCKETMQ_CONTROLLER_ROUTE_RETRY": "正在等待 Controller 多数派、NameServer 主节点和至少两个同步副本。请核对是否填齐了 Controller 通告的地址。",
  "ROCKETMQ_CONTROLLER_POLICY_REQUIRES_PLAN": "RocketMQ Controller 复制或选主策略不符合当前档案，请核对三个副本。",
  "ROCKETMQ_CONTROLLER_TOPIC_METADATA_PENDING": "正在等待当前代次主题的单队列配置同步到所有活跃同步副本。",
  "ROCKETMQ_CONTROLLER_RECEIPT_RETRY": "尚未核实原生回执，保持原投递进度并重试。",
  "rocketBroker": "RocketMQ Broker 名称",
  "rocketCluster": "RocketMQ 集群名称",
  "rocketTopicPrefix": "专用 Topic 前缀（自动追加任务代次标识）",
  "rocketmqQueues": "单 Broker 队列数（可选，2–24）",
  "ROCKETMQ_QUEUE_PROFILE_INVALID": "多队列需要单 Broker、2–24 个队列并关闭缺口通知。",
  "rocketRetention": "要求的最短历史保留小时数",
  "ROCKETMQ_SYNCHRONOUS_DISK_REQUIRED": "Broker 必须同步刷盘并关闭暂存池。",
  "ROCKETMQ_RETENTION_REQUIRES_PLAN": "历史保留或强制清理配置不符合要求，请检查恢复计划。",
  "rocketHelp": "RocketMQ 使用可信网络内的原生 TCP。默认单 Broker 保存一份同步刷盘副本；填写受信 Controller 地址可启用三个 Broker 副本、至少两个在线同步副本的模式。下游按事件 ID 去重。",
  "ROCKETMQ_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED": "已确认消息不存在，请核验目标备份/保留策略并制定重建计划。",
  "ROCKETMQ_CONFIRMED_HISTORY_CHANGED_REBUILD_REQUIRED": "已确认消息的位置或内容改变，目标可能回退或被替换，需要重建核验。",
  "ROCKETMQ_PROGRESS_INVALID": "原生回执格式或目标绑定不符，请核验版本和元数据。",
  "connectionRocketAccessKey": "独立 AccessKey（ACL 2.0）",
  "connectionRocketSecretKey": "独立 SecretKey（ACL 2.0）",
  "rocketSourceEndpoints": "其他 NameServer（可选，逗号分隔）"
});

Object.assign(window.RivomeshLegacyMessages.messages.en, {
  "rocketSourceRequirements": "Choose a saved RocketMQ connection, a single-queue topic and a dedicated consumer group. Restarts use the saved position. For ACL 2.0, save the AccessKey and SecretKey in the connection’s source role.",
  "ROCKETMQ_SOURCE_CREDENTIAL_PAIR_REQUIRED": "Enter both source credentials to use RocketMQ ACL.",
  "ROCKETMQ_SOURCE_ACCESS_REJECTED": "The RocketMQ broker rejected a source request. Ask the broker administrator to check the AccessKey, SecretKey, and permissions for broker configuration, the topic and consumer group.",
  "ROCKETMQ_SOURCE_ACL2_REQUIRED": "Source credentials are configured. Ask the RocketMQ administrator to verify that ACL 2.0 authentication and authorization are enabled on the broker.",
  "rocketControllerEndpoints": "All RocketMQ Controller URLs (optional, comma-separated)",
  "ROCKETMQ_CONTROLLER_ENDPOINTS_INVALID": "Enter up to five distinct rocketmq:// addresses with explicit ports.",
  "ROCKETMQ_CONTROLLER_ROUTE_RETRY": "Waiting for a Controller majority, the NameServer master route and two synchronized replicas. Check that every advertised Controller address is configured.",
  "ROCKETMQ_CONTROLLER_POLICY_REQUIRES_PLAN": "The RocketMQ Controller election or replica policy differs from the supported three-member profile.",
  "ROCKETMQ_CONTROLLER_TOPIC_METADATA_PENDING": "Waiting for this generation’s one-queue topic metadata on all live in-sync replicas.",
  "ROCKETMQ_CONTROLLER_RECEIPT_RETRY": "The native receipt is unverified. Publication will retry from the previous confirmation.",
  "rocketBroker": "RocketMQ broker name",
  "rocketCluster": "RocketMQ cluster name",
  "rocketTopicPrefix": "Dedicated topic prefix (generation suffix added)",
  "rocketmqQueues": "Single-broker queues (optional, 2–24)",
  "ROCKETMQ_QUEUE_PROFILE_INVALID": "Use 2–24 queues on one broker with gap notices disabled.",
  "rocketRetention": "Minimum required retention hours",
  "ROCKETMQ_SYNCHRONOUS_DISK_REQUIRED": "Broker must use synchronous disk flush and disable the transient pool.",
  "ROCKETMQ_RETENTION_REQUIRES_PLAN": "Retention or forced cleanup does not meet the recovery plan.",
  "rocketHelp": "RocketMQ uses native TCP on a trusted network. The default broker uses one synchronous disk copy. Trusted Controller URLs enable the three-broker profile with at least two live synchronized copies. Consumers deduplicate event IDs.",
  "ROCKETMQ_CONFIRMED_HISTORY_MISSING_REBUILD_REQUIRED": "A confirmed message is missing. Verify backup/retention and create a rebuild plan.",
  "ROCKETMQ_CONFIRMED_HISTORY_CHANGED_REBUILD_REQUIRED": "Confirmed message position or content changed. Verify destination rollback/replacement before rebuilding.",
  "ROCKETMQ_PROGRESS_INVALID": "Native receipt format or resource binding differs; verify version and metadata.",
  "connectionRocketAccessKey": "Separate AccessKey (ACL 2.0)",
  "connectionRocketSecretKey": "Separate SecretKey (ACL 2.0)",
  "rocketSourceEndpoints": "Additional NameServers (optional, comma-separated)"
});
