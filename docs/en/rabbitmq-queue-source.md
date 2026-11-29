# RabbitMQ queue source

[中文](../zh-CN/rabbitmq-queue-source.md)

This profile consumes existing and incoming messages from one durable RabbitMQ quorum queue into PostgreSQL. A queue delivers messages to one consumer and removes confirmed messages. The task starts with messages still available on the queue. Historical seeking and independent subscriptions use the RabbitMQ Stream profile or separate queues.

## Prepare the queue

1. Declare a durable quorum queue dedicated to the task. Disable expiration, retention policies that delete queued messages, and retry limits. Set `x-delivery-limit=-1` and set `x-rivomesh-ingress-instance` to a lowercase UUID unique to the physical queue. Allocate a new ID when replacing the queue.
2. Publish persistent messages with a stable, unique AMQP `message-id` and no expiration. Reuse the ID only for retries of the same message. Use printable letters, digits, dots, underscores, colons and hyphens in the ID. The maximum supported length is 255 characters.
3. Scope consume access to this queue and give the task's account read access to its RabbitMQ management metadata. Configure the AMQP and management endpoints for the same cluster and virtual host. For TLS, use AMQPS and HTTPS together. The profile verifies the management cluster against the AMQP connection and reads the queue's actual identity and policy. [RabbitMQ quorum queues](https://www.rabbitmq.com/docs/quorum-queues) · [Publisher message properties](https://www.rabbitmq.com/docs/publishers)

For a saved **RabbitMQ Queue** source connection, set the AMQP endpoint, management endpoint, username and password on the connection. The task selects the queue and the PostgreSQL schema. Use separate destination tables when combining Queue and Stream tasks because their source identities and record formats differ.

```yaml
source:
  type: RABBITMQ_QUEUE
  clusterId: orders-rabbit
  username: rivomesh
  password: "${RABBITMQ_PASSWORD}"
  rabbitQueue:
    url: amqp://rabbit:5672
    adminUrl: http://rabbit:15672
    queue: orders
databases: [rabbitmq]
```

Set the PostgreSQL destination to `INCREMENTAL_ONLY`, map `rabbitmq` to its business schema, and use a different schema for management receipts. Run `check` and then `run` with the task file.

## Data and recovery

PostgreSQL stores the original message ID, queue identity, exchange, routing key, binary body and typed message properties. Broker delivery counters can change during redelivery and are excluded from stable message identity and exported properties. The primary key is `(source_id, queue_instance, message_id)`.

The worker manually acknowledges on the same AMQP channel after the journal records the message. If the journal write fails, channel close returns the unacknowledged delivery to the queue. An identical message that returns after an uncertain acknowledgement reuses the original journal receipt. Reusing the same ID for changed content stops capture with `TRANSACTION_CONTENT_CHANGED`. Review the source producer's IDs before resuming. [RabbitMQ consumer acknowledgements](https://www.rabbitmq.com/docs/confirms)

If the queue or its identity changes, keep the original journal and restore the original queue or approve a new task. Confirm the same management virtual host, quorum, and retention settings before starting. Broker leader election across hosts and other queue types require separate acceptance.

[Native fixture](../../tests/rabbit-queue-ingress-run.py)
