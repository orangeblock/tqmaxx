# Semantics register

Every behaviour the simulation implements for a real system is listed here with its source.
Code references rules by ID in a comment (`// ref: RMQ-AUTO-REQUEUE`). The UI shows the same links.

Rules for this file:
- **Documented**: stated in the linked page. The note paraphrases the page; it is not a quote.
- **Assumption**: the docs are silent, but the simulation has to pick something. These are shown in the UI as assumptions and are the first things to revisit.
- **App behaviour**: not part of the stack. It is code the user writes, such as a retry loop or an error handler, so it is a knob.
- Nothing is implemented without one of these three labels.

Versions modelled (checked 2026-12-03): RabbitMQ 4.4.1, Celery 5.7.0, kombu 5.7.0, Redis 8.12.0.
Sources: rabbitmq.com/release-information, pypi.org/project/celery, pypi.org/project/kombu, github.com/redis/redis/releases.

## Phase 1: RabbitMQ with plain AMQP 0-9-1 clients

| ID | Rule | Source | Status |
|---|---|---|---|
| AMQP-DEFAULT-EXCHANGE | The default exchange has an empty name and is a pre-declared direct exchange. Every queue is bound to it with the queue name as routing key. A direct exchange routes when routing key = binding key. | [amqp-concepts#exchange-default](https://www.rabbitmq.com/tutorials/amqp-concepts#exchange-default), [#exchange-direct](https://www.rabbitmq.com/tutorials/amqp-concepts#exchange-direct) | Documented |
| AMQP-UNROUTABLE | An unroutable message published without `mandatory` is discarded (or sent to an alternate exchange). With `mandatory` it is returned to the publisher. | [publishers#unroutable](https://www.rabbitmq.com/docs/publishers#unroutable) | Documented. The rule is coded, but phase 1 never produces an unroutable message. |
| RMQ-FIFO | A queue is FIFO. Redelivery with several active consumers can change the order. | [queues#message-ordering](https://www.rabbitmq.com/docs/queues#message-ordering) | Documented |
| RMQ-DURABILITY | A durable queue is recovered on node boot together with its persistent messages. Transient messages are discarded during recovery, even in a durable queue. | [queues#durability](https://www.rabbitmq.com/docs/queues#durability) | Documented |
| RMQ-NO-TRANSIENT-QUEUES | Transient non-exclusive classic queues are deprecated and cannot be declared by default from 4.3.0. The sim therefore offers only durable queues. | [queues#durability](https://www.rabbitmq.com/docs/queues#durability) | Documented |
| RMQ-DELIVERY-MODE | `delivery_mode` 2 = persistent, 1 = transient. A durable queue does not make a message persistent. | [consumers#message-properties](https://www.rabbitmq.com/docs/consumers#message-properties), [amqp-concepts#messages](https://www.rabbitmq.com/tutorials/amqp-concepts#messages) | Documented |
| RMQ-CONFIRM-WHEN | With publisher confirms, `basic.ack` is sent once all target queues accept the message. For a persistent message in a durable queue that means after it is written to disk. Disk writes are batched every few hundred ms. | [confirms#when-publishes-are-confirmed](https://www.rabbitmq.com/docs/confirms#when-publishes-are-confirmed), [#publisher-confirms-latency](https://www.rabbitmq.com/docs/confirms#publisher-confirms-latency) | Documented. The batch interval is modelled as 0.25 s: **Assumption A4**. |
| RMQ-CONFIRM-GUARANTEE | A persistent message that has not reached disk is lost if the node fails, and no confirm is sent for it. | [confirms#publisher-confirms-and-guaranteed-delivery](https://www.rabbitmq.com/docs/confirms#publisher-confirms-and-guaranteed-delivery) | Documented |
| RMQ-PUBLISH-INTERRUPTION | When a connection fails, data already written to the socket is not guaranteed to arrive. A publisher should treat unconfirmed messages as undelivered. | [publishers#connection-interruption](https://www.rabbitmq.com/docs/publishers#connection-interruption) | Documented |
| RMQ-PUBLISH-WHEN-DOWN | While the connection is down, no publishes go through and clients do not queue them internally. | [publishers](https://www.rabbitmq.com/docs/publishers) (connection recovery section) | Documented |
| RMQ-ACK-MODES | In automatic ack mode a message counts as delivered as soon as it is sent. If the connection or channel closes first, it is lost. Manual mode waits for `basic.ack`. | [confirms#acknowledgement-modes](https://www.rabbitmq.com/docs/confirms#acknowledgement-modes) | Documented |
| RMQ-AUTO-REQUEUE | Unacked deliveries are requeued automatically when their channel or connection closes. Redeliveries carry `redelivered=true`. | [confirms#automatic-requeueing](https://www.rabbitmq.com/docs/confirms#automatic-requeueing) | Documented |
| RMQ-REQUEUE-POSITION | A requeued message goes back to its original position if possible, otherwise closer to the head. | [confirms#consumer-nacks-requeue](https://www.rabbitmq.com/docs/confirms#consumer-nacks-requeue) | Documented for nack/reject. Applying the same rule to on-close requeue is **Assumption A1**. |
| RMQ-NACK | `basic.reject`/`basic.nack` with requeue=true puts the message back. With requeue=false it is dead-lettered if a DLX is configured, otherwise discarded. | [confirms#consumer-nacks-requeue](https://www.rabbitmq.com/docs/confirms#consumer-nacks-requeue) | Documented. There is no DLX in phase 1. |
| RMQ-DELIVERY-TAGS | Delivery tags are per channel and grow monotonically. | [confirms#consumer-acks-delivery-tags](https://www.rabbitmq.com/docs/confirms#consumer-acks-delivery-tags) | Documented |
| RMQ-PREFETCH | `basic.qos` prefetch caps unacked deliveries. RabbitMQ applies it to each consumer separately. 0 means unlimited. | [consumer-prefetch#overview](https://www.rabbitmq.com/docs/consumer-prefetch#overview), [#single-consumer](https://www.rabbitmq.com/docs/consumer-prefetch#single-consumer) | Documented |
| RMQ-AUTOACK-NO-PREFETCH | With automatic acknowledgement there is no prefetch limit, so consumers can be overwhelmed. Some client libraries apply TCP back pressure. | [confirms#acknowledgement-modes](https://www.rabbitmq.com/docs/confirms#acknowledgement-modes) | Documented. Client TCP back pressure is not modelled: the broker delivers everything ready. |
| RMQ-ROUND-ROBIN | Active consumers of a queue normally receive messages round-robin. | [consumers#priority](https://www.rabbitmq.com/docs/consumers#priority) | Documented |
| RMQ-HEARTBEAT | The server suggests a 60 s timeout. Frames are sent about every timeout/2. Any traffic counts as a heartbeat. After two missed heartbeats the peer is unreachable and the TCP connection is closed. 5–20 s is recommended; under 5 s risks false positives. | [heartbeats#heartbeats-timeout](https://www.rabbitmq.com/docs/heartbeats#heartbeats-timeout), [#heartbeats-interval](https://www.rabbitmq.com/docs/heartbeats#heartbeats-interval), [#false-positives](https://www.rabbitmq.com/docs/heartbeats#false-positives) | Documented. The sim uses one negotiated value for both sides. |
| RMQ-HEARTBEAT-DISABLED | 0 disables heartbeats, which is strongly discouraged. The OS then takes about 11 minutes (Linux defaults) to notice a disrupted TCP connection. | [heartbeats#disabling](https://www.rabbitmq.com/docs/heartbeats#disabling), [#overview](https://www.rabbitmq.com/docs/heartbeats#overview) | Documented. Detection is modelled at 660 s. |
| OS-EXIT-CLOSES-FDS | When a process ends, the kernel closes all its open file descriptors, so its TCP connections close and the peer sees the close. A killed process is therefore detected at once; a lost host or a partition is not. | [man 2 _exit](https://man7.org/linux/man-pages/man2/_exit.2.html#DESCRIPTION) | Documented (Linux) |
| RMQ-CONSUMER-TIMEOUT | Since 4.3 the delivery acknowledgement timeout applies only to quorum queues (default 30 min). | [consumers#acknowledgement-timeout](https://www.rabbitmq.com/docs/consumers#acknowledgement-timeout) | Documented. **Not modelled**: phase 1 uses a classic queue. It arrives with quorum queues (phase 7). |
| RMQ-CLIENT-RECOVERY | Some clients (Java, .NET, Bunny) recover connections automatically; others leave it to the application. | [publishers#connection-recovery](https://www.rabbitmq.com/docs/publishers#connection-recovery) | Documented. Phase 1 clients reconnect on a fixed interval: **App behaviour**. |
| RMQ-NODE-CRASH-CLOSES | A crashed broker process closes its client sockets (OS-EXIT-CLOSES-FDS applied to the broker host). | as OS-EXIT-CLOSES-FDS | Documented (derived) |

### Assumptions (docs are silent)

| ID | Assumption | Why it is needed |
|---|---|---|
| A1 | Messages requeued because a connection closed go back to their original position, the same as nack. | The confirms page states the position rule only for nack/reject. |
| A2 | Persistent messages that were unacked and already on disk at a node crash are recovered as ready, with `redelivered=true`. | The durability page says persistent messages are recovered. It does not say how messages that were being delivered at crash time are flagged. |
| A3 | When a manual-ack consumer loses its channel, it drops buffered deliveries it has not started, because it can no longer ack them. In auto-ack mode it keeps processing them. | This depends on the client library. Phase 2 replaces it with Celery's documented behaviour. |
| A4 | Disk flush batches every 0.25 s. | The docs say "every few hundred milliseconds". |
| A5 | TCP is reliable and ordered with constant latency. Frames are lost only when a connection dies; random packet loss only adds retransmission delay, which is not modelled. | The prototype's random "message drop" knob was wrong for a TCP protocol and has been removed. |

### App behaviour (knobs, not stack semantics)

- The consumer processes one delivery at a time: a single-threaded consumer.
- On a handler error the consumer either rejects with requeue, rejects without requeue, or acks.
- The reconnect interval and the restart delay of a killed process (supervisor) are settings.
- The downstream API stands in for the user's own dependency.
