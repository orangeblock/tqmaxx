// Code-side copy of docs/semantics.md. tests/refs.test.js checks that every rule reference
// in src/ exists here and in the register, so nothing is implemented without a source.

const RMQ = 'https://www.rabbitmq.com';

export const REFS = {
  'AMQP-DEFAULT-EXCHANGE': { title: 'Default exchange routes by queue name', url: `${RMQ}/tutorials/amqp-concepts#exchange-default` },
  'AMQP-UNROUTABLE': { title: 'Unroutable messages are discarded unless mandatory', url: `${RMQ}/docs/publishers#unroutable` },
  'RMQ-FIFO': { title: 'Queues are FIFO; redelivery can reorder', url: `${RMQ}/docs/queues#message-ordering` },
  'RMQ-DURABILITY': { title: 'Durable queues recover persistent messages on boot', url: `${RMQ}/docs/queues#durability` },
  'RMQ-NO-TRANSIENT-QUEUES': { title: 'Transient classic queues deprecated since 4.3', url: `${RMQ}/docs/queues#durability` },
  'RMQ-DELIVERY-MODE': { title: 'delivery_mode 2 = persistent, 1 = transient', url: `${RMQ}/docs/consumers#message-properties` },
  'RMQ-CONFIRM-WHEN': { title: 'When publishes are confirmed', url: `${RMQ}/docs/confirms#when-publishes-are-confirmed` },
  'RMQ-CONFIRM-GUARANTEE': { title: 'Confirms and guaranteed delivery', url: `${RMQ}/docs/confirms#publisher-confirms-and-guaranteed-delivery` },
  'RMQ-PUBLISH-INTERRUPTION': { title: 'Publishing during connection interruption', url: `${RMQ}/docs/publishers#connection-interruption` },
  'RMQ-PUBLISH-WHEN-DOWN': { title: 'No publishes while the connection is down', url: `${RMQ}/docs/publishers#connection-recovery` },
  'RMQ-ACK-MODES': { title: 'Automatic vs manual acknowledgement', url: `${RMQ}/docs/confirms#acknowledgement-modes` },
  'RMQ-AUTO-REQUEUE': { title: 'Unacked deliveries requeued on channel close', url: `${RMQ}/docs/confirms#automatic-requeueing` },
  'RMQ-REQUEUE-POSITION': { title: 'Requeued messages return to original position', url: `${RMQ}/docs/confirms#consumer-nacks-requeue` },
  'RMQ-NACK': { title: 'reject/nack with and without requeue', url: `${RMQ}/docs/confirms#consumer-nacks-requeue` },
  'RMQ-DELIVERY-TAGS': { title: 'Delivery tags are per channel', url: `${RMQ}/docs/confirms#consumer-acks-delivery-tags` },
  'RMQ-PREFETCH': { title: 'Prefetch is per consumer; 0 = unlimited', url: `${RMQ}/docs/consumer-prefetch#overview` },
  'RMQ-AUTOACK-NO-PREFETCH': { title: 'Auto-ack has no prefetch limit', url: `${RMQ}/docs/confirms#acknowledgement-modes` },
  'RMQ-ROUND-ROBIN': { title: 'Consumers receive messages round-robin', url: `${RMQ}/docs/consumers#priority` },
  'RMQ-HEARTBEAT': { title: 'Heartbeat timeout and missed heartbeats', url: `${RMQ}/docs/heartbeats#heartbeats-timeout` },
  'RMQ-HEARTBEAT-DISABLED': { title: 'Without heartbeats the OS takes ~11 min', url: `${RMQ}/docs/heartbeats#overview` },
  'OS-EXIT-CLOSES-FDS': { title: 'Process exit closes its sockets', url: 'https://man7.org/linux/man-pages/man2/_exit.2.html#DESCRIPTION' },
  'RMQ-CONSUMER-TIMEOUT': { title: 'Consumer ack timeout: quorum queues only (4.3+)', url: `${RMQ}/docs/consumers#acknowledgement-timeout` },
  'RMQ-CLIENT-RECOVERY': { title: 'Connection recovery is client-specific', url: `${RMQ}/docs/publishers#connection-recovery` },
  'RMQ-NODE-CRASH-CLOSES': { title: 'Crashed broker process closes client sockets', url: 'https://man7.org/linux/man-pages/man2/_exit.2.html#DESCRIPTION' },
  A1: { title: 'Assumption: on-close requeue keeps original position', assumption: true },
  A2: { title: 'Assumption: unacked persistent messages recover as redelivered', assumption: true },
  A3: { title: 'Assumption: closed channel drops unstarted buffered deliveries', assumption: true },
  A4: { title: 'Assumption: disk flush every 0.25 s', assumption: true },
  A5: { title: 'Assumption: TCP reliable, constant latency', assumption: true },
};
