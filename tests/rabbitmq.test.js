// One test per documented rule in docs/semantics.md. Test names start with the rule ID.

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { quietSim, run, publish, queue } from './helpers.js';
import { OS_TCP_DETECT_SECONDS } from '../src/amqp/client.js';

test('AMQP-DEFAULT-EXCHANGE: routing key = queue name reaches the queue', () => {
  const sim = quietSim();
  publish(sim, 3);
  assert.equal(queue(sim).ready.length, 3);
});

test('AMQP-UNROUTABLE: unknown routing key without mandatory is discarded', () => {
  const sim = quietSim();
  sim.addPublisher();
  run(sim, 0.5);
  const p = sim.publishers[0];
  const job = sim.engine.newJob('test');
  p.conn.send('client', { type: 'publish', exchange: '', routingKey: 'nope', msg: { job, persistent: true } });
  run(sim, 0.5);
  assert.equal(queue(sim).ready.length, 0);
  assert.equal(job.fate, 'lost');
});

test('RMQ-PREFETCH: each consumer holds at most `prefetch` unacked deliveries', () => {
  const sim = quietSim({ prefetch: 2, taskTime: 1000 });
  sim.addConsumer();
  sim.addConsumer();
  run(sim, 0.5);
  publish(sim, 10);
  run(sim, 1);
  for (const conn of sim.broker.conns) if (conn.client.kind === 'consumer') assert.equal(conn.chan.unacked.size, 2);
  assert.equal(queue(sim).ready.length, 6);
});

test('RMQ-PREFETCH: prefetch 0 means unlimited', () => {
  const sim = quietSim({ prefetch: 0, taskTime: 1000 });
  sim.addConsumer();
  run(sim, 0.5);
  publish(sim, 10);
  run(sim, 1);
  assert.equal(queue(sim).ready.length, 0);
  assert.equal(sim.broker.totalUnacked, 10);
});

test('RMQ-AUTOACK-NO-PREFETCH: auto-ack deliveries ignore prefetch and leave the broker', () => {
  const sim = quietSim({ prefetch: 1, ackMode: 'auto', taskTime: 1000 });
  sim.addConsumer();
  run(sim, 0.5);
  publish(sim, 5);
  run(sim, 1);
  assert.equal(queue(sim).ready.length, 0);
  assert.equal(sim.broker.totalUnacked, 0);
  assert.equal(sim.consumers[0].buffer.length + 1, 5);
});

test('RMQ-ROUND-ROBIN: consumers with credit are served in turn', () => {
  const sim = quietSim({ prefetch: 0, taskTime: 1000 });
  sim.addConsumer();
  sim.addConsumer();
  sim.addConsumer();
  run(sim, 0.5);
  publish(sim, 9);
  run(sim, 1);
  const counts = [...sim.broker.conns].filter((c) => c.client.kind === 'consumer').map((c) => c.chan.unacked.size);
  assert.deepEqual(counts, [3, 3, 3]);
});

test('RMQ-DELIVERY-TAGS: tags are per channel and increase monotonically', () => {
  const sim = quietSim({ prefetch: 0, taskTime: 1000 });
  sim.addConsumer();
  sim.addConsumer();
  run(sim, 0.5);
  publish(sim, 4);
  run(sim, 1);
  for (const conn of sim.broker.conns) {
    if (conn.client.kind !== 'consumer') continue;
    assert.deepEqual([...conn.chan.unacked.keys()], [1, 2]);
  }
});

test('RMQ-ACK-MODES: a manual ack removes the message', () => {
  const sim = quietSim({ prefetch: 1, taskTime: 0.01 });
  sim.addConsumer();
  run(sim, 0.5);
  publish(sim, 3);
  run(sim, 3);
  assert.equal(queue(sim).ready.length, 0);
  assert.equal(sim.broker.totalUnacked, 0);
  assert.equal(sim.broker.stats.acked, 3);
});

test('RMQ-AUTO-REQUEUE + OS-EXIT-CLOSES-FDS: killed manual-ack consumer, deliveries requeued at once as redelivered', () => {
  const sim = quietSim({ prefetch: 3, taskTime: 1000 });
  sim.addConsumer();
  run(sim, 0.5);
  publish(sim, 3);
  run(sim, 1);
  sim.consumers[0].kill();
  run(sim, 0.5); // one network hop for the FIN
  const q = queue(sim);
  assert.equal(q.ready.length, 3);
  assert.ok(q.ready.every((m) => m.redelivered));
  assert.equal(sim.engine.counts.lost || 0, 0);
});

test('RMQ-REQUEUE-POSITION (A1): requeued messages return to their original position', () => {
  const sim = quietSim({ prefetch: 1, taskTime: 1000 });
  sim.addConsumer();
  run(sim, 0.5);
  publish(sim, 4); // #1 delivered, #2..#4 ready
  run(sim, 1);
  const first = [...sim.broker.conns].find((c) => c.client.kind === 'consumer').chan.unacked.values().next().value.msg;
  sim.consumers[0].kill();
  run(sim, 0.5);
  assert.equal(queue(sim).ready[0], first);
});

test('RMQ-ACK-MODES: killed auto-ack consumer loses what it held', () => {
  const sim = quietSim({ ackMode: 'auto', taskTime: 1000 });
  sim.addConsumer();
  run(sim, 0.5);
  publish(sim, 4);
  run(sim, 1);
  sim.consumers[0].kill();
  run(sim, 1);
  assert.equal(queue(sim).ready.length, 0);
  assert.equal(sim.engine.counts.lost, 4);
});

test('RMQ-HEARTBEAT: lost host is detected only after the heartbeat timeout', () => {
  const sim = quietSim({ heartbeat: 10, prefetch: 2, taskTime: 1000 });
  sim.addConsumer();
  run(sim, 0.5);
  publish(sim, 2);
  run(sim, 1);
  const conn = [...sim.broker.conns][0];
  sim.consumers[0].crashHost();
  const deadline = conn.lastHeard.server + 10; // timeout counts from the last frame heard
  run(sim, deadline - sim.time - 0.5);
  assert.equal(sim.broker.totalUnacked, 2, 'still unacked before the timeout');
  run(sim, 1);
  assert.equal(sim.broker.totalUnacked, 0);
  assert.equal(queue(sim).ready.length, 2);
});

test('RMQ-HEARTBEAT: any traffic keeps a healthy idle connection alive', () => {
  const sim = quietSim({ heartbeat: 6 });
  sim.addConsumer();
  run(sim, 60);
  assert.ok(sim.consumers[0].connected);
  assert.equal(sim.broker.conns.size, 1);
});

test('RMQ-HEARTBEAT-DISABLED: without heartbeats a lost host takes ~11 minutes to detect', () => {
  const sim = quietSim({ heartbeat: 0, prefetch: 1, taskTime: 10000 });
  sim.addConsumer();
  run(sim, 0.5);
  publish(sim, 1);
  run(sim, 1);
  sim.consumers[0].crashHost();
  run(sim, OS_TCP_DETECT_SECONDS - 10);
  assert.equal(sim.broker.totalUnacked, 1);
  run(sim, 20);
  assert.equal(sim.broker.totalUnacked, 0);
});

test('RMQ-NACK: reject requeue=false without DLX discards; requeue=true puts it back', () => {
  for (const [onError, ready, lost] of [['discard', 0, 1], ['requeue', 1, 0]]) {
    const sim = quietSim({ onError, poisonRate: 1, prefetch: 1, taskTime: 0.01 });
    publish(sim, 1);
    sim.cfg.poisonRate = 0;
    sim.addConsumer();
    run(sim, 0.6);
    sim.consumers[0].kill(); // stop it before a requeued message is redelivered again
    run(sim, 0.5);
    assert.equal(queue(sim).ready.length, ready, onError);
    assert.equal(sim.engine.counts.lost || 0, lost, onError);
  }
});

test('RMQ-DURABILITY: crash keeps persistent messages on disk, drops transient ones', () => {
  const sim = quietSim();
  sim.cfg.persistent = true;
  publish(sim, 3);
  sim.cfg.persistent = false;
  publish(sim, 2);
  run(sim, 1);
  sim.broker.crash();
  sim.broker.start();
  assert.equal(queue(sim).ready.length, 3);
  assert.ok(queue(sim).ready.every((m) => m.persistent));
  assert.equal(sim.engine.counts.lost, 2);
});

test('RMQ-CONFIRM-GUARANTEE: persistent message not yet flushed is lost and never confirmed', () => {
  const sim = quietSim({ confirms: true });
  sim.addPublisher();
  run(sim, 0.5);
  const p = sim.publishers[0];
  // land a publish right after a flush, then crash before the next one
  run(sim, 0.25 - (sim.time % 0.25) + 0.01 - 0.1);
  p.publish();
  run(sim, 0.12);
  assert.equal(sim.broker.pendingFlush.length, 1);
  sim.broker.crash();
  run(sim, 1);
  sim.broker.start();
  assert.equal(queue(sim).ready.length, 0);
  assert.equal(p.stats.confirmed, 0);
  assert.equal(p.stats.unconfirmedAtDisconnect, 1);
});

test('RMQ-CONFIRM-WHEN: persistent messages are confirmed after the disk flush', () => {
  const sim = quietSim({ confirms: true });
  publish(sim, 5);
  run(sim, 1);
  assert.equal(sim.publishers[0].stats.confirmed, 5);
  assert.ok(queue(sim).ready.every((m) => m.onDisk));
});

test('RMQ-PUBLISH-WHEN-DOWN: publishing without a connection fails at the client', () => {
  const sim = quietSim({ reconnectInterval: 30 });
  sim.addPublisher();
  run(sim, 0.5);
  sim.broker.crash();
  run(sim, 1);
  sim.publishers[0].publish();
  assert.equal(sim.engine.counts.publishFailed, 1);
});

test('partition: acks stall, broker requeues after heartbeat timeout, work is duplicated', () => {
  const sim = quietSim({ heartbeat: 6, prefetch: 1, taskTime: 2 });
  sim.addConsumer();
  run(sim, 0.5);
  publish(sim, 1);
  run(sim, 0.3);
  sim.consumers[0].setPartitioned(true);
  sim.addConsumer(); // a healthy consumer to take the redelivery
  run(sim, 30);
  sim.consumers[0].setPartitioned(false);
  run(sim, 15);
  assert.ok(sim.engine.counts.duplicates >= 1);
});

test('determinism: same seed, same outcome', () => {
  const a = quietSim({ publishRate: 3, consumerCount: 0 });
  const b = quietSim({ publishRate: 3, consumerCount: 0 });
  for (const s of [a, b]) {
    s.addPublisher();
    s.addConsumer();
    s.addConsumer();
    run(s, 30);
  }
  assert.deepEqual(a.engine.counts, b.engine.counts);
});
