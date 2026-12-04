import { createSim } from '../src/core/sim.js';
import { stack } from '../src/stacks/celery-rabbitmq-redis.js';
import { Consumer, Publisher } from '../src/rabbitmq/clients.js';

// A quiet sim: no traffic, no random errors. Tests add clients and publish by hand.
// sim.publishers holds plain AMQP publishers (fixtures for broker and worker tests);
// the stack's own Celery producers are in sim.producers.
export function quietSim(cfg = {}) {
  const sim = createSim(stack, {
    id: 'test',
    cfg: {
      producerCount: 0, workerCount: 0, reconnectInterval: 5, publishRate: 0, taskErrorRate: 0, downstreamErrorRate: 0,
      downstreamLatency: 0, latency: 0.1, redisLatency: 0.1, restartDelay: 0,
      // plain AMQP consumer settings (RabbitMQ tests)
      prefetch: 5, ackMode: 'manual', onError: 'requeue',
      ...cfg,
    },
  }, 42);
  sim.publishers = [];
  sim.addPublisher = () => {
    const p = new Publisher(sim, `publisher-${sim.publishers.length + 1}`);
    sim.publishers.push(p);
    p.connect();
    return p;
  };
  return sim;
}

// Plain AMQP consumer: exercises broker semantics without Celery on top.
export function addConsumer(sim) {
  sim.consumers ??= [];
  const c = new Consumer(sim, `consumer-${sim.consumers.length + 1}`);
  sim.consumers.push(c);
  c.connect();
  return c;
}

export function run(sim, seconds) {
  for (let i = 0; i < Math.round(seconds * 30); i++) sim.step(1 / 30);
}

export function publish(sim, n) {
  if (!sim.publishers.length) {
    sim.addPublisher();
    run(sim, 0.5);
  }
  const jobs = [];
  for (let i = 0; i < n; i++) {
    sim.publishers[0].publish();
    jobs.push(sim.engine.jobs);
  }
  run(sim, 0.5);
  return jobs;
}

export const queue = (sim) => sim.broker.queues.get('celery');
