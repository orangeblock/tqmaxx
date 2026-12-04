// Where Celery sends a task and which queues a worker consumes. The app has two task types,
// a quick one and a slow report; task_routes can send reports to their own queue.

export const PROCESS = 'app.tasks.process';
export const REPORT = 'app.tasks.report';
export const DEFAULT_QUEUE = 'celery'; // ref: CEL-DEFAULT-ROUTING
export const REPORTS_QUEUE = 'reports';

// task_routes = {'app.tasks.report': {'queue': 'reports'}} when reportRoute is 'reports'.
// A queue created from a name gets a direct exchange and routing key of the same name.
// ref: CEL-TASK-ROUTES, CEL-AUTO-QUEUE
export function routeFor(cfg, task) {
  const queue = cfg.reportRoute === 'reports' && task === REPORT ? REPORTS_QUEUE : DEFAULT_QUEUE;
  return { queue, exchange: queue, routingKey: queue };
}

// ref: CEL-PRIORITY (task_queue_max_priority sets x-max-priority on every queue Celery declares)
export function queueArgs(cfg) {
  return cfg.maxPriority > 0 ? { maxPriority: cfg.maxPriority } : {};
}

// queue.declare + exchange.declare + queue.bind for one Celery queue.
// ref: CEL-DECLARE, A26
export function declareFrame(cfg, queue) {
  return {
    type: 'declare',
    exchanges: [{ name: queue, type: 'direct' }],
    queues: [{ name: queue, args: queueArgs(cfg) }],
    bindings: [{ exchange: queue, queue, key: queue }],
  };
}

// celery worker -Q: without it a worker consumes task_queues, here just the default queue.
// ref: CEL-WORKER-QUEUES
export function workerQueues(cfg, index) {
  if (cfg.workerQueues === 'both') return [DEFAULT_QUEUE, REPORTS_QUEUE];
  if (cfg.workerQueues === 'dedicated') return index === 1 ? [REPORTS_QUEUE] : [DEFAULT_QUEUE];
  return [DEFAULT_QUEUE];
}

// apply_async(priority=...) per task type; -1 means not set. ref: CEL-PRIORITY
export function priorityFor(cfg, task) {
  const p = task === REPORT ? cfg.reportPriority : cfg.processPriority;
  return p >= 0 ? p : null;
}
