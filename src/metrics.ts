import http from 'node:http';
import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from 'prom-client';
import { logger } from './logger.js';
import type { Queue } from './queue.js';

/**
 * Prometheus metrics. Each API process and each worker process owns its own
 * Registry (not prom-client's global one), so several of them can live in one
 * process during tests without their counters colliding.
 *
 * Counters are per process; Prometheus sums them across replicas. Queue-depth
 * gauges describe shared Redis state, so only the API exports them, otherwise
 * N workers would report the same backlog N times.
 */

const DURATION_BUCKETS = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30];
const WAIT_BUCKETS = [0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300];

export type Outcome = 'succeeded' | 'retrying' | 'failed' | 'duplicate' | 'locked' | 'crashed';

export class WorkerMetrics {
  readonly registry = new Registry();
  readonly processed: Counter<'type' | 'outcome'>;
  readonly duration: Histogram<'type'>;
  readonly queueWait: Histogram<'type'>;
  readonly reclaimed: Counter;

  constructor(workerId: string, defaults = false) {
    this.registry.setDefaultLabels({ worker: workerId });
    if (defaults) collectDefaultMetrics({ register: this.registry, prefix: 'jq_worker_' });
    this.processed = new Counter({
      name: 'jq_jobs_processed_total',
      help: 'Deliveries handled by this worker, by job type and outcome',
      labelNames: ['type', 'outcome'],
      registers: [this.registry],
    });
    this.duration = new Histogram({
      name: 'jq_job_duration_seconds',
      help: 'Time spent running the job handler (successful and failed attempts)',
      labelNames: ['type'],
      buckets: DURATION_BUCKETS,
      registers: [this.registry],
    });
    this.queueWait = new Histogram({
      name: 'jq_job_queue_wait_seconds',
      help: 'Time a job waited in the ready stream before a worker picked it up (Redis clock)',
      labelNames: ['type'],
      buckets: WAIT_BUCKETS,
      registers: [this.registry],
    });
    this.reclaimed = new Counter({
      name: 'jq_reclaimed_messages_total',
      help: 'Messages taken over from consumers that stopped heartbeating',
      registers: [this.registry],
    });
  }
}

export class ApiMetrics {
  readonly registry = new Registry();
  readonly enqueued: Counter<'type'>;
  readonly rateLimited: Counter;
  readonly requests: Counter<'method' | 'route' | 'status'>;

  constructor(queue: Queue, defaults = false) {
    if (defaults) collectDefaultMetrics({ register: this.registry, prefix: 'jq_api_' });
    this.enqueued = new Counter({
      name: 'jq_jobs_enqueued_total',
      help: 'Jobs accepted by POST /jobs, by job type',
      labelNames: ['type'],
      registers: [this.registry],
    });
    this.rateLimited = new Counter({
      name: 'jq_rate_limited_total',
      help: 'POST /jobs requests rejected with 429',
      registers: [this.registry],
    });
    this.requests = new Counter({
      name: 'jq_http_requests_total',
      help: 'HTTP requests handled by the API',
      labelNames: ['method', 'route', 'status'],
      registers: [this.registry],
    });
    // Read live from Redis at scrape time, so the numbers are never stale.
    new Gauge({
      name: 'jq_queue_depth',
      help: 'Jobs by queue state: ready (undelivered), in_flight (delivered, not acked), delayed (backoff/scheduled), dead_letter',
      labelNames: ['state'],
      registers: [this.registry],
      async collect() {
        const s = await queue.stats();
        this.set({ state: 'ready' }, s.ready);
        this.set({ state: 'in_flight' }, s.inFlight);
        this.set({ state: 'delayed' }, s.delayed);
        this.set({ state: 'dead_letter' }, s.deadLettered);
      },
    });
  }
}

/** Tiny HTTP server for a worker's /metrics endpoint (workers have no Express app). */
export function serveMetrics(registry: Registry, port: number): http.Server {
  const server = http.createServer(async (req, res) => {
    if (req.url !== '/metrics') {
      res.writeHead(404).end();
      return;
    }
    try {
      res.writeHead(200, { 'content-type': registry.contentType }).end(await registry.metrics());
    } catch (err) {
      logger.error({ err }, 'metrics scrape failed');
      res.writeHead(500).end();
    }
  });
  server.listen(port, () => logger.info({ port }, 'metrics listening'));
  return server;
}
