import { afterEach, describe, expect, it } from 'vitest';
import { registry } from '../src/jobs/handlers.js';
import type { Counter, Histogram } from 'prom-client';
import { countingJob, Harness, testConfig } from './helpers.js';

let h: Harness | undefined;
afterEach(async () => {
  await h?.teardown();
  h = undefined;
});

async function harness(extra = {}) {
  h = await new Harness(testConfig(), { ...registry, ...extra }).setup();
  return h;
}

async function counter(metric: Counter<string>, labels: Record<string, string>): Promise<number> {
  const { values } = await metric.get();
  return values
    .filter((v) => Object.entries(labels).every(([k, val]) => v.labels[k] === val))
    .reduce((n, v) => n + v.value, 0);
}

async function histogramCount(metric: Histogram<string>, labels: Record<string, string>): Promise<number> {
  const { values } = await metric.get();
  const v = values.find(
    (x) => x.metricName?.endsWith('_count') && Object.entries(labels).every(([k, val]) => x.labels[k] === val),
  );
  return v?.value ?? 0;
}

describe('worker metrics', () => {
  it('counts outcomes and observes handler duration and queue wait', async () => {
    const h = await harness();
    const w = await h.startWorker('w1');
    const ok = await h.enqueue('sleep', { ms: 20 });
    const flaky = await h.enqueue('sleep', { ms: 1, failTimes: 1 });
    await h.waitFor(ok);
    await h.waitFor(flaky);

    expect(await counter(w.metrics.processed, { type: 'sleep', outcome: 'succeeded' })).toBe(2);
    expect(await counter(w.metrics.processed, { type: 'sleep', outcome: 'retrying' })).toBe(1);
    // 3 handler runs: one success, one failed attempt, one successful retry.
    expect(await histogramCount(w.metrics.duration, { type: 'sleep' })).toBe(3);
    // Every fresh delivery (including the promoted retry) records how long it waited.
    expect(await histogramCount(w.metrics.queueWait, { type: 'sleep' })).toBe(3);
    const { values } = await w.metrics.duration.get();
    const sum = values.find((v) => v.metricName === 'jq_job_duration_seconds_sum')!.value;
    expect(sum).toBeGreaterThanOrEqual(0.02); // the 20 ms job is in there
  });

  it('records duplicate deliveries', async () => {
    const c = countingJob();
    const h = await harness({ count: c.def });
    const w = await h.startWorker('w1', { config: { concurrency: 1 } });
    const id = await h.enqueue('count', {});
    await h.waitFor(id);
    await h.queue.enqueue({ id, type: 'count', payload: {}, attempt: 1, maxAttempts: 5, enqueuedAt: Date.now() });
    await expect.poll(() => counter(w.metrics.processed, { outcome: 'duplicate' })).toBe(1);
    expect(c.runs.get(id)).toBe(1);
  });

  it('counts messages reclaimed from a dead consumer', async () => {
    const c = countingJob();
    const h = await harness({ count: c.def });
    const id = await h.enqueue('count', {});
    // A consumer reads the job and dies without acking (no worker is running yet).
    const ghost = h.redis.duplicate();
    expect(await h.queue.read(ghost, 'ghost', 1, 10)).toHaveLength(1);
    ghost.disconnect();

    const w = await h.startWorker('rescuer', { config: { concurrency: 1 } });
    await new Promise((r) => setTimeout(r, 150)); // past claimIdleMs
    await w.reclaimOrphans();
    await h.waitFor(id);
    expect(await counter(w.metrics.reclaimed, {})).toBe(1);
    expect(await counter(w.metrics.processed, { outcome: 'succeeded' })).toBe(1);
  });

  it('labels every series with the worker id', async () => {
    const h = await harness();
    const w = await h.startWorker('worker-abc');
    await h.waitFor(await h.enqueue('sleep', { ms: 1 }));
    const text = await w.metrics.registry.metrics();
    const line = text.split('\n').find((l) => l.startsWith('jq_jobs_processed_total{') && l.includes('outcome="succeeded"'));
    expect(line).toContain('worker="worker-abc"');
  });
});

describe('API metrics', () => {
  it('serves enqueue counts, rate-limit rejections and live queue depth on /metrics', async () => {
    const h = await harness();
    await h.enqueue('sleep', { ms: 1 });
    await h.enqueue('sleep', { ms: 1 });
    const text = await (await fetch(`${h.baseUrl}/metrics`)).text();
    expect(text).toMatch(/jq_jobs_enqueued_total\{type="sleep"\} 2/);
    // No worker is running, so both jobs are still waiting in the stream.
    expect(text).toMatch(/jq_queue_depth\{state="ready"\} 2/);
    expect(text).toMatch(/jq_queue_depth\{state="dead_letter"\} 0/);
  });

  it('labels requests by route pattern, not by raw URL', async () => {
    const h = await harness();
    const id = await h.enqueue('sleep', { ms: 1 });
    await fetch(`${h.baseUrl}/jobs/${id}`);
    await fetch(`${h.baseUrl}/jobs/${crypto.randomUUID()}`);
    const text = await (await fetch(`${h.baseUrl}/metrics`)).text();
    expect(text).toMatch(/jq_http_requests_total\{method="GET",route="\/jobs\/:id",status="200"\} 1/);
    expect(text).toMatch(/jq_http_requests_total\{method="GET",route="\/jobs\/:id",status="404"\} 1/);
    expect(text).not.toContain(id); // job IDs must never become label values
  });

  it('counts 429s when rate limiting is on', async () => {
    h = await new Harness(testConfig({ rateLimitPerSec: 1, rateLimitBurst: 1 }), registry).setup();
    await h.post('/jobs', { type: 'sleep', payload: { ms: 1 } }, { 'x-client-id': 'm' });
    await h.post('/jobs', { type: 'sleep', payload: { ms: 1 } }, { 'x-client-id': 'm' });
    expect(await counter(h.apiMetrics.rateLimited, {})).toBe(1);
  });
});
