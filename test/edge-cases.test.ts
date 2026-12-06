/**
 * Gaps found reviewing the original suite: API error paths, the real webhook
 * job type, job timeouts, graceful shutdown, config validation, and the rate
 * limiter's fail-open behaviour.
 */
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import express from 'express';
import { afterEach, describe, expect, it } from 'vitest';
import { loadConfig } from '../src/config.js';
import { registry, type JobDefinition } from '../src/jobs/handlers.js';
import { rateLimitMiddleware, type RateLimiter } from '../src/rateLimit.js';
import { Harness, testConfig } from './helpers.js';

let h: Harness | undefined;
const servers: http.Server[] = [];
afterEach(async () => {
  await h?.teardown();
  h = undefined;
  await Promise.all(servers.splice(0).map((s) => new Promise((r) => s.close(r))));
});

async function harness(extra: Record<string, JobDefinition> = {}, cfg = {}) {
  h = await new Harness(testConfig(cfg), { ...registry, ...extra }).setup();
  return h;
}

/** A webhook receiver that answers with the given status codes in order (last one repeats). */
async function receiver(statuses: number[]) {
  const hits: { key: string | undefined; attempt: string | undefined }[] = [];
  const server = http.createServer((req, res) => {
    hits.push({ key: req.headers['idempotency-key'] as string, attempt: req.headers['x-attempt'] as string });
    res.writeHead(statuses[Math.min(hits.length - 1, statuses.length - 1)]).end();
  });
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  servers.push(server);
  return { url: `http://127.0.0.1:${(server.address() as AddressInfo).port}/hook`, hits };
}

describe('API error paths', () => {
  it('returns 400 for a malformed job id and 404 for an unknown one', async () => {
    const h = await harness();
    expect((await fetch(`${h.baseUrl}/jobs/not-a-uuid`)).status).toBe(400);
    expect((await fetch(`${h.baseUrl}/jobs/${crypto.randomUUID()}`)).status).toBe(404);
  });

  it('refuses to replay a job that is not in the dead-letter queue', async () => {
    const h = await harness();
    const id = await h.enqueue('sleep', { ms: 1 });
    expect((await h.post(`/dlq/${id}/replay`, {})).status).toBe(404);
  });

  it('reports queue and job counts on /stats', async () => {
    const h = await harness();
    await h.enqueue('sleep', { ms: 1 });
    const stats = (await (await fetch(`${h.baseUrl}/stats`)).json()) as any;
    expect(stats.queue).toMatchObject({ ready: 1, inFlight: 0, delayed: 0, deadLettered: 0 });
    expect(stats.jobs.pending).toBeGreaterThanOrEqual(1);
  });
});

describe('webhook.deliver', () => {
  it('retries 5xx responses and sends the job id as the Idempotency-Key', async () => {
    const r = await receiver([503, 503, 200]);
    const h = await harness();
    await h.startWorker('w1');
    const id = await h.enqueue('webhook.deliver', { url: r.url, event: 'order.shipped' });
    const job = await h.waitFor(id);
    expect(job.status).toBe('succeeded');
    expect(job.attempts).toBe(3);
    expect(r.hits.map((x) => x.key)).toEqual([id, id, id]);
    expect(r.hits.map((x) => x.attempt)).toEqual(['1', '2', '3']);
  });

  it('sends a 4xx straight to the dead-letter queue without retrying', async () => {
    const r = await receiver([422]);
    const h = await harness();
    await h.startWorker('w1');
    const id = await h.enqueue('webhook.deliver', { url: r.url, event: 'x' });
    const job = await h.waitFor(id);
    expect(job.status).toBe('failed');
    expect(job.last_error).toBe('webhook responded 422');
    expect(r.hits).toHaveLength(1);
  });

  it('treats 429 as transient and retries it', async () => {
    const r = await receiver([429, 200]);
    const h = await harness();
    await h.startWorker('w1');
    const job = await h.waitFor(await h.enqueue('webhook.deliver', { url: r.url, event: 'x' }));
    expect(job.status).toBe('succeeded');
    expect(r.hits).toHaveLength(2);
  });
});

describe('worker lifecycle', () => {
  it('aborts a handler that exceeds the job timeout and retries it', async () => {
    let calls = 0;
    const slowOnce: JobDefinition = {
      schema: { safeParse: (v: unknown) => ({ success: true, data: v }) } as any,
      async run(_p, ctx) {
        calls++;
        if (ctx.attempt === 1) await new Promise((_, rej) => ctx.signal.addEventListener('abort', () => rej(ctx.signal.reason)));
        return { ok: true };
      },
    };
    const h = await harness({ slow: slowOnce }, { jobTimeoutMs: 150 });
    await h.startWorker('w1');
    const job = await h.waitFor(await h.enqueue('slow', {}));
    expect(job.status).toBe('succeeded');
    expect(job.attempts).toBe(2);
    expect(job.events.find((e: any) => e.status === 'retrying')?.error).toMatch(/timed out after 150ms/);
    expect(calls).toBe(2);
  });

  it('finishes an in-flight job before a graceful stop returns', async () => {
    const h = await harness();
    const w = await h.startWorker('w1', { config: { concurrency: 1 } });
    const id = await h.enqueue('sleep', { ms: 400 });
    await h.waitFor(id, ['processing']);
    await w.stop();
    h.workers.splice(h.workers.indexOf(w), 1); // already stopped
    expect((await h.repo.get(id))!.status).toBe('succeeded');
    expect((await h.queue.stats()).inFlight).toBe(0);
  });
});

describe('configuration and fail-safes', () => {
  it('refuses a claim timeout shorter than the lease', () => {
    expect(() => loadConfig({ lockTtlMs: 30_000, claimIdleMs: 10_000 })).toThrow(/CLAIM_IDLE_MS must be greater than LOCK_TTL_MS/);
  });

  it('lets requests through if the rate limiter cannot reach Redis (fail open)', async () => {
    const broken = { burst: 10, take: async () => { throw new Error('redis down'); } } as unknown as RateLimiter;
    const app = express();
    app.post('/jobs', rateLimitMiddleware(broken), (_req, res) => res.status(202).end());
    const server = app.listen(0);
    servers.push(server);
    const res = await fetch(`http://127.0.0.1:${(server.address() as AddressInfo).port}/jobs`, { method: 'POST' });
    expect(res.status).toBe(202);
  });
});
