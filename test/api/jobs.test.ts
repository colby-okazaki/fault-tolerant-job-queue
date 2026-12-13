import { afterEach, describe, expect, it, vi } from 'vitest';
import { registry } from '../../src/jobs/handlers.js';
import { Harness, testConfig } from '../helpers.js';

let h: Harness | undefined;
afterEach(async () => {
  await h?.teardown();
  h = undefined;
});

const postRaw = (h: Harness, body: string) =>
  fetch(`${h.baseUrl}/jobs`, { method: 'POST', headers: { 'content-type': 'application/json' }, body });

async function harness(cfg = {}) {
  h = await new Harness(testConfig(cfg), registry).setup();
  return h;
}

describe('POST /jobs', () => {
  it('answers 202 with the job id, status and a Location that resolves', async () => {
    const h = await harness();
    const res = await postRaw(h, JSON.stringify({ type: 'sleep', payload: { ms: 1 } }));
    expect(res.status).toBe(202);
    const body = (await res.json()) as any;
    expect(body).toEqual({ id: expect.any(String), status: 'pending' });
    expect(res.headers.get('location')).toBe(`/jobs/${body.id}`);

    const job = (await (await fetch(h.baseUrl + res.headers.get('location'))).json()) as any;
    expect(job).toMatchObject({ id: body.id, type: 'sleep', status: 'pending', attempts: 0, max_attempts: 5 });
  });

  it('rejects unknown types and invalid payloads at the API', async () => {
    const h = await harness();
    expect((await h.post('/jobs', { type: 'nope', payload: {} })).status).toBe(400);
    expect((await h.post('/jobs', { type: 'sleep', payload: { ms: -5 } })).status).toBe(400);
  });

  it('dedupes producer retries with an Idempotency-Key header', async () => {
    const h = await harness();
    const key = { 'idempotency-key': `order-${Date.now()}` };
    const a = await h.post('/jobs', { type: 'sleep', payload: { ms: 1 } }, key);
    const b = await h.post('/jobs', { type: 'sleep', payload: { ms: 1 } }, key);
    expect(a.status).toBe(202);
    expect(b.status).toBe(200);
    expect(b.body).toMatchObject({ id: a.body.id, deduplicated: true });
  });

  it('returns 400, not 500, when the body is not valid JSON', async () => {
    const h = await harness();
    const res = await postRaw(h, '{"type": "sleep",');
    expect(res.status).toBe(400);
    expect(await res.json()).toEqual({ error: 'request body is not valid JSON' });
  });

  it('returns 413 when the body is over the size limit', async () => {
    const h = await harness();
    const res = await postRaw(h, JSON.stringify({ type: 'sleep', payload: 'x'.repeat(300_000) }));
    expect(res.status).toBe(413);
    expect(await res.json()).toEqual({ error: 'request body exceeds 256kb' });
  });

  it.each([
    ['missing type', { payload: {} }],
    ['maxAttempts below 1', { type: 'sleep', maxAttempts: 0 }],
    ['maxAttempts above 25', { type: 'sleep', maxAttempts: 26 }],
    ['negative delayMs', { type: 'sleep', delayMs: -1 }],
  ])('rejects a body with %s and says which field is wrong', async (_name, body) => {
    const h = await harness();
    const res = await h.post('/jobs', body);
    expect(res.status).toBe(400);
    expect(res.body.error).toBe('invalid body');
    expect(res.body.issues).toHaveLength(1);
    expect((await h.queue.stats()).ready).toBe(0);
  });

  it('rejects an Idempotency-Key over 255 characters', async () => {
    const h = await harness();
    const post = (n: number) =>
      h.post('/jobs', { type: 'sleep', payload: { ms: 1 } }, { 'idempotency-key': crypto.randomUUID().padEnd(n, 'k') });
    expect((await post(255)).status).toBe(202);
    expect((await post(256)).status).toBe(400);
  });

  it('returns 503 and marks the job failed when it cannot be queued', async () => {
    const h = await harness();
    vi.spyOn(h.queue, 'enqueue').mockRejectedValueOnce(new Error('redis down'));
    const res = await h.post('/jobs', { type: 'sleep', payload: { ms: 1 } });
    expect(res.status).toBe(503);
    expect(await h.repo.get(res.body.id)).toMatchObject({ status: 'failed', last_error: 'failed to enqueue' });
  });
});

describe('GET /jobs', () => {
  it('returns 400 for a malformed job id and 404 for an unknown one', async () => {
    const h = await harness();
    expect((await fetch(`${h.baseUrl}/jobs/not-a-uuid`)).status).toBe(400);
    expect((await fetch(`${h.baseUrl}/jobs/${crypto.randomUUID()}`)).status).toBe(404);
  });

  it('filters the list by type and status, newest first, up to the limit', async () => {
    const type = `list-${crypto.randomUUID()}`; // the jobs table is shared between tests
    h = await new Harness(testConfig(), { ...registry, [type]: registry.sleep }).setup();
    const ids: string[] = [];
    for (let i = 0; i < 3; i++) ids.push(await h.enqueue(type, { ms: 1 }));
    await h.repo.transition(ids[0], 'succeeded', 1);

    const list = async (query: string) =>
      ((await (await fetch(`${h!.baseUrl}/jobs?type=${type}${query}`)).json()) as any[]).map((j) => j.id);
    expect(await list('')).toEqual([ids[2], ids[1], ids[0]]);
    expect(await list('&status=pending')).toEqual([ids[2], ids[1]]);
    expect(await list('&limit=1')).toEqual([ids[2]]);
  });

  it.each(['0', '501', 'abc'])('rejects limit=%s', async (limit) => {
    const h = await harness();
    expect((await fetch(`${h.baseUrl}/jobs?limit=${limit}`)).status).toBe(400);
  });
});

describe('operational endpoints', () => {
  it('reports queue and job counts on /stats', async () => {
    const h = await harness();
    await h.enqueue('sleep', { ms: 1 });
    const stats = (await (await fetch(`${h.baseUrl}/stats`)).json()) as any;
    expect(stats.queue).toMatchObject({ ready: 1, inFlight: 0, delayed: 0, deadLettered: 0 });
    expect(stats.jobs.pending).toBeGreaterThanOrEqual(1);
  });

  it('reports healthy only while Postgres answers', async () => {
    const h = await harness();
    const ok = await fetch(`${h.baseUrl}/health`);
    expect(ok.status).toBe(200);
    expect(await ok.json()).toEqual({ ok: true });

    vi.spyOn(h.repo.pool, 'query').mockRejectedValueOnce(new Error('postgres down') as never);
    expect((await fetch(`${h.baseUrl}/health`)).status).toBe(500);
  });
});
