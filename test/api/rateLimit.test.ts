import { afterEach, describe, expect, it } from 'vitest';
import { registry } from '../../src/jobs/handlers.js';
import { Harness, testConfig } from '../helpers.js';

let h: Harness | undefined;
afterEach(async () => {
  await h?.teardown();
  h = undefined;
});

const job = { type: 'sleep', payload: { ms: 1 } };
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function harness(rateLimitPerSec: number, rateLimitBurst: number) {
  h = await new Harness(testConfig({ rateLimitPerSec, rateLimitBurst }), registry).setup();
  return h;
}

describe('rate limiting POST /jobs', () => {
  it('allows a burst, then rejects with 429 and Retry-After', async () => {
    const h = await harness(1, 5);
    const client = { 'x-client-id': 'burst-test' };
    const remaining: string[] = [];
    for (let i = 0; i < 5; i++) {
      const res = await fetch(`${h.baseUrl}/jobs`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', ...client },
        body: JSON.stringify(job),
      });
      expect(res.status).toBe(202);
      remaining.push(res.headers.get('ratelimit-remaining')!);
    }
    expect(remaining).toEqual(['4', '3', '2', '1', '0']);

    const res = await fetch(`${h.baseUrl}/jobs`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', ...client },
      body: JSON.stringify(job),
    });
    expect(res.status).toBe(429);
    expect(Number(res.headers.get('retry-after'))).toBeGreaterThanOrEqual(1);
    expect((await res.json()).retryAfterMs).toBeGreaterThan(0);
    expect((await h.queue.stats()).counters.rate_limited).toBe(1);
  });

  it('refills tokens over time', async () => {
    const h = await harness(20, 2); // one token every 50 ms
    const client = { 'x-client-id': 'refill-test' };
    expect((await h.post('/jobs', job, client)).status).toBe(202);
    expect((await h.post('/jobs', job, client)).status).toBe(202);
    expect((await h.post('/jobs', job, client)).status).toBe(429);
    await sleep(120);
    expect((await h.post('/jobs', job, client)).status).toBe(202);
  });

  it('limits each client independently', async () => {
    const h = await harness(1, 3);
    for (let i = 0; i < 3; i++) await h.post('/jobs', job, { 'x-client-id': 'noisy' });
    expect((await h.post('/jobs', job, { 'x-client-id': 'noisy' })).status).toBe(429);
    expect((await h.post('/jobs', job, { 'x-client-id': 'quiet' })).status).toBe(202);
  });

  it('does not rate-limit reads', async () => {
    const h = await harness(1, 1);
    await h.post('/jobs', job, { 'x-client-id': 'reader' });
    for (let i = 0; i < 5; i++) expect((await fetch(`${h.baseUrl}/stats`)).status).toBe(200);
  });
});
