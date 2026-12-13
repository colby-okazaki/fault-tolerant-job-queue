import { afterEach, describe, expect, it } from 'vitest';
import { registry } from '../../src/jobs/handlers.js';
import { Harness, testConfig } from '../helpers.js';

let h: Harness | undefined;
afterEach(async () => {
  await h?.teardown();
  h = undefined;
});

async function harness(cfg = {}) {
  h = await new Harness(testConfig(cfg), registry).setup();
  return h;
}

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
    const h = await harness({ rateLimitPerSec: 1, rateLimitBurst: 1 });
    await h.post('/jobs', { type: 'sleep', payload: { ms: 1 } }, { 'x-client-id': 'm' });
    await h.post('/jobs', { type: 'sleep', payload: { ms: 1 } }, { 'x-client-id': 'm' });
    const text = await (await fetch(`${h.baseUrl}/metrics`)).text();
    expect(text).toMatch(/jq_rate_limited_total 1\b/);
  });

  it('counts requests the body parser rejects', async () => {
    const h = await harness();
    await fetch(`${h.baseUrl}/jobs`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{oops' });
    const text = await (await fetch(`${h.baseUrl}/metrics`)).text();
    expect(text).toMatch(/jq_http_requests_total\{method="POST",route="unmatched",status="400"\} 1/);
  });
});
