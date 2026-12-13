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

describe('dead-letter queue endpoints', () => {
  it('refuses to replay a job that is not in the dead-letter queue', async () => {
    const h = await harness();
    const id = await h.enqueue('sleep', { ms: 1 });
    expect((await h.post(`/dlq/${id}/replay`, {})).status).toBe(404);
  });

  it('returns 400 for a malformed job id', async () => {
    const h = await harness();
    expect((await h.post('/dlq/not-a-uuid/replay', {})).status).toBe(400);
  });

  it('returns an empty list when nothing is dead-lettered, and rejects a bad limit', async () => {
    const h = await harness();
    const res = await fetch(`${h.baseUrl}/dlq`);
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual([]);
    expect((await fetch(`${h.baseUrl}/dlq?limit=0`)).status).toBe(400);
  });
});
