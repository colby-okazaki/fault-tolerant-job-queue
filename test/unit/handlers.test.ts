import { afterEach, describe, expect, it, vi } from 'vitest';
import { NonRetryableError, registry } from '../../src/jobs/handlers.js';

const webhook = registry['webhook.deliver'];
const ctx = { jobId: 'job-1', attempt: 2, signal: new AbortController().signal };
const payload = (extra = {}) => webhook.schema.parse({ url: 'http://example.test/hook', event: 'order.shipped', ...extra });

afterEach(() => vi.unstubAllGlobals());

function stubFetch(status: number) {
  const fetchMock = vi.fn(async (_url: string, _init: RequestInit) => new Response(null, { status }));
  vi.stubGlobal('fetch', fetchMock);
  return fetchMock;
}

describe('webhook.deliver', () => {
  it('rejects a payload without a valid url or event', () => {
    expect(webhook.schema.safeParse({ url: 'not a url', event: 'x' }).success).toBe(false);
    expect(webhook.schema.safeParse({ url: 'http://example.test', event: '' }).success).toBe(false);
  });

  it.each([400, 404, 422])('treats %i as permanent', async (status) => {
    stubFetch(status);
    await expect(webhook.run(payload(), ctx)).rejects.toBeInstanceOf(NonRetryableError);
  });

  it.each([408, 429, 500, 503])('treats %i as retryable', async (status) => {
    stubFetch(status);
    const err = await webhook.run(payload(), ctx).catch((e) => e);
    expect(err).toBeInstanceOf(Error);
    expect(err).not.toBeInstanceOf(NonRetryableError);
  });

  it('always sends the job id as the Idempotency-Key, even if the caller sets one', async () => {
    const fetchMock = stubFetch(200);
    await webhook.run(payload({ headers: { 'Idempotency-Key': 'mine', 'Content-Type': 'application/vnd.api+json' } }), ctx);
    const headers = new Headers(fetchMock.mock.calls[0][1].headers);
    expect(headers.get('idempotency-key')).toBe('job-1');
    expect(headers.get('x-attempt')).toBe('2');
    expect(headers.get('content-type')).toBe('application/vnd.api+json'); // other headers can be overridden
  });
});
