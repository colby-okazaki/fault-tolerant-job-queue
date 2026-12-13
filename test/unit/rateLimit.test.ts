import type { AddressInfo } from 'node:net';
import express, { type Request } from 'express';
import { describe, expect, it } from 'vitest';
import { clientIdOf, rateLimitMiddleware, RateLimiter } from '../../src/rateLimit.js';

const request = (clientId?: string) => ({ header: () => clientId, ip: '10.0.0.1' }) as unknown as Request;

describe('clientIdOf', () => {
  it('uses X-Client-Id when it is well formed', () => {
    expect(clientIdOf(request('tenant-42:web'))).toBe('id:tenant-42:web');
  });

  it.each([
    ['missing', undefined],
    ['empty', ''],
    ['containing spaces', 'a b'],
    ['over 64 characters', 'x'.repeat(65)],
  ])('falls back to the IP when the header is %s', (_name, header) => {
    expect(clientIdOf(request(header))).toBe('ip:10.0.0.1');
  });

  it('cannot be tricked into another client by sending an ip-style id', () => {
    expect(clientIdOf(request('ip:10.0.0.1'))).not.toBe(clientIdOf(request()));
  });
});

describe('RateLimiter', () => {
  it('refuses a rate or burst that could never allow a request', () => {
    expect(() => new RateLimiter({} as any, 'p', 0, 10)).toThrow(/ratePerSec > 0/);
    expect(() => new RateLimiter({} as any, 'p', 10, 0)).toThrow(/burst >= 1/);
  });

  it('lets requests through if the rate limiter cannot reach Redis (fail open)', async () => {
    const broken = { burst: 10, take: async () => { throw new Error('redis down'); } } as unknown as RateLimiter;
    const app = express();
    app.post('/jobs', rateLimitMiddleware(broken), (_req, res) => res.status(202).end());
    const server = app.listen(0);
    const res = await fetch(`http://127.0.0.1:${(server.address() as AddressInfo).port}/jobs`, { method: 'POST' });
    server.close();
    expect(res.status).toBe(202);
  });
});
