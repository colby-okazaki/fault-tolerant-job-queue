import { describe, expect, it } from 'vitest';
import { RateLimiter } from '../../src/rateLimit.js';
import { createRedis } from '../../src/redis.js';
import { testConfig } from '../helpers.js';

describe('token bucket', () => {
  it('enforces one shared limit across multiple API instances', async () => {
    const cfg = testConfig();
    // Two limiters on separate connections stand in for two API processes.
    const redisA = createRedis(cfg.redisUrl);
    const redisB = createRedis(cfg.redisUrl);
    try {
      const a = new RateLimiter(redisA, cfg.keyPrefix, 0.01, 20);
      const b = new RateLimiter(redisB, cfg.keyPrefix, 0.01, 20);
      const results = await Promise.all(
        Array.from({ length: 60 }, (_, i) => (i % 2 ? a : b).take('shared-client')),
      );
      expect(results.filter((r) => r.allowed)).toHaveLength(20);
    } finally {
      const keys = await redisA.keys(`${cfg.keyPrefix}:*`);
      if (keys.length) await redisA.del(...keys);
      redisA.disconnect();
      redisB.disconnect();
    }
  });

  it('holds a client to the sustained rate under constant pressure', async () => {
    const cfg = testConfig();
    const redis = createRedis(cfg.redisUrl);
    try {
      const limiter = new RateLimiter(redis, cfg.keyPrefix, 50, 1);
      let allowed = 0;
      const started = performance.now();
      while (performance.now() - started < 1_000) {
        const results = await Promise.all(Array.from({ length: 10 }, () => limiter.take('hammer')));
        allowed += results.filter((r) => r.allowed).length;
      }
      const elapsedMs = performance.now() - started;
      const expected = 1 + (elapsedMs * 50) / 1000; // the burst, plus refill
      expect(allowed).toBeGreaterThanOrEqual(Math.floor(expected * 0.85));
      expect(allowed).toBeLessThanOrEqual(Math.ceil(expected * 1.1));
    } finally {
      await redis.del(`${cfg.keyPrefix}:rl:hammer`);
      redis.disconnect();
    }
  });

  it('expires idle buckets so Redis memory stays bounded', async () => {
    const cfg = testConfig();
    const redis = createRedis(cfg.redisUrl);
    try {
      await new RateLimiter(redis, cfg.keyPrefix, 100, 10).take('idle');
      const ttl = await redis.pttl(`${cfg.keyPrefix}:rl:idle`);
      expect(ttl).toBeGreaterThan(0);
      expect(ttl).toBeLessThanOrEqual(1_100); // full refill (100 ms) + 1 s slack
    } finally {
      await redis.del(`${cfg.keyPrefix}:rl:idle`);
      redis.disconnect();
    }
  });
});
