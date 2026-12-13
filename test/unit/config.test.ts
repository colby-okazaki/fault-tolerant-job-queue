import { afterEach, describe, expect, it, vi } from 'vitest';
import { loadConfig } from '../../src/config.js';

afterEach(() => vi.unstubAllEnvs());

describe('loadConfig', () => {
  it('refuses a claim timeout shorter than the lease', () => {
    expect(() => loadConfig({ lockTtlMs: 30_000, claimIdleMs: 10_000 })).toThrow(/CLAIM_IDLE_MS must be greater than LOCK_TTL_MS/);
  });

  it('reads numbers from the environment and treats an empty value as unset', () => {
    vi.stubEnv('WORKER_CONCURRENCY', '7');
    vi.stubEnv('DEFAULT_MAX_ATTEMPTS', '');
    expect(loadConfig()).toMatchObject({ concurrency: 7, defaultMaxAttempts: 5 });
  });

  it('refuses to start on a value that is not a number', () => {
    vi.stubEnv('JOB_TIMEOUT_MS', '30s');
    expect(() => loadConfig()).toThrow('Env var JOB_TIMEOUT_MS must be a number, got "30s"');
  });
});
