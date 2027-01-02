import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

/** The platform client as the host gives it: each test says what its next answer is. */
const h = vi.hoisted(() => ({ calls: [] as any[], next: null as null | (() => Promise<unknown>) }));
vi.mock('@nekazari/sdk', () => ({
  NKZClient: class {
    constructor(public options: { baseUrl: string }) {}
    get(path: string) { h.calls.push({ method: 'GET', base: this.options.baseUrl, path }); return h.next!(); }
    post(path: string, body: unknown) { h.calls.push({ method: 'POST', base: this.options.baseUrl, path, body }); return h.next!(); }
  },
}));

const api = await import('./sigpacApi');

/** What the new platform client throws (NKZApiError): a status and the parsed body. */
const apiError = (status: number, body: unknown) => Object.assign(new Error(`HTTP ${status}`), { status, body });

let fetchSpy: ReturnType<typeof vi.fn>;
beforeEach(() => {
  h.calls = [];
  (window as any).__ENV__ = { VITE_API_URL: 'https://api.example.test/' };
  fetchSpy = vi.fn(() => Promise.reject(new Error('fetch must not be called directly')));
  vi.stubGlobal('fetch', fetchSpy);
});
afterEach(() => vi.unstubAllGlobals());

describe('SIGPAC calls', () => {
  it('all go through the platform client, which renews a lost session; none calls fetch itself', async () => {
    h.next = () => Promise.resolve({ enclosures: [] });
    await api.getSigpac('urn:p:1');
    await api.refreshSigpac('urn:p:1');
    await api.enclosureAt(-1.6, 42.8);
    await api.createSigpacParcel(['31:1:0:0:1:2:9'], 'North');
    expect(fetchSpy).not.toHaveBeenCalled();
    expect(h.calls.map((c) => `${c.method} ${c.path}`)).toEqual([
      'GET /parcels/urn%3Ap%3A1/sigpac',
      'POST /parcels/urn%3Ap%3A1/sigpac/refresh',
      'POST /sigpac/enclosure-at',
      'POST /sigpac/parcels',
    ]);
    expect(new Set(h.calls.map((c) => c.base))).toEqual(new Set(['https://api.example.test/api/cadastral-api']));
    expect(h.calls[3].body).toEqual({ references: ['31:1:0:0:1:2:9'], name: 'North' });
  });

  it('a session that could not be renewed is a lost session, on every call', async () => {
    h.next = () => Promise.reject(apiError(401, null));
    for (const call of [() => api.getSigpac('p'), () => api.refreshSigpac('p'), () => api.enclosureAt(0, 0),
      () => api.createSigpacParcel(['r'])]) {
      const err = await call().catch((e) => e);
      expect(err).toBeInstanceOf(api.SigpacApiError);
      expect(err.sessionLost).toBe(true);
    }
  });

  it('keeps the status, the code and the detail the screen words its messages with', async () => {
    h.next = () => Promise.reject(apiError(409, { error: 'taken', reference: '31:1:0:0:1:2:9' }));
    const err = await api.createSigpacParcel(['31:1:0:0:1:2:9']).catch((e) => e);
    expect(err.status).toBe(409);
    expect(err.code).toBe('taken');
    expect(err.detail.reference).toBe('31:1:0:0:1:2:9');
    expect(err.sessionLost).toBe(false);
    h.next = () => Promise.reject(apiError(422, { error: 'not_contiguous' }));
    expect((await api.createSigpacParcel(['a', 'b']).catch((e) => e)).code).toBe('not_contiguous');
  });

  it('with an older host (a plain error, no status) the failure stays generic, never a lost session', async () => {
    h.next = () => Promise.reject(new Error('HTTP 401 Unauthorized: '));
    const err = await api.enclosureAt(0, 0).catch((e) => e);
    expect(err).toBeInstanceOf(api.SigpacApiError);
    expect(err.status).toBe(0);
    expect(err.sessionLost).toBe(false);
  });

  it('a body that is text, not JSON, gives no code', async () => {
    h.next = () => Promise.reject(apiError(502, '<html>bad gateway</html>'));
    const err = await api.getSigpac('p').catch((e) => e);
    expect(err.status).toBe(502);
    expect(err.code).toBeUndefined();
    expect(err.detail).toEqual({});
  });
});
