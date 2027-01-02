import { NKZClient } from '@nekazari/sdk';

export interface SigpacEnclosure {
  reference: string;
  overlapAreaHa: number;
  overlapPct: number;
  enclosureAreaHa: number | null;
  sigpacUse: string | null;
  slopePct: number | null;
  irrigationCoef: number | null;
  retrievedAt: string;
}

export interface SigpacResult {
  enclosures: SigpacEnclosure[] | null;
  status?: 'updated' | 'skipped' | 'pending';
  reason?: string;
}

// API origin is a runtime value injected by the host page.
const apiOrigin = (): string =>
  String((window as any).__ENV__?.VITE_API_URL ?? (import.meta as any).env?.VITE_API_URL ?? '').replace(/\/$/, '');

/**
 * Every SIGPAC call goes through the platform client: when the session has run out it asks the host to renew
 * it and sends the request once more, so the first tap after the phone was asleep does not fail.
 */
const client = (): NKZClient => new NKZClient({ baseUrl: `${apiOrigin()}/api/cadastral-api` });

const base = (parcelId: string): string => `/parcels/${encodeURIComponent(parcelId)}/sigpac`;

export async function getSigpac(parcelId: string): Promise<SigpacResult> {
  return call(() => client().get<SigpacResult>(base(parcelId)));
}

export async function refreshSigpac(parcelId: string): Promise<SigpacResult> {
  return call(() => client().post<SigpacResult>(`${base(parcelId)}/refresh`, {}));
}

/** The recinto under a map click, as the backend summarises it. */
export interface EnclosureAt {
  reference: string;
  sigpacUse: string | null;
  areaHa: number | null;
  slopePct: number | null;
  irrigationCoef: number | null;
  geometry: { type: 'Polygon' | 'MultiPolygon'; coordinates: any };
  inParcel: string | null;
}

/** A SIGPAC call that failed. ``status`` 0: the host's client did not say why (an older platform). */
export class SigpacApiError extends Error {
  constructor(public status: number, public code?: string, public detail: Record<string, any> = {}) {
    super(`sigpac ${status}${code ? ` ${code}` : ''}`);
  }

  /** The session ran out and could not be renewed: the person has to log in again. */
  get sessionLost(): boolean {
    return this.status === 401;
  }
}

/**
 * The platform client's failure as a SigpacApiError. Read by shape, not by class: the client comes from the
 * host at run time, and an older host throws a plain Error (no status), which stays a generic failure.
 */
function sigpacError(err: unknown): SigpacApiError {
  const e = err as { status?: unknown; body?: unknown } | null;
  const status = typeof e?.status === 'number' ? e.status : 0;
  const detail = e?.body && typeof e.body === 'object' ? (e.body as Record<string, any>) : {};
  return new SigpacApiError(status, typeof detail.error === 'string' ? detail.error : undefined, detail);
}

async function call<T>(send: () => Promise<T>): Promise<T> {
  try {
    return await send();
  } catch (err) {
    throw sigpacError(err);
  }
}

function postJson<T>(path: string, body: unknown): Promise<T> {
  return call(() => client().post<T>(path, body));
}

export function enclosureAt(longitude: number, latitude: number): Promise<EnclosureAt> {
  return postJson<EnclosureAt>('/sigpac/enclosure-at', { longitude, latitude });
}

export function createSigpacParcel(
  references: string[],
  name?: string,
): Promise<{ id: string; sigpacPending: boolean }> {
  return postJson('/sigpac/parcels', name ? { references, name } : { references });
}
