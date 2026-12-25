import { useCallback, useEffect, useRef, useState } from "react";

export interface Tenant {
  id: number;
  name: string;
  wallet_account_id: number;
  balance_cents: number;
}

export interface SystemBalance {
  total_cents: number;
  funded_cents: number;
  drift_cents: number;
  fee_escrow_cents: number;
}

export interface Batch {
  id: string;
  status: "QUEUED" | "INGESTING" | "SETTLING" | "COMPLETED" | "FAILED";
  file_name: string;
  total_rows: number;
  rows_processed: number;
  rows_accepted: number;
  rows_unchanged: number;
  rows_stale: number;
  rows_invalid: number;
  payouts_settled: number;
  payouts_failed: number;
  last_error: string | null;
  ingest_rows_per_second: number;
  settle_rows_per_second: number;
}

export interface Payout {
  id: number;
  external_ref: string;
  recipient_account_id: number;
  amount_cents: number;
  fee_cents: number;
  status: "CREATED" | "SETTLED" | "FAILED";
  failure_reason: string | null;
  updated_at: string;
}

export interface PayoutPage {
  items: Payout[];
  next_cursor: string | null;
}

export interface Analytics {
  total_volume_cents: number;
  settled_count: number;
  failed_count: number;
  failure_rate: number;
  top_recipients: {
    recipient_account_id: number;
    name: string;
    payout_count: number;
    volume_cents: number;
  }[];
}

export interface Delivery {
  event_id: number;
  type: string;
  ok: boolean;
  status: number | null;
  latency_ms: number;
  attempt: number;
  at: string;
}

export interface WebhookStats {
  pending: number;
  dead: number;
  count_cap: number;
  latency_p50_ms: number | null;
  latency_p95_ms: number | null;
  recent: Delivery[];
}

export interface DeadEvent {
  id: number;
  event_type: string;
  payout_id: number | null;
  attempts: number;
  last_error: string | null;
}

export type Mode = "200" | "500" | "delay";

export interface Receiver {
  mode: Mode;
  received: number;
  ignored_not_newer: number;
  bad_signature: number;
}

export interface TransferStorm {
  requests: number;
  duration_ms: number;
  responses: Record<string, number>;
  before: { accounts: Record<string, number>; system: SystemBalance };
  after: { accounts: Record<string, number>; system: SystemBalance };
}

export interface AnalyticsStorm {
  requests: number;
  database_loads: number;
  latency_p50_ms: number;
  latency_p95_ms: number;
}

export interface BurstProgress {
  tenant_id: number;
  total: number;
  delivered: number;
  pending: number;
  dead: number;
  delivered_p95_ms: number | null;
}

export async function api<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`/api${path}`, init);
  const body = await response.json().catch(() => null);
  if (!response.ok) {
    throw new Error(body?.error?.message ?? `Request failed with status ${response.status}`);
  }
  return body as T;
}

export function send<T>(method: "POST" | "PUT", path: string, body?: unknown): Promise<T> {
  return api<T>(path, {
    method,
    headers: { "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
}

/**
 * Fetch `path` now and again `everyMs` after each response, so slow answers never pile up.
 * A null path pauses it. Answers for a path that is no longer current are dropped.
 */
export function usePolling<T>(path: string | null, everyMs: number) {
  const [result, setResult] = useState<{ path: string; data: T } | null>(null);
  const [error, setError] = useState<string | null>(null);
  const refresh = useRef<() => void>(() => {});

  useEffect(() => {
    if (path === null) return;
    const controller = new AbortController();
    let timer: number | undefined;
    let run = 0;

    const load = async () => {
      window.clearTimeout(timer);
      const current = ++run;
      try {
        const data = await api<T>(path, { signal: controller.signal });
        if (controller.signal.aborted || current !== run) return;
        setResult({ path, data });
        setError(null);
      } catch (cause) {
        if (controller.signal.aborted || current !== run) return;
        setError((cause as Error).message);
      }
      timer = window.setTimeout(load, everyMs);
    };

    refresh.current = load;
    void load();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [path, everyMs]);

  return {
    data: result && result.path === path ? result.data : null,
    error,
    refresh: useCallback(() => refresh.current(), []),
  };
}

const usd = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
const integer = new Intl.NumberFormat("en-US");

export const money = (cents: number) => usd.format(cents / 100);
export const count = (value: number) => integer.format(value);
