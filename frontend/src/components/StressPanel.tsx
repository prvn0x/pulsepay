import { type ReactNode, useState } from "react";

import {
  type AnalyticsStorm,
  type BurstProgress,
  type Tenant,
  type TransferStorm,
  count,
  money,
  send,
  usePolling,
} from "../api";

export function StressPanel({ tenants }: { tenants: Tenant[] }) {
  // The first tenant usually has a batch backlog, so the burst uses the other two.
  const [a, b, c] = tenants;
  if (!a || !b || !c) return null;
  return (
    <section className="wide">
      <h2>Stress controls</h2>
      <div className="columns three">
        <TransferTest a={a} b={b} />
        <AnalyticsTest tenant={a} />
        <BurstTest slow={c} healthy={b} />
      </div>
    </section>
  );
}

function useRun<T>(start: () => Promise<T>) {
  const [state, setState] = useState<{ busy: boolean; result?: T; error?: string }>({ busy: false });
  async function run() {
    setState({ busy: true });
    try {
      setState({ busy: false, result: await start() });
    } catch (cause) {
      setState({ busy: false, error: (cause as Error).message });
    }
  }
  return { ...state, run };
}

function Test(props: {
  title: string;
  note: string;
  busy: boolean;
  error?: string;
  onRun: () => void;
  children: ReactNode;
}) {
  return (
    <div>
      <h3>{props.title}</h3>
      <p className="muted">{props.note}</p>
      <button disabled={props.busy} onClick={props.onRun}>
        {props.busy ? "Running…" : "Run"}
      </button>
      {props.error && <p className="error">{props.error}</p>}
      {props.children}
    </div>
  );
}

function TransferTest({ a, b }: { a: Tenant; b: Tenant }) {
  const { run, result, ...state } = useRun(() =>
    send<TransferStorm>("POST", "/simulations/opposing-transfers", {
      account_a: a.wallet_account_id,
      account_b: b.wallet_account_id,
      count: 50,
    }),
  );
  return (
    <Test
      title="50 opposing transfers"
      note={`25 from ${a.name} to ${b.name} and 25 back, all at once.`}
      onRun={run}
      {...state}
    >
      {result && (
        <p>
          {count(result.responses["201"] ?? 0)} of {result.requests} succeeded in{" "}
          {result.duration_ms} ms. System total {money(result.after.system.total_cents)}, drift{" "}
          {result.after.system.drift_cents} cents.
        </p>
      )}
    </Test>
  );
}

function AnalyticsTest({ tenant }: { tenant: Tenant }) {
  const { run, result, ...state } = useRun(() =>
    send<AnalyticsStorm>("POST", "/simulations/analytics-storm", {
      tenant_id: tenant.id,
      count: 100,
    }),
  );
  return (
    <Test
      title="100 analytics refreshes"
      note={`Everyone reloads ${tenant.name} in the same moment.`}
      onRun={run}
      {...state}
    >
      {result && (
        <p>
          {result.requests} answers from {result.database_loads} database{" "}
          {result.database_loads === 1 ? "load" : "loads"}. p95 {result.latency_p95_ms} ms.
        </p>
      )}
    </Test>
  );
}

function BurstTest({ slow, healthy }: { slow: Tenant; healthy: Tenant }) {
  const { run, result, ...state } = useRun(() =>
    send<{ burst_id: string }>("POST", "/simulations/webhook-burst", {
      slow_tenant_id: slow.id,
      healthy_tenant_id: healthy.id,
      events_per_tenant: 100,
    }),
  );
  const progress = usePolling<BurstProgress[]>(
    result ? `/simulations/webhook-burst/${result.burst_id}` : null,
    1000,
  );
  const name = (id: number) => (id === slow.id ? `${slow.name} (slow)` : healthy.name);
  return (
    <Test
      title="Webhook burst"
      note={`100 test events each, sent ahead of any backlog. Sets ${slow.name} to a 10s delay and leaves it there.`}
      onRun={run}
      {...state}
    >
      {progress.data?.map((row) => (
        <p key={row.tenant_id}>
          {name(row.tenant_id)}: {row.delivered} of {row.total} delivered, {row.pending} waiting
          {row.dead > 0 && `, ${row.dead} failed`}
          {row.delivered_p95_ms !== null && `, p95 ${count(row.delivered_p95_ms)} ms`}
        </p>
      ))}
    </Test>
  );
}
