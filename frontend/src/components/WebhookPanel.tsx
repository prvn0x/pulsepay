import { useState } from "react";

import {
  type DeadEvent,
  type Mode,
  type Receiver,
  type WebhookStats,
  count,
  send,
  usePolling,
} from "../api";

const MODES: { value: Mode; label: string }[] = [
  { value: "200", label: "200 OK" },
  { value: "500", label: "500 Error" },
  { value: "delay", label: "10s Delay" },
];

export function WebhookPanel({ tenantId }: { tenantId: number }) {
  const receiver = usePolling<Receiver>(`/mock-webhook/${tenantId}`, 1500);
  const stats = usePolling<WebhookStats>(`/tenants/${tenantId}/webhooks/stats`, 1500);
  const dead = usePolling<{ items: DeadEvent[] }>(
    `/tenants/${tenantId}/webhooks/events?status=DEAD&limit=10`,
    2000,
  );
  const [error, setError] = useState<string | null>(null);

  async function act(action: () => Promise<unknown>) {
    setError(null);
    try {
      await action();
    } catch (cause) {
      setError((cause as Error).message);
    }
    receiver.refresh();
    stats.refresh();
    dead.refresh();
  }

  const s = stats.data;
  const capped = (value: number) => (s && value >= s.count_cap ? `${count(value)}+` : count(value));
  const problem = error ?? receiver.error ?? stats.error ?? dead.error;

  return (
    <section className="wide">
      <h2>Webhooks</h2>
      <div className="row" role="group" aria-label="Mock endpoint mode">
        <span>Mock endpoint answers</span>
        {MODES.map(({ value, label }) => (
          <button
            key={value}
            aria-pressed={receiver.data?.mode === value}
            onClick={() =>
              act(() => send("PUT", `/mock-webhook/${tenantId}/mode`, { mode: value }))
            }
          >
            {label}
          </button>
        ))}
      </div>
      {problem && <p className="error">{problem}</p>}
      {s && receiver.data && (
        <dl className="figures">
          <Figure label="Waiting" value={capped(s.pending)} />
          <Figure label="Failed for good" value={capped(s.dead)} />
          <Figure label="Latency p50" value={s.latency_p50_ms === null ? "–" : `${s.latency_p50_ms} ms`} />
          <Figure label="Latency p95" value={s.latency_p95_ms === null ? "–" : `${s.latency_p95_ms} ms`} />
          <Figure label="Accepted by endpoint" value={count(receiver.data.received)} />
          <Figure label="Ignored as outdated" value={count(receiver.data.ignored_not_newer)} />
        </dl>
      )}
      <div className="columns">
        <div className="scroll">
          <h3>Recent deliveries</h3>
          <table>
            <thead>
              <tr>
                <th>Event</th>
                <th>Type</th>
                <th>Try</th>
                <th>Result</th>
                <th className="number">Latency</th>
              </tr>
            </thead>
            <tbody>
              {s?.recent.slice(0, 10).map((d) => (
                <tr key={`${d.event_id}-${d.at}`}>
                  <td>{d.event_id}</td>
                  <td>{d.type}</td>
                  <td>{d.attempt}</td>
                  <td>
                    <span className={d.ok ? "badge good" : "badge bad"}>
                      {d.status ?? "No answer"}
                    </span>
                  </td>
                  <td className="number">{count(d.latency_ms)} ms</td>
                </tr>
              ))}
            </tbody>
          </table>
          {s?.recent.length === 0 && <p className="muted">Nothing delivered yet.</p>}
        </div>
        <div className="scroll">
          <div className="row spread">
            <h3>Failed events</h3>
            {!!dead.data?.items.length && (
              <button
                onClick={() =>
                  act(() => send("POST", `/tenants/${tenantId}/webhooks/events/replay-all`))
                }
              >
                Replay all
              </button>
            )}
          </div>
          <table>
            <thead>
              <tr>
                <th>Event</th>
                <th>Type</th>
                <th>Tries</th>
                <th>Last error</th>
                <th />
              </tr>
            </thead>
            <tbody>
              {dead.data?.items.map((event) => (
                <tr key={event.id}>
                  <td>{event.id}</td>
                  <td>{event.event_type}</td>
                  <td>{event.attempts}</td>
                  <td className="clip" title={event.last_error ?? ""}>
                    {event.last_error}
                  </td>
                  <td>
                    <button
                      onClick={() =>
                        act(() =>
                          send("POST", `/tenants/${tenantId}/webhooks/events/${event.id}/replay`),
                        )
                      }
                    >
                      Replay
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {dead.data?.items.length === 0 && <p className="muted">No failed events.</p>}
        </div>
      </div>
    </section>
  );
}

function Figure({ label, value }: { label: string; value: string }) {
  return (
    <div>
      <dt>{label}</dt>
      <dd>{value}</dd>
    </div>
  );
}
