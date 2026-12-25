import { type Analytics, count, money, usePolling } from "../api";

export function AnalyticsPanel({ tenantId }: { tenantId: number }) {
  const { data, error } = usePolling<Analytics>(`/tenants/${tenantId}/analytics`, 3000);

  return (
    <section>
      <h2>Last 24 hours</h2>
      {error && <p className="error">{error}</p>}
      {data && (
        <>
          <dl className="figures">
            <div>
              <dt>Volume</dt>
              <dd>{money(data.total_volume_cents)}</dd>
            </div>
            <div>
              <dt>Settled</dt>
              <dd>{count(data.settled_count)}</dd>
            </div>
            <div>
              <dt>Failure rate</dt>
              <dd>{(data.failure_rate * 100).toFixed(2)}%</dd>
            </div>
          </dl>
          {data.top_recipients.length === 0 ? (
            <p className="muted">No settled payouts in this window.</p>
          ) : (
            <table>
              <thead>
                <tr>
                  <th>Top recipients</th>
                  <th className="number">Payouts</th>
                  <th className="number">Volume</th>
                </tr>
              </thead>
              <tbody>
                {data.top_recipients.map((r) => (
                  <tr key={r.recipient_account_id}>
                    <td>{r.name}</td>
                    <td className="number">{count(r.payout_count)}</td>
                    <td className="number">{money(r.volume_cents)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </>
      )}
    </section>
  );
}
