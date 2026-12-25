import { useState } from "react";

import { type PayoutPage, money, usePolling } from "../api";

export function PayoutsPanel({ tenantId }: { tenantId: number }) {
  // Cursors of the pages walked so far; the last one is the current page.
  const [trail, setTrail] = useState<string[]>([]);
  const [status, setStatus] = useState("");

  const params = new URLSearchParams({ limit: "15" });
  const cursor = trail.at(-1);
  if (cursor) params.set("cursor", cursor);
  if (status) params.set("status", status);
  const { data, error } = usePolling<PayoutPage>(`/tenants/${tenantId}/payouts?${params}`, 2000);
  const next = data?.next_cursor;

  return (
    <section className="wide">
      <div className="row spread">
        <h2>Payouts</h2>
        <label>
          Status{" "}
          <select
            value={status}
            onChange={(e) => {
              setStatus(e.target.value);
              setTrail([]);
            }}
          >
            <option value="">All</option>
            <option value="CREATED">Created</option>
            <option value="SETTLED">Settled</option>
            <option value="FAILED">Failed</option>
          </select>
        </label>
      </div>
      {error && <p className="error">{error}</p>}
      <div className="scroll">
        <table>
          <thead>
            <tr>
              <th>ID</th>
              <th>Reference</th>
              <th>Recipient</th>
              <th className="number">Amount</th>
              <th className="number">Fee</th>
              <th>Status</th>
              <th>Updated at source</th>
            </tr>
          </thead>
          <tbody>
            {data?.items.map((payout) => (
              <tr key={payout.id}>
                <td>{payout.id}</td>
                <td>{payout.external_ref}</td>
                <td>{payout.recipient_account_id}</td>
                <td className="number">{money(payout.amount_cents)}</td>
                <td className="number">{money(payout.fee_cents)}</td>
                <td>
                  <span className={`badge ${payout.status.toLowerCase()}`}>
                    {payout.failure_reason ?? payout.status}
                  </span>
                </td>
                <td>{new Date(payout.updated_at).toLocaleString()}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {data?.items.length === 0 && <p className="muted">No payouts to show.</p>}
      <div className="row">
        <button disabled={trail.length === 0} onClick={() => setTrail([])}>
          Newest
        </button>
        <button disabled={trail.length === 0} onClick={() => setTrail(trail.slice(0, -1))}>
          Previous
        </button>
        <button disabled={!next} onClick={() => next && setTrail([...trail, next])}>
          Next
        </button>
        <span className="muted">Page {trail.length + 1}</span>
      </div>
    </section>
  );
}
