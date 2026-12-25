import { type FormEvent, useState } from "react";

import { type Batch, api, count, send, usePolling } from "../api";

const PHASE: Record<Batch["status"], string> = {
  QUEUED: "Waiting for a worker",
  INGESTING: "Reading rows",
  SETTLING: "Settling payouts",
  COMPLETED: "Completed",
  FAILED: "Stopped",
};

export function BatchPanel({ tenantId }: { tenantId: number }) {
  const batches = usePolling<Batch[]>(`/tenants/${tenantId}/payout-batches?limit=5`, 1000);
  const [uploading, setUploading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  async function upload(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const form = event.currentTarget;
    setUploading(true);
    setError(null);
    try {
      await api(`/tenants/${tenantId}/payout-batches`, {
        method: "POST",
        headers: { "Idempotency-Key": crypto.randomUUID?.() ?? `${Date.now()}-${Math.random()}` },
        body: new FormData(form),
      });
      form.reset();
      batches.refresh();
    } catch (cause) {
      setError((cause as Error).message);
    } finally {
      setUploading(false);
    }
  }

  return (
    <section>
      <h2>Payout batches</h2>
      <form onSubmit={upload} className="row">
        <input type="file" name="file" accept=".csv,text/csv" required aria-label="Payout CSV" />
        <button disabled={uploading}>{uploading ? "Uploading…" : "Upload CSV"}</button>
      </form>
      {error && <p className="error">{error}</p>}
      {batches.data?.length === 0 && <p className="muted">No batches yet. Upload a CSV to start.</p>}
      {batches.data?.map((batch) => (
        <BatchRow
          key={batch.id}
          batch={batch}
          tenantId={tenantId}
          onRetry={async () => {
            try {
              await send("POST", `/tenants/${tenantId}/payout-batches/${batch.id}/retry`);
              setError(null);
            } catch (cause) {
              setError((cause as Error).message);
            }
            batches.refresh();
          }}
        />
      ))}
    </section>
  );
}

function BatchRow(props: { batch: Batch; tenantId: number; onRetry: () => void }) {
  const { batch, tenantId, onRetry } = props;
  const settled = batch.payouts_settled + batch.payouts_failed;
  const settling = batch.status === "SETTLING";
  const active = settling || batch.status === "INGESTING" || batch.status === "QUEUED";
  const reported = batch.rows_invalid + batch.rows_stale;

  return (
    <article className="batch">
      <div className="row spread">
        <strong>{batch.file_name}</strong>
        <span className={`badge ${batch.status.toLowerCase()}`}>{PHASE[batch.status]}</span>
      </div>
      {active && (
        <progress
          value={settling ? settled : batch.rows_processed}
          max={settling ? Math.max(batch.rows_accepted, 1) : batch.total_rows}
        />
      )}
      <p>
        {count(batch.rows_processed)} of {count(batch.total_rows)} rows read at{" "}
        {count(batch.ingest_rows_per_second)}/s. {count(batch.payouts_settled)} settled
        {batch.payouts_failed > 0 && `, ${count(batch.payouts_failed)} failed`}
        {settled > 0 && ` at ${count(batch.settle_rows_per_second)}/s`}.
      </p>
      <p className="muted">
        {count(batch.rows_invalid)} invalid, {count(batch.rows_stale)} stale,{" "}
        {count(batch.rows_unchanged)} unchanged.{" "}
        {reported > 0 && (
          <a href={`/api/tenants/${tenantId}/payout-batches/${batch.id}/errors.csv`}>
            Download error CSV
          </a>
        )}
      </p>
      {batch.last_error && <p className="error">{batch.last_error}</p>}
      {batch.status === "FAILED" && (
        <div>
          <button onClick={onRetry}>Resume batch</button>
        </div>
      )}
    </article>
  );
}
