import { useState } from "react";

import { type SystemBalance, type Tenant, count, money, usePolling } from "./api";
import { AnalyticsPanel } from "./components/AnalyticsPanel";
import { BatchPanel } from "./components/BatchPanel";
import { PayoutsPanel } from "./components/PayoutsPanel";
import { StressPanel } from "./components/StressPanel";
import { WebhookPanel } from "./components/WebhookPanel";

export function App() {
  const tenants = usePolling<Tenant[]>("/tenants", 2000);
  const system = usePolling<SystemBalance>("/system/balance", 1000);
  const [tenantId, setTenantId] = useState(1);

  const tenant = tenants.data?.find((t) => t.id === tenantId);
  const balance = system.data;
  const problem = tenants.error ?? system.error;

  return (
    <>
      <header>
        <h1>PulsePay</h1>
        <label>
          Tenant{" "}
          <select value={tenantId} onChange={(e) => setTenantId(Number(e.target.value))}>
            {tenants.data?.map((t) => (
              <option key={t.id} value={t.id}>
                {t.name}
              </option>
            ))}
          </select>
        </label>
        <dl className="figures">
          <div>
            <dt>Tenant wallet</dt>
            <dd>{tenant ? money(tenant.balance_cents) : "…"}</dd>
          </div>
          <div>
            <dt>Platform fees</dt>
            <dd>{balance ? money(balance.fee_escrow_cents) : "…"}</dd>
          </div>
          <div>
            <dt>Total system balance</dt>
            <dd data-testid="system-balance">{balance ? money(balance.total_cents) : "…"}</dd>
          </div>
          {balance && (
            <span className={balance.drift_cents === 0 ? "badge good" : "badge bad"}>
              {balance.drift_cents === 0
                ? "Balanced"
                : `Off by ${count(balance.drift_cents)} cents`}
            </span>
          )}
        </dl>
      </header>
      {problem && <p className="error banner">Cannot reach the API: {problem}</p>}
      <main>
        {/* Keyed by tenant so no state leaks from one tenant's view into another's. */}
        <BatchPanel key={`batch-${tenantId}`} tenantId={tenantId} />
        <AnalyticsPanel tenantId={tenantId} />
        <PayoutsPanel key={`payouts-${tenantId}`} tenantId={tenantId} />
        <WebhookPanel key={`webhooks-${tenantId}`} tenantId={tenantId} />
        <StressPanel tenants={tenants.data ?? []} />
      </main>
    </>
  );
}
