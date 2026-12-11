<script lang="ts">
  import { fetchThroughline } from '../lib/api';
  import { ago, type ThroughlineStatus } from '../lib/types';

  // Throughline block for the health panel: registration, the last
  // reconcile and what it pushed, and when each other host last checked in.
  // Renders nothing when this host is not registered.
  let status = $state<ThroughlineStatus | null>(null);
  fetchThroughline().then((s) => (status = s)).catch(() => (status = null));
</script>

{#if status?.registered}
  {@const r = status.reconcile}
  <div class="tl-card mb-5">
    <div class="flex items-baseline justify-between mb-2">
      <h3 class="tl-title">Throughline</h3>
      <span class="text-[10px] font-mono text-[var(--text-secondary)] opacity-50">{r?.url ?? ''}</span>
    </div>
    {#if r?.last_error}
      <p class="text-xs mb-2" style="color: var(--color-events)">Last reconcile failed: {r.last_error}</p>
    {/if}
    <p class="text-xs text-[var(--text-secondary)] mb-3">
      {#if r?.last_reconcile}
        Last reconcile {ago(r.last_reconcile)}: {r.memories} memories mirrored, {r.pushed} pushed, {r.dropped} dropped;
        {r.transcripts_uploaded} transcripts uploaded since this server started{#if r.transcripts_pending}, {r.transcripts_pending} waiting{/if}.
      {:else}
        Not reconciled since this server started.
      {/if}
    </p>
    {#if status.hosts_status && status.hosts_status !== 'ok'}
      <p class="text-xs" style="color: var(--color-events)">
        Other hosts unavailable: throughline {status.hosts_status}.
      </p>
    {:else if (status.hosts ?? []).length === 0}
      <p class="text-xs text-[var(--text-secondary)]">No other hosts registered.</p>
    {:else}
      <ul class="space-y-1">
        {#each status.hosts ?? [] as h}
          <li class="flex justify-between text-xs font-mono">
            <span>{h.hostname}</span>
            <span class="text-[var(--text-secondary)]">seen {ago(h.last_seen)}</span>
          </li>
        {/each}
      </ul>
    {/if}
  </div>
{/if}

<style>
  .tl-card {
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 16px 18px;
  }
  .tl-title {
    font-size: 13px;
    font-weight: 600;
    color: var(--text-primary);
  }
</style>
