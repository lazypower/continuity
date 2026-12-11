<script lang="ts">
  import { fetchSearch, fetchThroughline } from '../lib/api';
  import { ago, type RemoteSearch, type SearchResult } from '../lib/types';
  import MemoryCard from './MemoryCard.svelte';

  let query = $state('');
  let mode = $state<'find' | 'search'>('find');
  let category = $state('');
  let limit = $state(10);
  let results = $state<SearchResult[]>([]);
  let resultCount = $state(0);
  let loading = $state(false);
  let error = $state('');
  let searched = $state(false);
  let remote = $state<RemoteSearch | null>(null);

  // Scope is offered only when this host is registered with throughline.
  let registered = $state(false);
  let scope = $state<'all' | 'local'>('all');
  fetchThroughline().then((s) => (registered = s.registered)).catch(() => (registered = false));

  function remoteHeader(r: RemoteSearch): string {
    switch (r.status) {
      case 'ok':
        break;
      case 'unauthorized':
        return 'Throughline rejected this host\'s token: other hosts were not searched. Run `continuity register throughline` again.';
      case 'unreachable':
        return 'Throughline unreachable: other hosts were not searched.';
      default:
        return `Throughline error: other hosts were not searched (${r.error ?? 'unknown'}).`;
    }
    if (r.hosts.length === 0) return 'No other hosts registered with throughline.';
    const hosts = r.hosts.map((h) => `${h.hostname} (seen ${ago(h.last_seen)})`).join(', ');
    const n = r.results.length;
    return `${n} remote result${n === 1 ? '' : 's'} from ${hosts}; other hosts' views, read-only`;
  }

  async function doSearch() {
    if (!query.trim()) return;
    loading = true;
    error = '';
    searched = true;
    try {
      const data = await fetchSearch(query, mode, limit, category || undefined, scope === 'local');
      results = data.results || [];
      resultCount = data.count;
      remote = data.remote ?? null;
    } catch (e) {
      error = String(e);
      results = [];
      remote = null;
    } finally {
      loading = false;
    }
  }

  function handleKeydown(e: KeyboardEvent) {
    if (e.key === 'Enter') doSearch();
  }

  const categories = ['', 'profile', 'preferences', 'feedback', 'entities', 'events', 'patterns', 'cases', 'reference'];
</script>

<div class="p-6 max-w-4xl mx-auto">
  <h2 class="text-lg font-semibold mb-5">Search Memories</h2>

  <div class="search-bar flex gap-2 mb-5">
    <div class="flex-1 relative">
      <input
        type="text"
        bind:value={query}
        onkeydown={handleKeydown}
        placeholder="What are you looking for?"
        class="w-full px-4 py-2.5 rounded-lg border border-[var(--border)] bg-[var(--bg-card)] text-[var(--text-primary)] text-sm focus:outline-none focus:border-[var(--color-accent)] focus:ring-1 focus:ring-[var(--color-accent)] placeholder:text-[var(--text-secondary)] placeholder:opacity-50"
      />
    </div>
    <select
      bind:value={mode}
      class="px-3 py-2.5 rounded-lg border border-[var(--border)] bg-[var(--bg-card)] text-[var(--text-primary)] text-sm focus:outline-none focus:border-[var(--color-accent)]"
    >
      <option value="find">Find</option>
      <option value="search">Search</option>
    </select>
    <select
      bind:value={category}
      class="px-3 py-2.5 rounded-lg border border-[var(--border)] bg-[var(--bg-card)] text-[var(--text-primary)] text-sm focus:outline-none focus:border-[var(--color-accent)]"
    >
      {#each categories as cat}
        <option value={cat}>{cat || 'All categories'}</option>
      {/each}
    </select>
    {#if registered}
      <select
        bind:value={scope}
        aria-label="Which hosts to search"
        class="px-3 py-2.5 rounded-lg border border-[var(--border)] bg-[var(--bg-card)] text-[var(--text-primary)] text-sm focus:outline-none focus:border-[var(--color-accent)]"
      >
        <option value="all">All hosts</option>
        <option value="local">This host</option>
      </select>
    {/if}
    <button
      onclick={doSearch}
      disabled={loading || !query.trim()}
      class="search-btn px-5 py-2.5 rounded-lg text-sm font-medium disabled:opacity-30 transition-all"
    >
      {#if loading}
        <span class="loading-dots">...</span>
      {:else}
        Search
      {/if}
    </button>
  </div>

  {#if error}
    <p class="text-red-400 text-sm bg-red-400/10 px-4 py-3 rounded-lg mb-4">{error}</p>
  {/if}

  {#if searched && !loading}
    <div class="flex items-center gap-2 mb-4">
      <span class="text-sm text-[var(--text-secondary)]">
        {resultCount} result{resultCount !== 1 ? 's' : ''}
      </span>
      <span class="text-xs font-mono text-[var(--text-secondary)] opacity-40">
        "{query}" via {mode}
      </span>
    </div>
  {/if}

  {#if searched && !loading && results.length === 0 && !remote?.results.length}
    <div class="text-center py-12">
      <p class="text-[var(--text-secondary)] text-sm">No memories match that query.</p>
    </div>
  {/if}

  <div class="space-y-3">
    {#each results as result, i}
      <div class="fade-in" style="animation-delay: {i * 50}ms">
        <MemoryCard
          uri={result.uri}
          category={result.category}
          l0_abstract={result.l0_abstract}
          l1_overview={result.l1_overview}
          relevance={result.relevance}
          score={result.score}
          retracted={result.retracted}
        />
      </div>
    {/each}
  </div>

  {#if remote && !loading}
    <p class="text-sm mt-6 mb-3 {remote.status === 'ok' ? 'text-[var(--text-secondary)]' : 'remote-warning'}">
      {remoteHeader(remote)}
    </p>
    <div class="space-y-3">
      {#each remote.results as hit, i}
        <div class="fade-in" style="animation-delay: {(results.length + i) * 50}ms">
          <MemoryCard
            uri={hit.uri}
            category={hit.category}
            l0_abstract={hit.l0_abstract}
            score={hit.score}
            host={hit.hostname}
            lastSeen={hit.last_seen}
          />
        </div>
      {/each}
    </div>
  {/if}
</div>

<style>
  .search-btn {
    background: var(--color-accent);
    color: #0a0f1a;
  }
  .search-btn:hover:not(:disabled) {
    background: var(--color-accent-dim);
    box-shadow: 0 0 16px rgba(212, 168, 67, 0.2);
  }

  .remote-warning {
    color: var(--color-events);
  }

  .loading-dots {
    animation: blink 1s ease-in-out infinite;
  }
  @keyframes blink {
    0%, 100% { opacity: 0.3; }
    50% { opacity: 1; }
  }
</style>
