<script lang="ts">
  import type { ConnectionProfile } from '../../lib/types';

  export let connections: ConnectionProfile[] = [];
  export let selectedId = '';
  export let onCreate: () => void;
  export let onSelect: (connection: ConnectionProfile) => void;
  export let onDelete: (connection: ConnectionProfile) => void;
  export let onToggleReadOnly: (connection: ConnectionProfile, readOnly: boolean) => void;

  let query = '';

  function matchesConnection(connection: ConnectionProfile, needle: string): boolean {
    const haystack = [connection.name, connection.bootstrapServers, connection.security]
      .filter(Boolean)
      .join(' ')
      .toLowerCase();
    return haystack.includes(needle);
  }

  $: needle = query.trim().toLowerCase();
  $: filteredConnections =
    needle.length === 0 ? connections : connections.filter((connection) => matchesConnection(connection, needle));
</script>

<div class="panel connection-list">
  <div class="panel-header">
    <div>
      <span class="eyebrow">集群</span>
      <strong>连接列表</strong>
    </div>
    <button class="compact-primary-button" on:click={onCreate}>添加</button>
  </div>

  <div class="connection-filter">
    <input bind:value={query} placeholder="搜索集群（名称 / 地址）" />
  </div>

  <div class="connection-items">
    {#if connections.length === 0}
      <div class="empty-state sidebar-empty">还没有保存的连接。</div>
    {:else if filteredConnections.length === 0}
      <div class="empty-state sidebar-empty">没有匹配的连接。</div>
    {:else}
      {#each filteredConnections as connection}
        <!-- svelte-ignore a11y_click_events_have_key_events -->
        <div
          class:selected={connection.id === selectedId}
          class="connection-item"
          role="button"
          tabindex="0"
          on:click={() => onSelect(connection)}
          on:keydown={(event) => {
            if (event.key === 'Enter' || event.key === ' ') {
              event.preventDefault();
              onSelect(connection);
            }
          }}
        >
          <div class="connection-topline">
            <strong>{connection.name}</strong>
            <span class:readonly={connection.readOnly} class="pill">{connection.readOnly ? '只读' : '可写'}</span>
          </div>
          <p title={connection.bootstrapServers}>{connection.bootstrapServers}</p>
          <div class="connection-meta">
            <span>{connection.security}</span>
            <span class="connection-actions">
              <span class="connection-status">{connection.status}</span>
              <button
                class="link-button"
                on:click|stopPropagation={() => onToggleReadOnly(connection, !connection.readOnly)}
              >
                {connection.readOnly ? '改为可写' : '改为只读'}
              </button>
              <button class="link-button danger" on:click|stopPropagation={() => onDelete(connection)}>
                删除
              </button>
            </span>
          </div>
        </div>
      {/each}
    {/if}
  </div>
</div>
