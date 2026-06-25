<script lang="ts">
  import type { TopicSummary } from '../../lib/types';

  export let topics: TopicSummary[] = [];
  export let selectedTopic = '';
  export let query = '';
  export let loading = false;
  export let onQueryChange: (value: string) => void;
  export let onSearch: () => void;
  export let onSelect: (topic: TopicSummary) => void;
  export let page = 1;
  export let totalPages = 1;
  export let total = 0;
  export let onPrevPage: () => void;
  export let onNextPage: () => void;
</script>

<div class="panel">
  <div class="panel-header">
    <div>
      <span class="eyebrow">Topic</span>
      <strong>主题浏览</strong>
    </div>
    <span class="topic-count">{total}</span>
  </div>

  <div class="topic-filter">
    <input
      value={query}
      placeholder="搜索 Topic"
      on:input={(event) => onQueryChange(event.currentTarget.value)}
      on:keydown={(event) => {
        if (event.key === 'Enter') {
          onSearch();
        }
      }}
    />
    <button class="ghost-button topic-search-button" on:click={onSearch} disabled={loading}>
      {loading ? '加载中' : '搜索'}
    </button>
  </div>

  <div class="topic-list">
    {#if topics.length === 0}
      <div class="empty-state sidebar-empty">暂无 Topic。</div>
    {:else}
      {#each topics as topic}
        <button
          type="button"
          class="topic-row"
          class:selected={selectedTopic === topic.name}
          on:click={() => onSelect(topic)}
        >
          <span class="topic-row-name" title={topic.name}>{topic.name}</span>
          <span class="topic-row-meta">
            <span>{topic.partitions} 分区</span>
            <span>{topic.replicas} 副本</span>
          </span>
        </button>
      {/each}
    {/if}
  </div>

  <div class="topic-pagination">
    <span>{page} / {totalPages}</span>
    <div class="topic-pagination-actions">
      <button class="ghost-button" on:click={onPrevPage} disabled={page <= 1}>上一页</button>
      <button class="ghost-button" on:click={onNextPage} disabled={page >= totalPages}>下一页</button>
    </div>
  </div>
</div>
