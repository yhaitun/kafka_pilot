<script lang="ts">
  import { onMount } from 'svelte';
  import MetricCard from './components/MetricCard.svelte';
  import ConnectionForm from './features/connections/ConnectionForm.svelte';
  import ConnectionList from './features/connections/ConnectionList.svelte';
  import TopicTable from './features/topics/TopicTable.svelte';
  import { deleteConnection, loadConnections, loadMessages, loadOverview, loadTopics, produceMessage, saveConnection, setConnectionReadOnly } from './lib/desktop';
  import type {
    BrowseRequest,
    ClusterOverview,
    ConnectionProfile,
    ConnectionUpsertRequest,
    MessageRecord,
    ProduceResult,
    TopicListResponse,
    TopicSummary
  } from './lib/types';

  let connections: ConnectionProfile[] = [];
  let selectedConnection: ConnectionProfile | null = null;
  let overview: ClusterOverview | null = null;
  let topics: TopicSummary[] = [];
  let topicPage = 1;
  let topicPageSize = 8;
  let topicTotal = 0;
  let topicTotalPages = 1;
  let selectedTopic: TopicSummary | null = null;
  let selectedPartition = 0;
  let messages: MessageRecord[] = [];
  let selectedMessage: MessageRecord | null = null;
  let messageQuery = '';
  let messageNeedle = '';
  let filteredMessages: MessageRecord[] = [];
  let messageBackStack: number[] = [];
  let messageCurrentStart: number | null = null;
  let messageNextCursor: number | null = null;
  let messageReachedTail = false;
  let messageTimeOrder: 'asc' | 'desc' = 'desc';
  let topicQuery = '';
  let loadingTopics = false;
  let loadingMessages = false;
  let sendingMessage = false;
  let savingConnection = false;
  let showConnectionModal = false;
  let showMessagePreviewModal = false;
  let showProduceModal = false;
  let showDeleteModal = false;
  let deleting = false;
  let pendingDelete: ConnectionProfile | null = null;
  let error = '';
  let produceKey = '';
  let produceValue = '{\n  "event": "debug.sample",\n  "source": "kafka-pilot"\n}';
  let produceResult: ProduceResult | null = null;
  const produceKeyFieldId = 'produce-key';
  const produceValueFieldId = 'produce-value';

  onMount(async () => {
    await bootstrap();
  });

  async function bootstrap() {
    try {
      connections = await loadConnections();
      if (connections.length > 0) {
        await selectConnection(connections[0]);
      }
    } catch (err) {
      error = String(err);
    }
  }

  async function selectConnection(connection: ConnectionProfile) {
    selectedConnection = connection;
    selectedTopic = null;
    selectedPartition = 0;
    selectedMessage = null;
    showMessagePreviewModal = false;
    messages = [];
    messageBackStack = [];
    messageCurrentStart = null;
    messageNextCursor = null;
    messageReachedTail = false;
    topicQuery = '';
    topicPage = 1;
    error = '';

    try {
      overview = await loadOverview(connection.id);
      await refreshTopics();
    } catch (err) {
      error = String(err);
    }
  }

  async function refreshTopics() {
    if (!selectedConnection) return;
    loadingTopics = true;
    try {
      const previousTopicName = selectedTopic?.name ?? '';
      const response: TopicListResponse = await loadTopics(
        selectedConnection.id,
        topicQuery,
        topicPage,
        topicPageSize
      );
      topics = response.items;
      topicPage = response.page;
      topicTotal = response.total;
      topicTotalPages = response.totalPages;

      const topicToSelect =
        topics.find((item) => item.name === previousTopicName) ?? topics[0] ?? null;

      if (topicToSelect) {
        selectedPartition =
          topicToSelect.name === previousTopicName
            ? Math.min(selectedPartition, Math.max(0, topicToSelect.partitions - 1))
            : 0;
        selectedTopic = topicToSelect;
        await browseTopic();
      } else {
        selectedTopic = null;
        selectedPartition = 0;
        messages = [];
        selectedMessage = null;
      }
    } catch (err) {
      error = String(err);
    } finally {
      loadingTopics = false;
    }
  }

  async function selectTopic(topic: TopicSummary) {
    selectedTopic = topic;
    selectedPartition = 0;
    selectedMessage = null;
    showMessagePreviewModal = false;
    messageBackStack = [];
    messageCurrentStart = null;
    messageNextCursor = null;
    messageReachedTail = false;
    await browseTopic();
  }

  async function changeSelectedPartition() {
    if (!selectedTopic || loadingMessages) return;
    selectedPartition = Math.min(selectedPartition, Math.max(0, selectedTopic.partitions - 1));
    selectedMessage = null;
    showMessagePreviewModal = false;
    messageBackStack = [];
    messageCurrentStart = null;
    messageNextCursor = null;
    messageReachedTail = false;
    await browseTopic();
  }

  async function changeTopicPage(nextPage: number) {
    if (!selectedConnection) return;
    topicPage = nextPage;
    await refreshTopics();
  }

  async function submitTopicSearch() {
    topicPage = 1;
    await refreshTopics();
  }

  async function browseTopic(cursor?: number) {
    if (!selectedConnection || !selectedTopic) return;
    loadingMessages = true;
    error = '';

    if (cursor === undefined) {
      messageBackStack = [];
      messageCurrentStart = null;
      messageNextCursor = null;
      messageReachedTail = false;
    }

    const request: BrowseRequest = {
      connectionId: selectedConnection.id,
      topic: selectedTopic.name,
      partition: selectedPartition,
      mode: cursor !== undefined ? 'continue' : 'latest',
      cursor,
      limit: 12
    };

    try {
      const response = await loadMessages(request);
      messages = response.records;
      messageNextCursor = response.nextCursor ?? null;
      messageReachedTail = Boolean(response.reachedTail);
      const parts = String(response.requestId ?? '').split(':');
      const parsed = Number(parts[parts.length - 1]);
      messageCurrentStart = Number.isFinite(parsed) ? parsed : null;
      selectedMessage = null;
      showMessagePreviewModal = false;
    } catch (err) {
      error = String(err);
    } finally {
      loadingMessages = false;
    }
  }

  async function nextMessagePage() {
    if (!selectedTopic || loadingMessages) return;
    if (messageNextCursor === null) return;
    if (messageReachedTail) return;
    if (messageCurrentStart !== null) {
      messageBackStack = [...messageBackStack, messageCurrentStart];
    }
    await browseTopic(messageNextCursor);
  }

  async function prevMessagePage() {
    if (!selectedTopic || loadingMessages) return;
    if (messageBackStack.length === 0) return;
    const previousStart = messageBackStack[messageBackStack.length - 1];
    messageBackStack = messageBackStack.slice(0, -1);
    await browseTopic(previousStart);
  }

  function matchesMessage(message: MessageRecord, needle: string): boolean {
    const haystack = [
      String(message.offset ?? ''),
      message.timestamp ?? '',
      message.keyPreview ?? '',
      message.valuePreview ?? '',
      ...message.headers.map((header) => `${header.key ?? ''}:${header.value ?? ''}`)
    ]
      .filter(Boolean)
      .join(' ')
      .toLowerCase();
    return haystack.includes(needle);
  }

  function parseTimestampValue(value: string): number {
    const match = value.match(/^-?\d+/);
    return match ? Number(match[0]) : 0;
  }

  function formatTimestampLabel(value: string): string {
    const raw = parseTimestampValue(value);
    if (!Number.isFinite(raw) || raw <= 0) return value;
    const date = new Date(raw);
    const formatted = date.toLocaleString('zh-CN', {
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hour12: false
    });
    if (value.includes('log-append-time')) return `${formatted} (append)`;
    if (value.includes('create-time')) return `${formatted} (create)`;
    return formatted;
  }

  $: messageNeedle = messageQuery.trim().toLowerCase();
  $: filteredMessages =
    messageNeedle.length === 0
      ? messages
      : messages.filter((message) => matchesMessage(message, messageNeedle));
  $: sortedMessages = [...filteredMessages].sort((left, right) => {
    const leftValue = parseTimestampValue(left.timestamp);
    const rightValue = parseTimestampValue(right.timestamp);
    if (leftValue === rightValue) {
      return messageTimeOrder === 'asc'
        ? left.offset - right.offset
        : right.offset - left.offset;
    }
    return messageTimeOrder === 'asc' ? leftValue - rightValue : rightValue - leftValue;
  });

  async function sendMessage() {
    if (!selectedConnection || !selectedTopic) return;
    sendingMessage = true;
    error = '';
    produceResult = null;

    try {
      produceResult = await produceMessage({
        connectionId: selectedConnection.id,
        topic: selectedTopic.name,
        key: produceKey.trim() ? produceKey : undefined,
        value: produceValue,
        partition: selectedPartition
      });
    } catch (err) {
      error = String(err);
    } finally {
      sendingMessage = false;
    }
  }

  function openProduceModal() {
    if (!selectedTopic) return;
    showProduceModal = true;
    error = '';
    produceResult = null;
  }

  function closeProduceModal() {
    if (!sendingMessage) {
      showProduceModal = false;
    }
  }

  async function submitConnection(request: ConnectionUpsertRequest) {
    savingConnection = true;
    error = '';

    try {
      const profile = await saveConnection(request);
      connections = await loadConnections();
      await selectConnection(profile);
      showConnectionModal = false;
    } catch (err) {
      error = String(err);
    } finally {
      savingConnection = false;
    }
  }

  function requestDelete(connection: ConnectionProfile) {
    pendingDelete = connection;
    showDeleteModal = true;
  }

  async function toggleReadOnly(connection: ConnectionProfile, readOnly: boolean) {
    error = '';
    try {
      await setConnectionReadOnly(connection.id, readOnly);
      connections = await loadConnections();
      if (selectedConnection?.id === connection.id) {
        const updated = connections.find((item) => item.id === connection.id);
        if (updated) {
          selectedConnection = updated;
        }
      }
    } catch (err) {
      error = String(err);
    }
  }

  async function confirmDelete() {
    if (!pendingDelete) return;
    deleting = true;
    error = '';
    try {
      await deleteConnection(pendingDelete.id);
      connections = await loadConnections();
      const next = connections[0] ?? null;
      if (next) {
        await selectConnection(next);
      } else {
        selectedConnection = null;
        overview = null;
        topics = [];
        selectedTopic = null;
        messages = [];
        selectedMessage = null;
      }
      showDeleteModal = false;
      pendingDelete = null;
    } catch (err) {
      error = String(err);
    } finally {
      deleting = false;
    }
  }

  function closeDeleteModal() {
    if (!deleting) {
      showDeleteModal = false;
      pendingDelete = null;
    }
  }

  function openConnectionModal() {
    showConnectionModal = true;
  }

  function closeConnectionModal() {
    if (!savingConnection) {
      showConnectionModal = false;
    }
  }

  function openMessagePreview(message: MessageRecord) {
    selectedMessage = message;
    showMessagePreviewModal = true;
  }

  function closeMessagePreview() {
    showMessagePreviewModal = false;
  }

  function compactPreview(value: string, maxLength: number) {
    const normalized = value.replace(/\s+/g, ' ').trim();
    if (normalized.length <= maxLength) {
      return normalized;
    }
    return `${normalized.slice(0, maxLength)}...`;
  }
</script>

<svelte:head>
  <title>Kafka Pilot</title>
</svelte:head>

<div class="shell">
  <aside class="sidebar">
    <ConnectionList
      connections={connections}
      selectedId={selectedConnection?.id ?? ''}
      onCreate={openConnectionModal}
      onSelect={selectConnection}
      onDelete={requestDelete}
      onToggleReadOnly={toggleReadOnly}
    />

    <TopicTable
      topics={topics}
      selectedTopic={selectedTopic?.name ?? ''}
      query={topicQuery}
      loading={loadingTopics}
      onQueryChange={(value) => (topicQuery = value)}
      onSearch={submitTopicSearch}
      onSelect={selectTopic}
      page={topicPage}
      totalPages={topicTotalPages}
      total={topicTotal}
      onPrevPage={() => changeTopicPage(topicPage - 1)}
      onNextPage={() => changeTopicPage(topicPage + 1)}
    />
  </aside>

  <main class="workspace">
    <section class="hero">
      <div>
        <span class="eyebrow">集群概览</span>
        <h2>{overview?.clusterName ?? '请选择一个连接'}</h2>
        <p>按需加载元数据，分页浏览消息，并控制缓存大小，避免客户端占用过多内存。</p>
      </div>

      {#if selectedConnection}
        <div class="hero-actions">
          <span class="status-dot"></span>
          <span>{overview?.status ?? selectedConnection.status}</span>
          <span>{selectedConnection.security}</span>
          <span>{selectedConnection.readOnly ? '只读连接' : '可写连接'}</span>
        </div>
      {/if}
    </section>

    <section class="metrics">
      <MetricCard label="Broker 数" value={overview?.brokerCount ?? '-'} accent="sand" />
      <MetricCard label="Topic 数" value={overview?.topicCount ?? '-'} accent="teal" />
      <MetricCard label="消费组数" value={overview?.consumerGroupCount ?? '-'} accent="coral" />
    </section>

    <section class="content-grid">
      <div class="stack">
        <div class="panel">
          <div class="panel-header">
            <span class="eyebrow">消息浏览</span>
            <strong>{selectedTopic?.name ?? '请选择一个 Topic'}</strong>
          </div>

          <div class="message-toolbar">
            <div class="message-toolbar-left">
              <input
                class="message-filter"
                bind:value={messageQuery}
                placeholder="关键词筛选（当前页）"
                disabled={!selectedTopic}
              />
              {#if selectedTopic}
                <label class="partition-picker">
                  <span>分区</span>
                  <select bind:value={selectedPartition} on:change={changeSelectedPartition} disabled={loadingMessages}>
                    {#each Array.from({ length: selectedTopic.partitions }, (_, index) => index) as partition}
                      <option value={partition}>{partition}</option>
                    {/each}
                  </select>
                </label>
              {/if}
              {#if selectedTopic}
                <span class="subtle-line">第 {messageBackStack.length + 1} 页</span>
              {/if}
            </div>
            <div class="message-toolbar-right">
              <button
                class="ghost-button"
                on:click={openProduceModal}
                disabled={!selectedTopic || !selectedConnection || selectedConnection.readOnly}
              >
                发送消息
              </button>
              <button
                class="ghost-button"
                on:click={prevMessagePage}
                disabled={!selectedTopic || loadingMessages || messageBackStack.length === 0}
              >
                上一页
              </button>
              <button
                class="ghost-button"
                on:click={nextMessagePage}
                disabled={!selectedTopic || loadingMessages || messageReachedTail || messages.length === 0}
              >
                下一页
              </button>
              <button on:click={() => browseTopic()} disabled={!selectedTopic || loadingMessages}>
                {loadingMessages ? '加载中...' : '重新加载'}
              </button>
            </div>
          </div>

          <div class="message-table-wrap">
            <table class="message-table">
              <thead>
                <tr>
                  <th class="col-offset">偏移量</th>
                  <th class="col-key">Key</th>
                  <th class="col-value">值预览</th>
                  <th class="col-time">
                    <button
                      class="sort-button"
                      on:click={() => (messageTimeOrder = messageTimeOrder === 'asc' ? 'desc' : 'asc')}
                    >
                      时间
                      <span class="sort-indicator">{messageTimeOrder === 'asc' ? '↑' : '↓'}</span>
                    </button>
                  </th>
                  <th class="col-actions">操作</th>
                </tr>
              </thead>
              <tbody>
                {#each sortedMessages as message}
                  <tr>
                    <td class="cell-offset">{message.offset}</td>
                    <td class="cell-key" title={message.keyPreview}>
                      {compactPreview(message.keyPreview, 24)}
                    </td>
                    <td class="cell-value" title={message.valuePreview}>
                      {compactPreview(message.valuePreview, 96)}
                    </td>
                    <td class="cell-time" title={message.timestamp}>
                      {formatTimestampLabel(message.timestamp)}
                    </td>
                    <td class="cell-actions">
                      <button class="ghost-button table-action" on:click={() => openMessagePreview(message)}>
                        预览
                      </button>
                    </td>
                  </tr>
                {/each}
              </tbody>
            </table>

            {#if selectedTopic && !loadingMessages && filteredMessages.length === 0}
              <div class="empty-state sidebar-empty">当前页没有匹配的消息。</div>
            {/if}
          </div>
        </div>
      </div>
    </section>

    {#if error}
      <div class="error-banner">{error}</div>
    {/if}
  </main>
</div>

{#if showConnectionModal}
  <!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_static_element_interactions -->
  <div class="modal-backdrop" on:click={closeConnectionModal}>
    <!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_static_element_interactions -->
    <div class="modal-shell" on:click|stopPropagation>
      <ConnectionForm loading={savingConnection} onSave={submitConnection} onCancel={closeConnectionModal} />
    </div>
  </div>
{/if}

{#if showMessagePreviewModal && selectedMessage}
  <!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_static_element_interactions -->
  <div class="modal-backdrop" on:click={closeMessagePreview}>
    <!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_static_element_interactions -->
    <div class="modal-shell preview-modal-shell" on:click|stopPropagation>
      <div class="panel preview-dialog">
        <div class="panel-header">
          <span class="eyebrow">消息预览</span>
          <strong>偏移量 {selectedMessage.offset}</strong>
        </div>

        <div class="preview-dialog-body">
          <div class="detail-grid preview-meta">
            <div>
              <div class="field-label">时间戳</div>
              <div>{formatTimestampLabel(selectedMessage.timestamp)}</div>
            </div>
            <div>
              <div class="field-label">分区</div>
              <div>{selectedMessage.partition}</div>
            </div>
            <div>
              <div class="field-label">大小</div>
              <div>{selectedMessage.sizeBytes} B</div>
            </div>
            <div>
              <div class="field-label">Key</div>
              <div>{selectedMessage.keyPreview}</div>
            </div>
            <div>
              <div class="field-label">消息头</div>
              {#if selectedMessage.headers.length > 0}
                <div class="preview-chips">
                  {#each selectedMessage.headers as header}
                    <span class="chip">{header.key}: {header.value}</span>
                  {/each}
                </div>
              {:else}
                <div class="empty-state">暂无消息头</div>
              {/if}
            </div>
          </div>

          <div class="payload-block preview-payload">
            <div class="field-label">消息体预览</div>
            <pre>{selectedMessage.valuePreview}</pre>
          </div>
        </div>

        <div class="form-actions preview-dialog-actions">
          <button class="ghost-button" on:click={closeMessagePreview}>关闭</button>
        </div>
      </div>
    </div>
  </div>
{/if}

{#if showDeleteModal && pendingDelete}
  <!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_static_element_interactions -->
  <div class="modal-backdrop" on:click={closeDeleteModal}>
    <!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_static_element_interactions -->
    <div class="modal-shell" on:click|stopPropagation>
      <div class="panel delete-dialog">
        <div class="panel-header">
          <span class="eyebrow">删除连接</span>
          <strong>确认删除</strong>
        </div>
        <div class="form-body">
          <div class="subtle-line">将删除连接 “{pendingDelete.name}”。此操作不可恢复。</div>
        </div>
        <div class="form-actions">
          <button class="ghost-button" on:click={closeDeleteModal} disabled={deleting}>取消</button>
          <button class="danger-button" on:click={confirmDelete} disabled={deleting}>
            {deleting ? '删除中...' : '删除'}
          </button>
        </div>
      </div>
    </div>
  </div>
{/if}

{#if showProduceModal && selectedTopic}
  <!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_static_element_interactions -->
  <div class="modal-backdrop" on:click={closeProduceModal}>
    <!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_static_element_interactions -->
    <div class="modal-shell preview-modal-shell" on:click|stopPropagation>
      <div class="panel preview-dialog">
        <div class="panel-header">
          <span class="eyebrow">发送消息</span>
          <strong>发送到 {selectedTopic.name} / 分区 {selectedPartition}</strong>
        </div>

        <div class="preview-dialog-body">
          {#if selectedConnection?.readOnly}
            <div class="test-banner err">该连接为只读，无法发送消息。</div>
          {/if}

          <div class="producer-field">
            <label for={produceKeyFieldId}>Key</label>
            <input id={produceKeyFieldId} bind:value={produceKey} placeholder="可选" />
          </div>

          <div class="producer-field">
            <label for={produceValueFieldId}>消息体</label>
            <textarea id={produceValueFieldId} bind:value={produceValue} rows="9"></textarea>
          </div>

          {#if produceResult}
            <div class="test-banner ok">
              已发送到分区 {produceResult.partition}，偏移量 {produceResult.offset}
            </div>
          {/if}
        </div>

        <div class="form-actions preview-dialog-actions">
          <button class="ghost-button" on:click={closeProduceModal} disabled={sendingMessage}>关闭</button>
          <button
            on:click={sendMessage}
            disabled={!selectedTopic || !selectedConnection || selectedConnection.readOnly || sendingMessage}
          >
            {sendingMessage ? '发送中...' : '发送'}
          </button>
        </div>
      </div>
    </div>
  </div>
{/if}
