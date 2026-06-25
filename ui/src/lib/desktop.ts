import type {
  BrowseRequest,
  BrowseResponse,
  ClusterOverview,
  ConnectionProfile,
  ConnectionUpsertRequest,
  ProduceRequest,
  ProduceResult,
  TestConnectionResult,
  TopicListResponse,
  TopicSummary
} from './types';

function isDesktopRuntime(): boolean {
  return typeof window !== 'undefined' && typeof window.__TAURI_INTERNALS__ !== 'undefined';
}

function requireDesktopRuntime(): never {
  throw new Error('请在 Tauri 桌面模式下使用真实 Kafka 功能。');
}

async function invokeDesktop<T>(command: string, args: Record<string, unknown>): Promise<T> {
  const { invoke } = await import('@tauri-apps/api/core');
  return invoke<T>(command, args);
}

export async function loadConnections(): Promise<ConnectionProfile[]> {
  if (!isDesktopRuntime()) return [];
  return invokeDesktop<ConnectionProfile[]>('list_connections', {});
}

export async function saveConnection(request: ConnectionUpsertRequest): Promise<ConnectionProfile> {
  if (!isDesktopRuntime()) return requireDesktopRuntime();
  return invokeDesktop<ConnectionProfile>('save_connection', { request });
}

export async function deleteConnection(connectionId: string): Promise<void> {
  if (!isDesktopRuntime()) return requireDesktopRuntime();
  await invokeDesktop<void>('delete_connection', { connectionId });
}

export async function setConnectionReadOnly(
  connectionId: string,
  readOnly: boolean
): Promise<ConnectionProfile> {
  if (!isDesktopRuntime()) return requireDesktopRuntime();
  return invokeDesktop<ConnectionProfile>('set_connection_read_only', { connectionId, readOnly });
}

export async function testConnection(
  request: ConnectionUpsertRequest
): Promise<TestConnectionResult> {
  if (!isDesktopRuntime()) return requireDesktopRuntime();
  return invokeDesktop<TestConnectionResult>('test_connection', { request });
}

export async function loadOverview(connectionId: string): Promise<ClusterOverview> {
  if (!isDesktopRuntime()) return requireDesktopRuntime();
  return invokeDesktop<ClusterOverview>('get_cluster_overview', { connectionId });
}

export async function loadTopics(
  connectionId: string,
  query: string,
  page: number,
  pageSize: number
): Promise<TopicListResponse> {
  if (!isDesktopRuntime()) return requireDesktopRuntime();
  return invokeDesktop<TopicListResponse>('list_topics', {
    connectionId,
    query: query.trim() ? query : null,
    page,
    pageSize
  });
}

export async function loadMessages(request: BrowseRequest): Promise<BrowseResponse> {
  if (!isDesktopRuntime()) return requireDesktopRuntime();
  return invokeDesktop<BrowseResponse>('browse_messages', { request });
}

export async function produceMessage(request: ProduceRequest): Promise<ProduceResult> {
  if (!isDesktopRuntime()) return requireDesktopRuntime();
  return invokeDesktop<ProduceResult>('produce_message', { request });
}
