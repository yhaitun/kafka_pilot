export interface ConnectionProfile {
  id: string;
  name: string;
  bootstrapServers: string;
  security: string;
  readOnly: boolean;
  status: string;
}

export interface ConnectionUpsertRequest {
  id?: string;
  name: string;
  bootstrapServers: string;
  securityProtocol: string;
  saslMechanism?: string;
  saslUsername?: string;
  saslPassword?: string;
  sslCaLocation?: string;
  readOnly: boolean;
}

export interface ClusterOverview {
  connectionId: string;
  clusterName: string;
  brokerCount: number;
  topicCount: number;
  consumerGroupCount: number;
  status: string;
}

export interface TopicSummary {
  name: string;
  partitions: number;
  replicas: number;
  retention: string;
  mode: string;
}

export interface TopicListResponse {
  items: TopicSummary[];
  page: number;
  pageSize: number;
  total: number;
  totalPages: number;
}

export interface BrowseRequest {
  connectionId: string;
  topic: string;
  partition: number;
  mode: string;
  cursor?: number;
  limit?: number;
}

export interface HeaderItem {
  key: string;
  value: string;
}

export interface MessageRecord {
  offset: number;
  partition: number;
  timestamp: string;
  keyPreview: string;
  valuePreview: string;
  headers: HeaderItem[];
  sizeBytes: number;
}

export interface BrowseResponse {
  requestId: string;
  topic: string;
  partition: number;
  records: MessageRecord[];
  nextCursor: number;
  reachedTail: boolean;
}

export interface ProduceRequest {
  connectionId: string;
  topic: string;
  key?: string;
  value: string;
  partition?: number;
}

export interface ProduceResult {
  topic: string;
  partition: number;
  offset: number;
  status: string;
}

export interface TestConnectionResult {
  brokerCount: number;
  topicCount: number;
  status: string;
}
