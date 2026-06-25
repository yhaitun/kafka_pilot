use crate::{
    dto::{
        BrowseRequest, BrowseResponse, ClusterOverview, ConnectionProfile, ConnectionUpsertRequest,
        HeaderItem, MessageRecord, ProduceRequest, ProduceResult, TestConnectionResult,
        TopicListResponse, TopicSummary,
    },
    kafka::{KafkaSessionManager, StoredConnection},
    storage::ConnectionRepository,
};
use rdkafka::{
    consumer::{BaseConsumer, Consumer},
    error::KafkaError,
    message::{Headers, Message, Timestamp},
    producer::FutureRecord,
    topic_partition_list::{Offset, TopicPartitionList},
    util::Timeout,
};
use std::{
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

#[derive(Clone)]
pub struct ClusterService {
    store: Arc<ConnectionRepository>,
    sessions: Arc<KafkaSessionManager>,
}

impl ClusterService {
    pub fn new(app_config_dir: PathBuf) -> Result<Self, String> {
        Ok(Self {
            store: Arc::new(ConnectionRepository::new(app_config_dir)?),
            sessions: Arc::new(KafkaSessionManager::default()),
        })
    }

    pub fn list_connections(&self) -> Vec<ConnectionProfile> {
        self.store.list_profiles().unwrap_or_default()
    }

    pub fn save_connection(
        &self,
        request: ConnectionUpsertRequest,
    ) -> Result<ConnectionProfile, String> {
        let connection = StoredConnection::from_request(request)?;
        self.sessions.invalidate(&connection.id);
        self.store.upsert(&connection)
    }

    pub fn delete_connection(&self, connection_id: &str) -> Result<(), String> {
        self.sessions.invalidate(connection_id);
        self.store.delete(connection_id)
    }

    pub fn set_connection_read_only(
        &self,
        connection_id: &str,
        read_only: bool,
    ) -> Result<ConnectionProfile, String> {
        self.sessions.invalidate(connection_id);
        self.store.set_read_only(connection_id, read_only)
    }

    pub fn test_connection(
        &self,
        request: ConnectionUpsertRequest,
    ) -> Result<TestConnectionResult, String> {
        let bootstrap_servers = request.bootstrap_servers.trim();
        if bootstrap_servers.is_empty() {
            return Err("接入地址不能为空".into());
        }

        let security_protocol = request.security_protocol.trim().to_uppercase();
        if !matches!(
            security_protocol.as_str(),
            "PLAINTEXT" | "SSL" | "SASL_PLAINTEXT" | "SASL_SSL"
        ) {
            return Err("不支持的安全协议".into());
        }

        // Name is optional for test. Use a stable placeholder to avoid failing validation.
        let connection = StoredConnection {
            id: "test".into(),
            name: if request.name.trim().is_empty() {
                "测试连接".into()
            } else {
                request.name.trim().to_string()
            },
            bootstrap_servers: bootstrap_servers.to_string(),
            security_protocol,
            sasl_mechanism: request
                .sasl_mechanism
                .as_ref()
                .map(|value| value.trim().to_uppercase())
                .filter(|value| !value.is_empty()),
            sasl_username: request
                .sasl_username
                .as_ref()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty()),
            sasl_password: request
                .sasl_password
                .as_ref()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty()),
            ssl_ca_location: request
                .ssl_ca_location
                .as_ref()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty()),
            read_only: request.read_only,
        };

        let consumer = connection
            .build_client_config("kafka-desktop-test")
            .set("group.id", "kafka-desktop-test")
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("enable.partition.eof", "true")
            .create::<BaseConsumer>()
            .map_err(|error| format!("创建连接失败: {error}"))?;

        let metadata = consumer
            .fetch_metadata(None, Duration::from_secs(3))
            .map_err(|error| format!("连接测试失败: {error}"))?;

        let topic_count = metadata
            .topics()
            .iter()
            .filter(|topic| !topic.name().starts_with("__"))
            .count() as u32;

        Ok(TestConnectionResult {
            broker_count: metadata.brokers().len() as u32,
            topic_count,
            status: "测试通过".into(),
        })
    }

    pub fn cluster_overview(&self, connection_id: &str) -> Result<ClusterOverview, String> {
        let connection = self.store.get_connection(connection_id)?;
        let session = self.sessions.get_or_create(&connection)?;
        let consumer = session
            .consumer
            .lock()
            .map_err(|_| "Consumer lock poisoned".to_string())?;
        let metadata = consumer
            .fetch_metadata(None, Duration::from_secs(3))
            .map_err(|error| format!("Metadata request failed: {error}"))?;
        let groups = consumer
            .fetch_group_list(None, Duration::from_secs(3))
            .map_err(|error| format!("Consumer group request failed: {error}"))?;

        Ok(ClusterOverview {
            connection_id: connection.id.clone(),
            cluster_name: connection.name.clone(),
            broker_count: metadata.brokers().len() as u32,
            topic_count: metadata
                .topics()
                .iter()
                .filter(|topic| !topic.name().starts_with("__"))
                .count() as u32,
            consumer_group_count: groups.groups().len() as u32,
            status: "已连接".into(),
        })
    }

    pub fn list_topics(
        &self,
        connection_id: &str,
        query: Option<&str>,
        page: Option<u32>,
        page_size: Option<u32>,
    ) -> Result<TopicListResponse, String> {
        let connection = self.store.get_connection(connection_id)?;
        let session = self.sessions.get_or_create(&connection)?;
        let consumer = session
            .consumer
            .lock()
            .map_err(|_| "Consumer lock poisoned".to_string())?;
        let metadata = consumer
            .fetch_metadata(None, Duration::from_secs(3))
            .map_err(|error| format!("Metadata request failed: {error}"))?;
        let query = query
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| value.to_lowercase());

        let mut topics = metadata
            .topics()
            .iter()
            .filter(|topic| !topic.name().starts_with("__"))
            .filter(|topic| {
                query
                    .as_ref()
                    .map(|needle| topic.name().to_lowercase().contains(needle))
                    .unwrap_or(true)
            })
            .map(|topic| {
                let max_replica_count = topic
                    .partitions()
                    .iter()
                    .map(|partition| partition.replicas().len())
                    .max()
                    .unwrap_or(0);

                TopicSummary {
                    name: topic.name().to_string(),
                    partitions: topic.partitions().len() as u32,
                    replicas: max_replica_count as u32,
                    retention: "未知".into(),
                    mode: "仅元数据".into(),
                }
            })
            .collect::<Vec<_>>();

        topics.sort_by(|left, right| left.name.cmp(&right.name));

        let page_size = page_size.unwrap_or(12).clamp(5, 100);
        let total = topics.len() as u32;
        let total_pages = total.max(1).div_ceil(page_size);
        let page = page.unwrap_or(1).clamp(1, total_pages);
        let start = ((page - 1) * page_size) as usize;
        let end = (start + page_size as usize).min(topics.len());
        let items = if start < topics.len() {
            topics[start..end].to_vec()
        } else {
            Vec::new()
        };

        Ok(TopicListResponse {
            items,
            page,
            page_size,
            total,
            total_pages,
        })
    }

    pub fn browse_messages(&self, request: &BrowseRequest) -> Result<BrowseResponse, String> {
        let connection = self.store.get_connection(&request.connection_id)?;
        let session = self.sessions.get_or_create(&connection)?;
        let topic = request.topic.clone();
        let partition = request.partition as i32;
        let limit = request.limit.unwrap_or(50).min(200) as usize;
        let consumer = session
            .consumer
            .lock()
            .map_err(|_| "Consumer lock poisoned".to_string())?;
        let start_offset = resolve_start_offset(&consumer, request)?;

        let mut assignment = TopicPartitionList::new();
        assignment
            .add_partition_offset(&topic, partition, Offset::Offset(start_offset))
            .map_err(|error| format!("Failed to assign topic partition: {error}"))?;

        consumer
            .assign(&assignment)
            .map_err(|error| format!("Failed to assign consumer: {error}"))?;

        let mut records = Vec::with_capacity(limit);
        let deadline = std::time::Instant::now() + Duration::from_secs(3);

        while records.len() < limit && std::time::Instant::now() < deadline {
            match consumer.poll(Duration::from_millis(250)) {
                Some(Ok(message)) => {
                    records.push(MessageRecord {
                        offset: message.offset(),
                        partition: message.partition() as u32,
                        timestamp: format_timestamp(message.timestamp()),
                        key_preview: bytes_preview(message.key()),
                        value_preview: bytes_preview(message.payload()),
                        headers: message.headers().map(extract_headers).unwrap_or_default(),
                        size_bytes: message.payload().map(|payload| payload.len()).unwrap_or(0)
                            as u32,
                    });
                }
                Some(Err(KafkaError::PartitionEOF(_))) => break,
                Some(Err(error)) => {
                    let _ = consumer.unassign();
                    return Err(format!("Message read failed: {error}"));
                }
                None => {
                    if !records.is_empty() {
                        break;
                    }
                }
            }
        }

        consumer
            .unassign()
            .map_err(|error| format!("Failed to clear assignment: {error}"))?;

        let next_cursor = records
            .last()
            .map(|record| record.offset + 1)
            .unwrap_or(start_offset);

        Ok(BrowseResponse {
            request_id: format!("{topic}:{}:{start_offset}", request.partition),
            topic,
            partition: request.partition,
            records,
            next_cursor,
            reached_tail: next_cursor == start_offset,
        })
    }

    pub async fn produce_message(&self, request: ProduceRequest) -> Result<ProduceResult, String> {
        let connection = self.store.get_connection(&request.connection_id)?;
        let session = self.sessions.get_or_create(&connection)?;

        let mut record = FutureRecord::to(&request.topic).payload(&request.value);
        if let Some(key) = &request.key {
            record = record.key(key);
        }
        if let Some(partition) = request.partition {
            record = record.partition(partition as i32);
        }

        let delivery = session
            .producer
            .send(record, Timeout::After(Duration::from_secs(2)))
            .await
            .map_err(|(error, _)| format!("Produce failed: {error}"))?;

        Ok(ProduceResult {
            topic: request.topic,
            partition: delivery.partition as u32,
            offset: delivery.offset,
            status: "已接受".into(),
        })
    }
}

fn resolve_start_offset(consumer: &BaseConsumer, request: &BrowseRequest) -> Result<i64, String> {
    let partition = request.partition as i32;
    let limit = request.limit.unwrap_or(50) as i64;

    match request.mode.as_str() {
        "timestamp" => {
            let timestamp = request
                .cursor
                .ok_or_else(|| "Timestamp browse requires cursor milliseconds".to_string())?;
            let mut query = TopicPartitionList::new();
            query
                .add_partition_offset(&request.topic, partition, Offset::Offset(timestamp))
                .map_err(|error| format!("Invalid timestamp request: {error}"))?;
            let resolved = consumer
                .offsets_for_times(query, Duration::from_secs(3))
                .map_err(|error| format!("Timestamp offset lookup failed: {error}"))?;
            let offset = resolved
                .find_partition(&request.topic, partition)
                .and_then(|elem| elem.offset().to_raw())
                .unwrap_or(0);
            Ok(offset.max(0))
        }
        "continue" | "offset" => Ok(request.cursor.unwrap_or(0).max(0)),
        _ => {
            let (low, high) = consumer
                .fetch_watermarks(&request.topic, partition, Duration::from_secs(3))
                .map_err(|error| format!("Watermark request failed: {error}"))?;
            Ok((high - limit).max(low).max(0))
        }
    }
}

fn extract_headers(headers: &impl Headers) -> Vec<HeaderItem> {
    (0..headers.count())
        .filter_map(|index| headers.try_get(index))
        .map(|header| HeaderItem {
            key: header.key.to_string(),
            value: bytes_preview(header.value),
        })
        .collect()
}

fn bytes_preview(bytes: Option<&[u8]>) -> String {
    match bytes {
        Some(payload) if payload.is_empty() => "<empty>".into(),
        Some(payload) => String::from_utf8_lossy(payload).chars().take(512).collect(),
        None => "<null>".into(),
    }
}

fn format_timestamp(timestamp: Timestamp) -> String {
    match timestamp {
        Timestamp::NotAvailable => "not-available".into(),
        Timestamp::CreateTime(value) => format!("{value} create-time"),
        Timestamp::LogAppendTime(value) => format!("{value} log-append-time"),
    }
}
