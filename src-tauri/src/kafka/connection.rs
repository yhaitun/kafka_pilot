use crate::dto::{ConnectionProfile, ConnectionUpsertRequest};
use rdkafka::config::ClientConfig;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone, Debug)]
pub struct StoredConnection {
    pub id: String,
    pub name: String,
    pub bootstrap_servers: String,
    pub security_protocol: String,
    pub sasl_mechanism: Option<String>,
    pub sasl_username: Option<String>,
    pub sasl_password: Option<String>,
    pub ssl_ca_location: Option<String>,
    pub read_only: bool,
}

impl StoredConnection {
    pub fn from_request(request: ConnectionUpsertRequest) -> Result<Self, String> {
        let name = request.name.trim();
        let bootstrap_servers = canonicalize_bootstrap_servers(&request.bootstrap_servers);
        let security_protocol = request.security_protocol.trim().to_uppercase();

        if name.is_empty() {
            return Err("Connection name must not be empty".into());
        }

        if bootstrap_servers.is_empty() {
            return Err("Bootstrap servers must not be empty".into());
        }

        if !matches!(
            security_protocol.as_str(),
            "PLAINTEXT" | "SSL" | "SASL_PLAINTEXT" | "SASL_SSL"
        ) {
            return Err("Unsupported security protocol".into());
        }

        Ok(Self {
            id: request.id.unwrap_or_else(generate_connection_id),
            name: name.to_string(),
            bootstrap_servers,
            security_protocol,
            sasl_mechanism: optional_trimmed_upper(request.sasl_mechanism),
            sasl_username: optional_trimmed(request.sasl_username),
            sasl_password: optional_trimmed(request.sasl_password),
            ssl_ca_location: optional_trimmed(request.ssl_ca_location),
            read_only: request.read_only,
        })
    }

    pub fn summary(&self, status: &str) -> ConnectionProfile {
        ConnectionProfile {
            id: self.id.clone(),
            name: self.name.clone(),
            bootstrap_servers: self.bootstrap_servers.clone(),
            security: self.security_label(),
            read_only: self.read_only,
            status: status.to_string(),
        }
    }

    pub fn build_client_config(&self, client_id: &str) -> ClientConfig {
        let mut config = ClientConfig::new();
        config
            .set("bootstrap.servers", &self.bootstrap_servers)
            .set("client.id", client_id)
            .set("socket.timeout.ms", "3000")
            .set("message.timeout.ms", "5000")
            .set("allow.auto.create.topics", "false")
            .set("security.protocol", &self.security_protocol);

        if let Some(mechanism) = &self.sasl_mechanism {
            config.set("sasl.mechanism", mechanism);
        }

        if let Some(username) = &self.sasl_username {
            config.set("sasl.username", username);
        }

        if let Some(password) = &self.sasl_password {
            config.set("sasl.password", password);
        }

        if let Some(path) = &self.ssl_ca_location {
            config.set("ssl.ca.location", path);
        }

        config
    }

    fn security_label(&self) -> String {
        match &self.sasl_mechanism {
            Some(mechanism) => format!("{mechanism} + {}", self.security_protocol),
            None => self.security_protocol.clone(),
        }
    }
}

fn optional_trimmed(value: Option<String>) -> Option<String> {
    value.and_then(|inner| {
        let trimmed = inner.trim().to_string();
        (!trimmed.is_empty()).then_some(trimmed)
    })
}

fn optional_trimmed_upper(value: Option<String>) -> Option<String> {
    optional_trimmed(value).map(|inner| inner.to_uppercase())
}

fn generate_connection_id() -> String {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_millis())
        .unwrap_or(0);

    format!("conn-{timestamp}")
}

fn canonicalize_bootstrap_servers(value: &str) -> String {
    // Normalize `host:port,host:port` input so uniqueness checks behave as users expect.
    value
        .split(',')
        .map(|part| part.trim())
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(",")
}
