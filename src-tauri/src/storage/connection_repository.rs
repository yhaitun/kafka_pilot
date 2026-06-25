use crate::{dto::ConnectionProfile, kafka::StoredConnection};
use keyring::{Entry, Error as KeyringError};
use rusqlite::{params, Connection, OptionalExtension};
use std::{
    fs,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

const KEYCHAIN_SERVICE_NAME: &str = "com.matrixy.kafka-desktop.connections";

pub struct ConnectionRepository {
    db_path: PathBuf,
}

impl ConnectionRepository {
    pub fn new(app_config_dir: PathBuf) -> Result<Self, String> {
        fs::create_dir_all(&app_config_dir)
            .map_err(|error| format!("Failed to create app config dir: {error}"))?;

        let db_path = app_config_dir.join("connections.sqlite3");
        let repository = Self { db_path };
        repository.init_schema()?;
        Ok(repository)
    }

    pub fn list_profiles(&self) -> Result<Vec<ConnectionProfile>, String> {
        let connection = self.open()?;
        let mut statement = connection
            .prepare(
                r#"
                SELECT
                    id,
                    name,
                    bootstrap_servers,
                    security_protocol,
                    sasl_mechanism,
                    read_only
                FROM kafka_connections
                ORDER BY name COLLATE NOCASE ASC
                "#,
            )
            .map_err(|error| format!("Failed to prepare connection list query: {error}"))?;

        let rows = statement
            .query_map([], |row| {
                let protocol: String = row.get(3)?;
                let mechanism: Option<String> = row.get(4)?;

                Ok(ConnectionProfile {
                    id: row.get(0)?,
                    name: row.get(1)?,
                    bootstrap_servers: row.get(2)?,
                    security: format_security_label(&protocol, mechanism.as_deref()),
                    read_only: row.get::<_, i64>(5)? != 0,
                    status: "已配置".into(),
                })
            })
            .map_err(|error| format!("Failed to query connections: {error}"))?;

        rows.collect::<Result<Vec<_>, _>>()
            .map_err(|error| format!("Failed to map connection rows: {error}"))
    }

    pub fn get_connection(&self, connection_id: &str) -> Result<StoredConnection, String> {
        let connection = self.open()?;
        let mut statement = connection
            .prepare(
                r#"
                SELECT
                    id,
                    name,
                    bootstrap_servers,
                    security_protocol,
                    sasl_mechanism,
                    sasl_username,
                    ssl_ca_location,
                    read_only
                FROM kafka_connections
                WHERE id = ?1
                "#,
            )
            .map_err(|error| format!("Failed to prepare connection load query: {error}"))?;

        let mut stored = statement
            .query_row([connection_id], |row| {
                Ok(StoredConnection {
                    id: row.get(0)?,
                    name: row.get(1)?,
                    bootstrap_servers: row.get(2)?,
                    security_protocol: row.get(3)?,
                    sasl_mechanism: row.get(4)?,
                    sasl_username: row.get(5)?,
                    sasl_password: None,
                    ssl_ca_location: row.get(6)?,
                    read_only: row.get::<_, i64>(7)? != 0,
                })
            })
            .optional()
            .map_err(|error| format!("Failed to query connection: {error}"))?
            .ok_or_else(|| format!("Unknown connection: {connection_id}"))?;

        stored.sasl_password = self.load_password(connection_id)?;
        Ok(stored)
    }

    pub fn upsert(&self, connection: &StoredConnection) -> Result<ConnectionProfile, String> {
        let sqlite = self.open()?;
        self.ensure_unique_bootstrap_servers(&sqlite, connection)?;
        let now = current_epoch_millis() as i64;
        sqlite
            .execute(
                r#"
                INSERT INTO kafka_connections (
                    id,
                    name,
                    bootstrap_servers,
                    security_protocol,
                    sasl_mechanism,
                    sasl_username,
                    ssl_ca_location,
                    read_only,
                    created_at,
                    updated_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?9)
                ON CONFLICT(id) DO UPDATE SET
                    name = excluded.name,
                    bootstrap_servers = excluded.bootstrap_servers,
                    security_protocol = excluded.security_protocol,
                    sasl_mechanism = excluded.sasl_mechanism,
                    sasl_username = excluded.sasl_username,
                    ssl_ca_location = excluded.ssl_ca_location,
                    read_only = excluded.read_only,
                    updated_at = excluded.updated_at
                "#,
                params![
                    connection.id,
                    connection.name,
                    connection.bootstrap_servers,
                    connection.security_protocol,
                    connection.sasl_mechanism,
                    connection.sasl_username,
                    connection.ssl_ca_location,
                    if connection.read_only { 1 } else { 0 },
                    now,
                ],
            )
            .map_err(|error| format!("Failed to persist connection: {error}"))?;

        self.sync_password(connection)?;
        Ok(connection.summary("已配置"))
    }

    pub fn delete(&self, connection_id: &str) -> Result<(), String> {
        let sqlite = self.open()?;
        let changed = sqlite
            .execute(
                r#"
                DELETE FROM kafka_connections
                WHERE id = ?1
                "#,
                [connection_id],
            )
            .map_err(|error| format!("Failed to delete connection: {error}"))?;

        if changed == 0 {
            return Err(format!("Unknown connection: {connection_id}"));
        }

        let entry = self.entry(connection_id)?;
        self.delete_password_if_exists(&entry)?;
        Ok(())
    }

    pub fn set_read_only(&self, connection_id: &str, read_only: bool) -> Result<ConnectionProfile, String> {
        let sqlite = self.open()?;
        let now = current_epoch_millis() as i64;
        let changed = sqlite
            .execute(
                r#"
                UPDATE kafka_connections
                SET read_only = ?2, updated_at = ?3
                WHERE id = ?1
                "#,
                params![connection_id, if read_only { 1 } else { 0 }, now],
            )
            .map_err(|error| format!("Failed to update connection: {error}"))?;

        if changed == 0 {
            return Err(format!("Unknown connection: {connection_id}"));
        }

        self.get_profile(connection_id)
    }

    fn get_profile(&self, connection_id: &str) -> Result<ConnectionProfile, String> {
        let connection = self.open()?;
        let mut statement = connection
            .prepare(
                r#"
                SELECT
                    id,
                    name,
                    bootstrap_servers,
                    security_protocol,
                    sasl_mechanism,
                    read_only
                FROM kafka_connections
                WHERE id = ?1
                "#,
            )
            .map_err(|error| format!("Failed to prepare profile query: {error}"))?;

        statement
            .query_row([connection_id], |row| {
                let protocol: String = row.get(3)?;
                let mechanism: Option<String> = row.get(4)?;
                Ok(ConnectionProfile {
                    id: row.get(0)?,
                    name: row.get(1)?,
                    bootstrap_servers: row.get(2)?,
                    security: format_security_label(&protocol, mechanism.as_deref()),
                    read_only: row.get::<_, i64>(5)? != 0,
                    status: "已配置".into(),
                })
            })
            .map_err(|error| format!("Failed to load profile: {error}"))
    }

    fn init_schema(&self) -> Result<(), String> {
        let sqlite = self.open()?;
        sqlite
            .execute_batch(
                r#"
                PRAGMA journal_mode = WAL;
                CREATE TABLE IF NOT EXISTS kafka_connections (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    bootstrap_servers TEXT NOT NULL,
                    security_protocol TEXT NOT NULL,
                    sasl_mechanism TEXT,
                    sasl_username TEXT,
                    ssl_ca_location TEXT,
                    read_only INTEGER NOT NULL DEFAULT 1,
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL
                );
                "#,
            )
            .map_err(|error| format!("Failed to initialize SQLite schema: {error}"))
    }

    fn ensure_unique_bootstrap_servers(
        &self,
        sqlite: &Connection,
        connection: &StoredConnection,
    ) -> Result<(), String> {
        let mut statement = sqlite
            .prepare(
                r#"
                SELECT id, name, bootstrap_servers
                FROM kafka_connections
                WHERE id != ?1
                "#,
            )
            .map_err(|error| format!("Failed to prepare uniqueness query: {error}"))?;

        let current = normalize_bootstrap_servers(&connection.bootstrap_servers);
        let mut rows = statement
            .query([connection.id.as_str()])
            .map_err(|error| format!("Failed to execute uniqueness query: {error}"))?;

        while let Some(row) = rows
            .next()
            .map_err(|error| format!("Failed to iterate uniqueness query: {error}"))?
        {
            let other_id: String = row.get(0).map_err(|error| error.to_string())?;
            let other_name: String = row.get(1).map_err(|error| error.to_string())?;
            let other_bootstrap: String = row.get(2).map_err(|error| error.to_string())?;

            if normalize_bootstrap_servers(&other_bootstrap) == current {
                return Err(format!(
                    "接入地址已存在（{other_name} / {other_id}）"
                ));
            }
        }

        Ok(())
    }

    fn sync_password(&self, connection: &StoredConnection) -> Result<(), String> {
        let entry = self.entry(&connection.id)?;
        if connection.security_protocol.starts_with("SASL") {
            if let Some(password) = &connection.sasl_password {
                entry
                    .set_password(password)
                    .map_err(|error| format!("Failed to store password in Keychain: {error}"))?;
            }
        } else {
            self.delete_password_if_exists(&entry)?;
        }

        Ok(())
    }

    fn load_password(&self, connection_id: &str) -> Result<Option<String>, String> {
        let entry = self.entry(connection_id)?;
        match entry.get_password() {
            Ok(password) => Ok(Some(password)),
            Err(KeyringError::NoEntry) => Ok(None),
            Err(error) => Err(format!("Failed to read password from Keychain: {error}")),
        }
    }

    fn delete_password_if_exists(&self, entry: &Entry) -> Result<(), String> {
        match entry.delete_credential() {
            Ok(()) | Err(KeyringError::NoEntry) => Ok(()),
            Err(error) => Err(format!("Failed to delete password from Keychain: {error}")),
        }
    }

    fn entry(&self, connection_id: &str) -> Result<Entry, String> {
        Entry::new(KEYCHAIN_SERVICE_NAME, connection_id)
            .map_err(|error| format!("Failed to create Keychain entry handle: {error}"))
    }

    fn open(&self) -> Result<Connection, String> {
        Connection::open(&self.db_path).map_err(|error| {
            format!(
                "Failed to open SQLite database {}: {error}",
                display_path(&self.db_path)
            )
        })
    }
}

fn normalize_bootstrap_servers(value: &str) -> String {
    value
        .split(',')
        .map(|part| part.trim().to_lowercase())
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(",")
}

fn format_security_label(protocol: &str, mechanism: Option<&str>) -> String {
    match mechanism {
        Some(mechanism) if !mechanism.is_empty() => format!("{mechanism} + {protocol}"),
        _ => protocol.to_string(),
    }
}

fn current_epoch_millis() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_millis())
        .unwrap_or(0)
}

fn display_path(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}
