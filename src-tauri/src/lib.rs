mod app;
mod dto;
mod kafka;
mod services;
mod storage;

use app::state::AppState;
use dto::{
    BrowseRequest, BrowseResponse, ClusterOverview, ConnectionProfile, ConnectionUpsertRequest,
    ProduceRequest, ProduceResult, TestConnectionResult, TopicListResponse,
};
use tauri::{Manager, State};

#[tauri::command]
fn list_connections(state: State<'_, AppState>) -> Vec<ConnectionProfile> {
    state.cluster_service.list_connections()
}

#[tauri::command]
fn save_connection(
    state: State<'_, AppState>,
    request: ConnectionUpsertRequest,
) -> Result<ConnectionProfile, String> {
    state.cluster_service.save_connection(request)
}

#[tauri::command]
async fn set_connection_read_only(
    state: State<'_, AppState>,
    connection_id: String,
    read_only: bool,
) -> Result<ConnectionProfile, String> {
    let service = state.cluster_service.clone();
    tauri::async_runtime::spawn_blocking(move || {
        service.set_connection_read_only(&connection_id, read_only)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn delete_connection(
    state: State<'_, AppState>,
    connection_id: String,
) -> Result<(), String> {
    let service = state.cluster_service.clone();
    tauri::async_runtime::spawn_blocking(move || service.delete_connection(&connection_id))
        .await
        .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn test_connection(
    state: State<'_, AppState>,
    request: ConnectionUpsertRequest,
) -> Result<TestConnectionResult, String> {
    let service = state.cluster_service.clone();
    tauri::async_runtime::spawn_blocking(move || service.test_connection(request))
        .await
        .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn get_cluster_overview(
    state: State<'_, AppState>,
    connection_id: String,
) -> Result<ClusterOverview, String> {
    let service = state.cluster_service.clone();
    tauri::async_runtime::spawn_blocking(move || service.cluster_overview(&connection_id))
        .await
        .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn list_topics(
    state: State<'_, AppState>,
    connection_id: String,
    query: Option<String>,
    page: Option<u32>,
    page_size: Option<u32>,
) -> Result<TopicListResponse, String> {
    let service = state.cluster_service.clone();
    tauri::async_runtime::spawn_blocking(move || {
        service.list_topics(&connection_id, query.as_deref(), page, page_size)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn browse_messages(
    state: State<'_, AppState>,
    request: BrowseRequest,
) -> Result<BrowseResponse, String> {
    let service = state.cluster_service.clone();
    tauri::async_runtime::spawn_blocking(move || service.browse_messages(&request))
        .await
        .map_err(|error| error.to_string())?
}

#[tauri::command]
async fn produce_message(
    state: State<'_, AppState>,
    request: ProduceRequest,
) -> Result<ProduceResult, String> {
    state.cluster_service.produce_message(request).await
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .setup(|app| {
            let app_state = AppState::new(
                app.path()
                    .app_config_dir()
                    .map_err(|error| error.to_string())?,
            )?;
            app.manage(app_state);
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            list_connections,
            save_connection,
            set_connection_read_only,
            delete_connection,
            test_connection,
            get_cluster_overview,
            list_topics,
            browse_messages,
            produce_message
        ])
        .run(tauri::generate_context!())
        .expect("error while running Kafka Pilot");
}
