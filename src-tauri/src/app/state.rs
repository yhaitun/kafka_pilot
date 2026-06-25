use std::path::PathBuf;

use crate::services::ClusterService;

pub struct AppState {
    pub cluster_service: ClusterService,
}

impl AppState {
    pub fn new(app_config_dir: PathBuf) -> Result<Self, String> {
        Ok(Self {
            cluster_service: ClusterService::new(app_config_dir)?,
        })
    }
}
