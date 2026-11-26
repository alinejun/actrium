pub mod generated;
mod model;
mod service;
mod upstream;
mod web;

use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use actr_framework::{Bytes, Context, MessageDispatcher, Workload};
use actr_protocol::{ActorResult, ActrError, ReplyMode, RpcEnvelope};
use async_trait::async_trait;
use serde::Deserialize;

use crate::generated::{actr_dispatch::ActrWorkload, actr_handler::ActrHandler};
use crate::model::{MockModel, ResponseModel};
use crate::service::ResponsesService;
use crate::upstream::UpstreamModel;

type ServiceWorkload = ActrWorkload<ActrHandler<ResponsesService>>;
type ServiceDispatcher = <ServiceWorkload as Workload>::Dispatcher;

enum Source {
    Mock,
    Linked(PathBuf),
    #[cfg(feature = "cdylib")]
    Package,
}

/// Responses workload for the linked binary and the native workload package.
pub struct ResponsesWorkload {
    source: Source,
    inner: OnceLock<ServiceWorkload>,
}

impl ResponsesWorkload {
    /// Read model settings from the service configuration when Actr starts the workload.
    pub fn linked(config: impl Into<PathBuf>) -> Self {
        Self {
            source: Source::Linked(config.into()),
            inner: OnceLock::new(),
        }
    }

    /// Use the deterministic in-process model for protocol verification.
    pub fn mock() -> Self {
        Self {
            source: Source::Mock,
            inner: OnceLock::new(),
        }
    }

    #[cfg(feature = "cdylib")]
    fn packaged() -> Self {
        Self {
            source: Source::Package,
            inner: OnceLock::new(),
        }
    }
}

#[derive(Deserialize)]
struct Config {
    model: ModelConfig,
}

#[derive(Deserialize)]
struct ModelConfig {
    base_url: String,
    name: String,
    api_key_env: String,
    #[serde(default)]
    compact_threshold: Option<u64>,
}

fn from_file(path: &Path, packaged: bool) -> ActorResult<ResponsesService> {
    let text = std::fs::read_to_string(path).map_err(|error| {
        ActrError::InvalidArgument(format!(
            "could not read model config {}: {error}",
            path.display()
        ))
    })?;
    let settings: Config = toml::from_str(&text).map_err(|_| {
        ActrError::InvalidArgument(format!(
            "invalid [model] configuration in {}",
            path.display()
        ))
    })?;
    let model = settings.model;
    let key = std::env::var(&model.api_key_env).map_err(|_| {
        ActrError::InvalidArgument(format!(
            "cannot read model key environment variable {}",
            model.api_key_env
        ))
    })?;
    if key.trim().is_empty() {
        return Err(ActrError::InvalidArgument(format!(
            "{} is empty",
            model.api_key_env
        )));
    }
    let upstream = UpstreamModel::new(&model.base_url, model.name, key)?;
    Ok(ResponsesService::new(
        Arc::new(upstream),
        model.compact_threshold.unwrap_or(8_000),
        packaged,
    ))
}

#[async_trait]
impl Workload for ResponsesWorkload {
    type Dispatcher = ResponsesDispatcher;

    async fn on_start<C: Context>(&self, _ctx: &C) -> ActorResult<()> {
        let service = match &self.source {
            Source::Mock => {
                let model: Arc<dyn ResponseModel> = Arc::new(MockModel);
                ResponsesService::new(model, 256, false)
            }
            Source::Linked(path) => from_file(path, false)?,
            #[cfg(feature = "cdylib")]
            Source::Package => {
                let path = std::env::var_os("RESPONSES_CONFIG")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| PathBuf::from("actr.toml"));
                from_file(&path, true)?
            }
        };
        self.inner
            .set(ActrWorkload::new(ActrHandler::new(service)))
            .map_err(|_| ActrError::Internal("Responses workload already initialized".into()))
    }

    async fn on_stop<C: Context>(&self, _ctx: &C) -> ActorResult<()> {
        if let Some(inner) = self.inner.get() {
            inner.0.responses_service.cancel_all();
        }
        Ok(())
    }
}

pub struct ResponsesDispatcher;

#[async_trait]
impl MessageDispatcher for ResponsesDispatcher {
    type Workload = ResponsesWorkload;

    fn reply_mode_for_route(route: &str) -> ReplyMode {
        ServiceDispatcher::reply_mode_for_route(route)
    }

    async fn dispatch<C: Context>(
        workload: &ResponsesWorkload,
        envelope: RpcEnvelope,
        ctx: &C,
    ) -> ActorResult<Bytes> {
        let service = workload.inner.get().ok_or_else(|| {
            ActrError::Unavailable("Responses workload is not initialized".into())
        })?;
        ServiceDispatcher::dispatch(service, envelope, ctx).await
    }
}

#[cfg(feature = "cdylib")]
actr_framework::entry!(ResponsesWorkload, ResponsesWorkload::packaged());
