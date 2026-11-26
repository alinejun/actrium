mod client;
mod interactive;
mod verify;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use actr_config::{ObservabilityConfig, PackageInfo, RuntimeConfig};
use actr_framework::{Bytes, Context, MessageDispatcher, Workload};
use actr_hyper::{
    ActrRef, Hyper, HyperConfig, Node, StaticTrust, WorkloadPackage, init_observability,
};
use actr_mock_loran::MockLoranServer;
use actr_protocol::{ActorResult, ActrError, ActrType, RpcEnvelope};
use actr_responses_demo::{ResponsesWorkload, generated};
use anyhow::{Context as _, Result, bail, ensure};
use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD};

use crate::client::ResponsesClient;

const REALM: &str = "responses-demo@example.com";
const SERVICE_NAME: &str = "ResponsesService";
const PUBLISHER: &str = "console-dev.askaway.chat";

enum Backend {
    Mock,
    Linked(PathBuf),
    Package(PathBuf),
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if let [mode, config] = args.as_slice()
        && mode == "--serve"
    {
        return serve_linked(Path::new(config)).await;
    }
    let (backend, interactive, serve_only) = match args.as_slice() {
        [] => (Backend::Mock, false, false),
        [mode] if mode == "--verify" => (Backend::Mock, false, false),
        [mode] if mode == "--interactive" => (Backend::Mock, true, false),
        [mode, config] if mode == "--verify-live" => (Backend::Linked(config.into()), false, false),
        [mode, bundle] if mode == "--verify-package" => {
            (Backend::Package(bundle.into()), false, false)
        }
        [mode, bundle] if mode == "--serve-package" => {
            (Backend::Package(bundle.into()), false, true)
        }
        [mode] if mode == "--help" => {
            println!(
                "Usage: actr-responses-demo [--verify | --interactive | --serve CONFIG | --verify-live CONFIG | --verify-package BUNDLE | --serve-package BUNDLE]"
            );
            return Ok(());
        }
        _ => bail!("invalid arguments; use --help"),
    };

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "error".into()),
        )
        .with_writer(std::io::stderr)
        .init();

    let mut loran = MockLoranServer::start_with_relay()
        .await
        .context("start local signaling and issuer")?;
    loran.add_realm(REALM).await;
    // Keep the demonstration on the loopback relay regardless of the host's
    // network interfaces. Discovery and registration still run over Actr.
    loran.pause_forwarding();
    let state_dir = tempfile::tempdir().context("create temporary actor state")?;
    let is_mock = matches!(backend, Backend::Mock);
    let service_dir = state_dir.path().join("service");
    let (service, service_type) = match backend {
        Backend::Package(bundle) => start_package(&loran, &service_dir, &bundle).await?,
        backend => {
            let service_type = actor_type(SERVICE_NAME);
            let workload = match backend {
                Backend::Mock => ResponsesWorkload::mock(),
                Backend::Linked(path) => ResponsesWorkload::linked(path),
                Backend::Package(_) => unreachable!(),
            };
            let node = start_actor(&loran, &service_dir, service_type.clone(), workload).await?;
            (node, service_type)
        }
    };

    if serve_only {
        println!(
            "Responses .actr service started. Signaling at {}",
            loran.url()
        );
        let result = tokio::signal::ctrl_c().await;
        service.shutdown();
        service.wait_for_shutdown().await;
        loran.shutdown().await;
        return Ok(result?);
    }

    let client = match start_actor(
        &loran,
        &state_dir.path().join("client"),
        actor_type("ResponsesDemoClient"),
        ClientWorkload,
    )
    .await
    {
        Ok(client) => client,
        Err(error) => {
            service.shutdown();
            service.wait_for_shutdown().await;
            return Err(error);
        }
    };

    let result = async {
        let peers = client.discover_route_candidates(&service_type, 1).await?;
        ensure!(
            peers == [service.actor_id()],
            "discovery did not return the Responses service"
        );
        let chat = ResponsesClient::new(client.clone(), service.actor_id());
        if interactive {
            interactive::run(&chat).await
        } else {
            if is_mock {
                verify::run(&chat).await?;
            } else {
                verify::run_live(&chat).await?;
            }
            ensure!(
                loran.relay_frame_count() > 0,
                "no Actr relay frames observed"
            );
            Ok(())
        }
    }
    .await;

    client.shutdown();
    service.shutdown();
    tokio::join!(client.wait_for_shutdown(), service.wait_for_shutdown());
    loran.shutdown().await;
    result
}

fn actor_type(name: &str) -> ActrType {
    ActrType {
        publisher: PUBLISHER.into(),
        name: name.into(),
        version: "1.0.0".into(),
    }
}

async fn serve_linked(config: &Path) -> Result<()> {
    let node =
        Node::from_config_with_package(config, package_info(actor_type(SERVICE_NAME))).await?;
    let _logs = init_observability(&node.runtime_config().observability)?;
    let issuer = node.runtime_config().issuer_endpoint.clone();
    let actor = node
        .link(ResponsesWorkload::linked(config.to_path_buf()))
        .await?
        .register(&issuer)
        .await?
        .start()
        .await?;
    println!("Responses linked service started.");
    let result = tokio::signal::ctrl_c().await;
    actor.shutdown();
    actor.wait_for_shutdown().await;
    Ok(result?)
}

async fn start_package(
    loran: &MockLoranServer,
    directory: &Path,
    bundle: &Path,
) -> Result<(ActrRef, ActrType)> {
    let public: serde_json::Value =
        serde_json::from_slice(&std::fs::read(bundle.join("public-key.json"))?)?;
    let key = public["public_key"]
        .as_str()
        .context("missing package verification key")?;
    let trust = StaticTrust::new(STANDARD.decode(key)?)?;
    let package = WorkloadPackage::from_path(bundle.join("responses-service.actr"))?;
    let service_type = package.manifest()?.actor_type();
    let config = local_config(loran, directory, service_type.clone())?;
    let issuer = config.issuer_endpoint.clone();
    std::fs::create_dir_all(directory)?;
    let hyper = Hyper::new(HyperConfig::new(directory, Arc::new(trust))).await?;
    let service = Node::from_hyper(hyper, config)
        .attach(&package)
        .await?
        .register(&issuer)
        .await?
        .start()
        .await?;
    Ok((service, service_type))
}

async fn start_actor<W: Workload>(
    loran: &MockLoranServer,
    directory: &Path,
    actr_type: ActrType,
    workload: W,
) -> Result<ActrRef> {
    std::fs::create_dir_all(directory)?;
    let config = local_config(loran, directory, actr_type)?;
    let issuer_endpoint = config.issuer_endpoint.clone();
    let hyper = Hyper::new(HyperConfig::new(
        directory,
        Arc::new(StaticTrust::dev_only()),
    ))
    .await
    .context("initialize local Actr runtime")?;
    Node::from_hyper(hyper, config)
        .link(workload)
        .await
        .context("link workload")?
        .register(&issuer_endpoint)
        .await
        .context("register local actor")?
        .start()
        .await
        .context("start actor")
}

fn package_info(actr_type: ActrType) -> PackageInfo {
    PackageInfo {
        name: actr_type.name.clone(),
        actr_type,
        description: None,
        authors: vec![],
        license: None,
    }
}

fn local_config(
    loran: &MockLoranServer,
    directory: &Path,
    actr_type: ActrType,
) -> Result<RuntimeConfig> {
    Ok(RuntimeConfig {
        package: package_info(actr_type),
        signaling_url: loran.url().parse()?,
        realm: REALM.into(),
        issuer_endpoint: format!("{}/issuer", loran.http_url()),
        realm_client_key: None,
        visible_in_discovery: true,
        acl: None,
        mailbox_path: None,
        scripts: Default::default(),
        webrtc: Default::default(),
        observability: ObservabilityConfig {
            filter_level: "error".into(),
            tracing_enabled: false,
            tracing_endpoint: String::new(),
            tracing_service_name: "actr-responses-demo".into(),
            logs_enabled: false,
            ca_cert_path: None,
        },
        config_dir: directory.to_path_buf(),
        trust: vec![],
        package_path: None,
        web: None,
        storage_root: None,
        wasi_data_dir: None,
        wasi_data_access: Default::default(),
        actrium: None,
    })
}

struct ClientWorkload;
struct ClientDispatcher;

#[async_trait]
impl Workload for ClientWorkload {
    type Dispatcher = ClientDispatcher;
}

#[async_trait]
impl MessageDispatcher for ClientDispatcher {
    type Workload = ClientWorkload;

    async fn dispatch<C: Context>(
        _workload: &ClientWorkload,
        envelope: RpcEnvelope,
        _ctx: &C,
    ) -> ActorResult<Bytes> {
        Err(ActrError::UnknownRoute(envelope.route_key))
    }
}
