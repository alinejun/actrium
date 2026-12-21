//! Immutable request snapshots. Only a Front's tab can select a new graph.
//! Hyper owns the wire metadata; never use a workload-supplied peer identity.
use crate::lifecycle::node::PeerTypes;
use actr_protocol::{ActrError, ActrId, ActrResult, ActrType, MetadataEntry};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeSet, HashMap},
    sync::{
        Arc, Mutex, OnceLock, RwLock,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::time::Instant;

const GRAPH: &str = "actrium.topology";
const RETURN: &str = "actrium.topology.reply";
const TRACK: &str = "actrium-topology.";
type Edges = BTreeSet<(String, String)>;

pub(crate) fn denied() -> ActrError {
    ActrError::PermissionDenied("Communication outside the active application topology".into())
}

fn name(kind: &ActrType) -> String {
    format!("{}/{}", kind.publisher, kind.name)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct Graph(Edges);

// A linked handler can use an attached session without passing RuntimeContext.
// Scope both topology-bound and standalone invocations to the polled future
// and the owning node so neither a graph nor a standalone exemption leaks
// across nodes or unbound spawned tasks.
#[derive(Clone)]
pub(crate) enum InvocationScope {
    Graph {
        owner: Arc<Topology>,
        graph: Arc<Graph>,
    },
    Standalone {
        owner: Arc<Topology>,
    },
}

tokio::task_local! {
    pub(crate) static INVOCATION_GRAPH: Option<InvocationScope>;
}

type CallKey = (ActrId, String);
type Calls = HashMap<CallKey, (Instant, Arc<Graph>)>;

/// The Host constructs this from the accepted App Profile, never from Guest input.
pub struct TabTopology {
    full: Arc<Graph>,
    active: RwLock<Arc<Graph>>,
}

impl TabTopology {
    pub fn new(dependencies: Vec<(ActrType, ActrType)>) -> Self {
        let full = Arc::new(Graph(
            dependencies
                .iter()
                .map(|(a, b)| (name(a), name(b)))
                .collect(),
        ));
        Self {
            active: RwLock::new(full.clone()),
            full,
        }
    }

    pub fn select(&self, edges: Vec<(String, String)>) -> ActrResult<()> {
        let edges: Edges = edges.into_iter().collect();
        if !edges.is_subset(&self.full.0) {
            return Err(denied());
        }
        *self.active.write().unwrap() = Arc::new(Graph(edges));
        Ok(())
    }

    pub fn edges(&self) -> Vec<(String, String)> {
        self.snapshot().0.iter().cloned().collect()
    }

    fn snapshot(&self) -> Arc<Graph> {
        self.active.read().unwrap().clone()
    }
}

#[derive(Default)]
pub(crate) struct Topology {
    identity: OnceLock<(String, PeerTypes)>,
    pub(crate) tab: OnceLock<Arc<TabTopology>>,
    // Once a node has admitted topology-carrying traffic, unbound peer session
    // calls (such as a bare `tokio::spawn` without bound context) must fail
    // closed instead of silently degrading to standalone traffic.
    constrained: AtomicBool,
    // Spontaneous events have no RPC context. Remember the graph for that
    // particular remote instance, never a node-wide "last request".
    peers: Mutex<HashMap<ActrId, Arc<Graph>>>,
    calls: Mutex<Calls>,
    pub(crate) tracks: Mutex<HashMap<(ActrId, String), String>>,
}

impl Topology {
    pub(crate) fn init(&self, local: &ActrType, peers: PeerTypes) {
        let _ = self.identity.set((name(local), peers));
    }

    pub(crate) fn current(&self) -> Option<Arc<Graph>> {
        self.tab.get().map(|tab| tab.snapshot())
    }

    pub(crate) fn is_constrained(&self) -> bool {
        self.constrained.load(Ordering::Acquire)
    }

    pub(crate) fn invocation(
        self: &Arc<Self>,
        graph: Option<Arc<Graph>>,
    ) -> Option<InvocationScope> {
        Some(match graph {
            Some(graph) => InvocationScope::Graph {
                owner: self.clone(),
                graph,
            },
            None => InvocationScope::Standalone {
                owner: self.clone(),
            },
        })
    }

    pub(crate) fn scoped(&self) -> Option<Option<Arc<Graph>>> {
        INVOCATION_GRAPH
            .try_with(|scope| match scope {
                Some(InvocationScope::Graph { owner, graph })
                    if std::ptr::eq(owner.as_ref(), self) =>
                {
                    Some(Some(graph.clone()))
                }
                Some(InvocationScope::Standalone { owner })
                    if std::ptr::eq(owner.as_ref(), self) =>
                {
                    Some(None)
                }
                _ => None,
            })
            .ok()
            .flatten()
    }

    pub(crate) fn inherited(&self) -> Option<Arc<Graph>> {
        self.scoped().flatten()
    }

    pub(crate) fn resolve_session_graph(&self) -> ActrResult<Option<Arc<Graph>>> {
        match self.scoped() {
            Some(graph) => Ok(graph),
            None => {
                if let Some(graph) = self.current() {
                    return Ok(Some(graph));
                }
                if self.is_constrained() {
                    return Err(denied());
                }
                Ok(None)
            }
        }
    }

    pub(crate) fn outbound(
        &self,
        target: &ActrId,
        inherited: Option<&Arc<Graph>>,
    ) -> Option<Arc<Graph>> {
        self.inherited()
            .or_else(|| inherited.cloned())
            .or_else(|| self.current())
            .or_else(|| self.peers.lock().unwrap().get(target).cloned())
    }

    // A stream may start before the RPC response or race it on another lane.
    // Keep the association until the request deadline, then the stream itself
    // owns the snapshot for the rest of that registration.
    pub(crate) fn remember_call(
        &self,
        target: &ActrId,
        id: &str,
        graph: Option<Arc<Graph>>,
        deadline: Instant,
    ) {
        let Some(graph) = graph else { return };
        let mut calls = self.calls.lock().unwrap();
        let now = Instant::now();
        calls.retain(|_, (until, _)| *until > now);
        calls.insert((target.clone(), id.to_owned()), (deadline, graph));
    }

    pub(crate) fn is_return(&self, sender: &ActrId, request: &str, graph: &Graph) -> bool {
        self.calls
            .lock()
            .unwrap()
            .get(&(sender.clone(), request.into()))
            .is_some_and(|(deadline, original)| {
                *deadline > Instant::now() && original.as_ref() == graph
            })
    }

    pub(crate) fn receive(
        &self,
        sender: &ActrId,
        kind: Option<&ActrType>,
        graph: Option<Graph>,
        reply: bool,
    ) -> ActrResult<Option<Arc<Graph>>> {
        let Some(graph) = graph else {
            // Unrelated standalone Actrs keep their existing transport.
            if reply || self.tab.get().is_some() || self.peers.lock().unwrap().contains_key(sender)
            {
                return Err(denied());
            }
            return Ok(None);
        };
        let (local, peers) = self.identity.get().ok_or_else(denied)?;
        let remote = kind
            .cloned()
            .or_else(|| peers.get(sender))
            .ok_or_else(denied)?;
        let remote = name(&remote);
        let edge = if reply {
            (local.clone(), remote)
        } else {
            (remote, local.clone())
        };
        if !graph.0.contains(&edge) {
            return Err(denied());
        }
        let graph = Arc::new(graph);
        self.constrained.store(true, Ordering::Release);
        if self.tab.get().is_none() && !reply {
            self.peers
                .lock()
                .unwrap()
                .insert(sender.clone(), graph.clone());
        }
        Ok(Some(graph))
    }
}

pub(crate) fn stamp(metadata: &mut Vec<MetadataEntry>, graph: Option<&Graph>, reply: Option<&str>) {
    metadata.retain(|item| item.key != GRAPH && item.key != RETURN);
    if let Some(graph) = graph {
        metadata.push(MetadataEntry {
            key: GRAPH.into(),
            value: serde_json::to_string(graph).unwrap(),
        });
        if let Some(id) = reply {
            metadata.push(MetadataEntry {
                key: RETURN.into(),
                value: id.into(),
            });
        }
    }
}

pub(crate) fn take(
    metadata: &mut Vec<MetadataEntry>,
    stream: bool,
) -> ActrResult<(Option<Graph>, Option<String>)> {
    let mut graph = None;
    let mut reply = None;
    for item in metadata.iter() {
        match item.key.as_str() {
            GRAPH if graph.is_none() => {
                graph = Some(serde_json::from_str(&item.value).map_err(|_| denied())?)
            }
            RETURN if stream && reply.is_none() && !item.value.is_empty() => {
                reply = Some(item.value.clone())
            }
            GRAPH | RETURN => return Err(denied()),
            _ => {}
        }
    }
    metadata.retain(|item| item.key != GRAPH && item.key != RETURN);
    Ok((graph, reply))
}

// RTP has no RpcEnvelope. Carry the association once in the negotiated
// track identity, leaving the application-facing ID and RTP payload intact.
pub(crate) fn track_id(id: &str, graph: Option<&Graph>, reply: Option<&str>) -> String {
    if graph.is_none() && !id.starts_with(TRACK) {
        return id.into();
    }
    let bytes = serde_json::to_vec(&(id, graph, reply)).unwrap();
    format!("{TRACK}{}", URL_SAFE_NO_PAD.encode(bytes))
}

pub(crate) fn read_track(id: &str) -> ActrResult<(String, Option<Graph>, Option<String>)> {
    let Some(raw) = id.strip_prefix(TRACK) else {
        return Ok((id.into(), None, None));
    };
    serde_json::from_slice(&URL_SAFE_NO_PAD.decode(raw).map_err(|_| denied())?)
        .map_err(|_| denied())
}

#[cfg(test)]
#[path = "topology_tests.rs"]
mod tests;
