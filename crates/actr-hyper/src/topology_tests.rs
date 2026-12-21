use super::*;
use std::time::Duration;

fn kind(id: &str) -> ActrType {
    ActrType {
        publisher: "example.com".into(),
        name: id.into(),
        version: "1.0.0".into(),
    }
}

fn node(id: &str) -> Topology {
    let state = Topology::default();
    state.init(&kind(id), PeerTypes::default());
    state
}

#[test]
fn topology_is_tab_local_directional_and_pinned_to_the_invocation() {
    let tab = || TabTopology::new(vec![(kind("A"), kind("B")), (kind("B"), kind("C"))]);
    let first = tab();
    let second = tab();
    let a = ActrId::default();
    let b = node("B");
    let c = node("C");
    let mut version = kind("A");
    version.version = "2.0.0".into();
    let old = b
        .receive(&a, Some(&version), Some((*first.snapshot()).clone()), false)
        .unwrap()
        .unwrap();
    first
        .select(vec![("example.com/A".into(), "example.com/B".into())])
        .unwrap();
    assert!(
        first
            .select(vec![("example.com/B".into(), "example.com/A".into())])
            .is_err()
    );
    assert_eq!(first.edges().len(), 1);
    assert_eq!(second.edges().len(), 2);
    let new = b
        .receive(&a, Some(&version), Some((*first.snapshot()).clone()), false)
        .unwrap()
        .unwrap();
    assert!(
        c.receive(&a, Some(&kind("B")), Some((*new).clone()), false)
            .is_err()
    );
    assert!(
        node("A")
            .receive(&a, Some(&kind("B")), Some((*new).clone()), false)
            .is_err()
    );
    let mut metadata = vec![];
    stamp(&mut metadata, b.outbound(&a, Some(&old)).as_deref(), None);
    let (forwarded, _) = take(&mut metadata, false).unwrap();
    assert_eq!(forwarded.as_ref(), Some(old.as_ref()));
    assert!(c.receive(&a, Some(&kind("B")), forwarded, false).is_ok());
    first.select(vec![]).unwrap();
    assert!(
        b.receive(&a, Some(&version), Some((*first.snapshot()).clone()), false)
            .is_err()
    );
}

#[test]
fn topology_media_track_binds_the_original_caller_and_request() {
    let graph = TabTopology::new(vec![(kind("A"), kind("B"))]).snapshot();
    let a = node("A");
    let b = ActrId::default();
    a.remember_call(
        &b,
        "req",
        Some(graph.clone()),
        Instant::now() + Duration::from_secs(5),
    );
    let wire = track_id("video", Some(&graph), Some("req"));
    let (id, decoded, reply) = read_track(&wire).unwrap();
    assert_eq!(id, "video");
    let received = a
        .receive(&b, Some(&kind("B")), decoded, reply.is_some())
        .unwrap()
        .unwrap();
    assert!(a.is_return(&b, &reply.unwrap(), &received));
    assert!(!a.is_return(&b, "other", &received));
    assert!(!a.is_return(
        &ActrId {
            serial_number: 2,
            ..b.clone()
        },
        "req",
        &received
    ));
    assert!(read_track("actrium-topology.!!!").is_err());
}

#[tokio::test]
async fn topology_upload_keeps_the_initial_graph_until_unregistered() {
    use crate::inbound::DataChunkRegistry;
    use actr_protocol::{DataChunk, PayloadType};
    let registry = DataChunkRegistry::new();
    let peer = ActrId::default();
    let types = PeerTypes::default();
    types.record(peer.clone(), kind("A"));
    registry.topology.init(&kind("B"), types);
    let tab = TabTopology::new(vec![(kind("A"), kind("B"))]);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    registry.register(
        "s".into(),
        Arc::new(move |chunk, _| {
            tx.send(chunk.sequence).unwrap();
            Box::pin(async { Ok(()) })
        }),
    );
    for (sequence, stream) in [(1, "s"), (2, "s"), (3, "other")] {
        let mut chunk = DataChunk {
            stream_id: stream.into(),
            sequence,
            ..Default::default()
        };
        stamp(&mut chunk.metadata, Some(&tab.snapshot()), None);
        registry
            .dispatch_with_context(chunk, peer.clone(), None, PayloadType::StreamReliable)
            .await;
        tab.select(vec![]).unwrap();
    }
    for expected in [1, 2] {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap(),
            Some(expected)
        );
    }
    registry.shutdown().await;
}

#[tokio::test]
async fn topology_data_stream_rejects_independent_reverse_and_changed_binding() {
    use crate::inbound::DataChunkRegistry;
    use actr_protocol::{DataChunk, PayloadType};
    let registry = DataChunkRegistry::new();
    let peer = ActrId::default();
    let types = PeerTypes::default();
    types.record(peer.clone(), kind("B"));
    registry.topology.init(&kind("A"), types);
    let graph = TabTopology::new(vec![(kind("A"), kind("B"))]).snapshot();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    registry.register(
        "s".into(),
        Arc::new(move |chunk, _| {
            assert!(chunk.metadata.is_empty());
            tx.send(chunk.sequence).unwrap();
            Box::pin(async { Ok(()) })
        }),
    );
    for id in ["first", "second"] {
        registry.topology.remember_call(
            &peer,
            id,
            Some(graph.clone()),
            Instant::now() + Duration::from_secs(5),
        );
    }
    for (sequence, request) in [
        None,
        Some("fake"),
        Some("first"),
        Some("second"),
        Some("first"),
    ]
    .into_iter()
    .enumerate()
    {
        let mut chunk = DataChunk {
            stream_id: "s".into(),
            sequence: sequence as u64,
            ..Default::default()
        };
        stamp(&mut chunk.metadata, Some(&graph), request);
        registry
            .dispatch_with_context(chunk, peer.clone(), None, PayloadType::StreamReliable)
            .await;
    }
    for expected in [2, 4] {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap(),
            Some(expected)
        );
    }
    registry.shutdown().await;
}

#[tokio::test]
async fn topology_interleaved_sessions_are_scoped_to_the_node_and_invocation() {
    let service = Arc::new(node("B"));
    let other = Arc::new(node("D"));
    let tab = TabTopology::new(vec![(kind("A"), kind("B")), (kind("B"), kind("C"))]);
    let full = tab.snapshot();
    tab.select(vec![("example.com/A".into(), "example.com/B".into())])
        .unwrap();
    // Before admitting any topology-scoped traffic, standalone sessions succeed.
    assert_eq!(service.resolve_session_graph().unwrap(), None);
    let check = |graph: Arc<Graph>| {
        let binding = service.invocation(Some(graph.clone()));
        let service = service.clone();
        let other = other.clone();
        INVOCATION_GRAPH.scope(binding, async move {
            tokio::task::yield_now().await;
            assert_eq!(service.scoped(), Some(Some(graph.clone())));
            assert_eq!(other.scoped(), None);
            assert_eq!(service.resolve_session_graph().unwrap(), Some(graph));
            assert_eq!(other.resolve_session_graph().unwrap(), None);
        })
    };
    tokio::join!(check(full.clone()), check(tab.snapshot()));

    // Once a service admits topology-carrying traffic, unbound session calls
    // (such as a bare tokio::spawn or another node's standalone scope) fail closed.
    service
        .receive(
            &ActrId::default(),
            Some(&kind("A")),
            Some((*full).clone()),
            false,
        )
        .unwrap();
    assert!(service.is_constrained());
    assert!(matches!(
        service.resolve_session_graph(),
        Err(ActrError::PermissionDenied(_))
    ));
    // An explicit standalone scope on this node still resolves to standalone,
    // while a standalone scope on a different node must not exempt this node.
    INVOCATION_GRAPH
        .scope(service.invocation(None), async {
            assert_eq!(service.scoped(), Some(None));
            assert_eq!(service.resolve_session_graph().unwrap(), None);
        })
        .await;
    INVOCATION_GRAPH
        .scope(other.invocation(None), async {
            assert_eq!(service.scoped(), None);
            assert!(matches!(
                service.resolve_session_graph(),
                Err(ActrError::PermissionDenied(_))
            ));
        })
        .await;
    assert_eq!(service.scoped(), None);
    assert!(matches!(
        service.resolve_session_graph(),
        Err(ActrError::PermissionDenied(_))
    ));
}
