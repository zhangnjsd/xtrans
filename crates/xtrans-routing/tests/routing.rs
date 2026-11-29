use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use xtrans_routing::{
    DiagnosticBundle, LinkProbe, LinkProfile, PayloadKind, ProbeError, ProbeFailureKind,
    ProbeFuture, RoutingEngine, RoutingRequest, Transport, probe_all,
};

#[derive(Clone)]
struct ControlledProbe {
    state: Arc<Mutex<ProbeState>>,
}

struct ProbeState {
    active: usize,
    maximum_active: usize,
    probes: BTreeMap<Transport, Option<PendingProbe>>,
}

struct PendingProbe {
    result: Result<LinkProfile, ProbeError>,
    waker: Option<Waker>,
    started: bool,
    ready: bool,
}

impl ControlledProbe {
    fn new(
        results: impl IntoIterator<Item = (Transport, Result<LinkProfile, ProbeError>)>,
    ) -> Self {
        Self {
            state: Arc::new(Mutex::new(ProbeState {
                active: 0,
                maximum_active: 0,
                probes: results
                    .into_iter()
                    .map(|(transport, result)| {
                        (
                            transport,
                            Some(PendingProbe {
                                result,
                                waker: None,
                                started: false,
                                ready: false,
                            }),
                        )
                    })
                    .collect(),
            })),
        }
    }

    fn maximum_active(&self) -> usize {
        self.state.lock().unwrap().maximum_active
    }

    fn complete(&self, transport: Transport) {
        let waker = {
            let mut state = self.state.lock().unwrap();
            let waker = {
                let pending = state.probes.get_mut(&transport).unwrap().as_mut().unwrap();
                pending.started = false;
                pending.ready = true;
                pending.waker.take()
            };
            state.active -= 1;
            waker
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl LinkProbe for ControlledProbe {
    fn probe(&self, transport: Transport, _timeout: Duration) -> ProbeFuture<'_> {
        Box::pin(ControlledFuture {
            state: self.state.clone(),
            transport,
        })
    }
}

struct ControlledFuture {
    state: Arc<Mutex<ProbeState>>,
    transport: Transport,
}

impl Future for ControlledFuture {
    type Output = Result<LinkProfile, ProbeError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.state.lock().unwrap();
        let pending = state
            .probes
            .get_mut(&self.transport)
            .unwrap()
            .as_mut()
            .unwrap();
        if !pending.ready {
            if !pending.started {
                pending.started = true;
                pending.waker = Some(cx.waker().clone());
                state.active += 1;
                state.maximum_active = state.maximum_active.max(state.active);
            } else {
                pending.waker = Some(cx.waker().clone());
            }
            return Poll::Pending;
        }
        state
            .probes
            .get_mut(&self.transport)
            .unwrap()
            .take()
            .map(|pending| Poll::Ready(pending.result))
            .unwrap_or(Poll::Pending)
    }
}

#[test]
fn probes_run_concurrently_and_keep_individual_errors() {
    let probe = ControlledProbe::new([
        (Transport::Ble, Ok(LinkProfile::ble())),
        (
            Transport::Lan,
            Ok(LinkProfile::connected(Transport::Lan, 1000, 5)),
        ),
        (
            Transport::P2p,
            Ok(LinkProfile::connected(Transport::P2p, 2000, 10)),
        ),
        (
            Transport::Relay,
            Err(ProbeError::new(
                ProbeFailureKind::Timeout,
                "private endpoint",
            )),
        ),
    ]);
    let future = probe_all(
        &probe,
        [
            Transport::Ble,
            Transport::Lan,
            Transport::P2p,
            Transport::Relay,
        ],
        Duration::from_secs(1),
        NonZeroUsize::new(2).unwrap(),
    );
    let waker = Waker::noop();
    let mut context = Context::from_waker(waker);
    let mut future = Box::pin(future);
    assert!(future.as_mut().poll(&mut context).is_pending());
    assert_eq!(probe.maximum_active(), 2);
    probe.complete(Transport::Ble);
    assert!(future.as_mut().poll(&mut context).is_pending());
    assert_eq!(probe.maximum_active(), 2);
    for transport in [Transport::Lan, Transport::P2p] {
        probe.complete(transport);
        assert!(future.as_mut().poll(&mut context).is_pending());
    }
    probe.complete(Transport::Relay);
    let outcomes = match future.as_mut().poll(&mut context) {
        Poll::Ready(outcomes) => outcomes,
        Poll::Pending => panic!("all probes should have completed"),
    };
    assert_eq!(outcomes.len(), 4);
    assert_eq!(outcomes[0].transport, Transport::Ble);
    assert_eq!(
        outcomes[3].result.as_ref().unwrap_err().kind,
        ProbeFailureKind::Timeout
    );
}

#[test]
fn routing_decision_survives_cbor_round_trip() {
    let profiles = [
        LinkProfile::ble(),
        LinkProfile::connected(Transport::Lan, 50 * 1024 * 1024, 5),
    ];
    let request = RoutingRequest::new(4096, PayloadKind::Text);
    let decision = RoutingEngine::new()
        .route(&profiles, &request, None)
        .unwrap();
    let mut bytes = Vec::new();
    ciborium::ser::into_writer(&decision, &mut bytes).unwrap();
    let decoded = ciborium::de::from_reader(bytes.as_slice()).unwrap();
    assert_eq!(decision, decoded);
}

#[test]
fn diagnostics_round_trip_preserves_only_sanitized_measurements() {
    let profiles = [LinkProfile::connected(Transport::Relay, 4096, 150)];
    let decision = RoutingEngine::new()
        .route(&profiles, &RoutingRequest::new(10, PayloadKind::Text), None)
        .unwrap();
    let bundle = DiagnosticBundle::new(&profiles, [decision])
        .with_timestamp(42)
        .with_lock(None)
        .with_probe_failure(Transport::P2p, ProbeFailureKind::Unavailable);
    let mut bytes = Vec::new();
    ciborium::ser::into_writer(&bundle, &mut bytes).unwrap();
    let decoded = ciborium::de::from_reader(bytes.as_slice()).unwrap();
    assert_eq!(bundle, decoded);
}
