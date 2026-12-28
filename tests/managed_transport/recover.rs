//! Real LocalHost leases behind the tonic fixture. The fault injector never
//! enqueues redeliveries. Only the host can release or accept a token.
use super::*;
use durabletask::{
    Retry, Workflow,
    local_host::LocalHost,
    managed_transport::listener::Outcome,
    worker_options::{Registry, WorkerOptions, WorkerSubscription},
};
use serde_json::Value;
use std::pin::Pin;
use tokio::sync::mpsc;

pub(super) struct Scheduler {
    host: LocalHost,
    streams: u64,
    tx: Option<mpsc::UnboundedSender<WorkItem>>,
    first: Option<String>,
    complete: Code,
    abandon: Code,
    failures: usize,
    abandons: usize,
}
fn failure(code: Code) -> Status {
    Status::new(code, "before settlement")
}
impl Scheduler {
    fn push(&mut self) {
        let Some(tx) = &self.tx else { return };
        if let Some(item) = self
            .host
            .lease("case", self.streams)
            .or_else(|| self.host.lease_activity(self.streams))
        {
            tx.send(item).unwrap();
        }
    }
    pub(super) fn start(
        &mut self,
        r: CreateInstanceRequest,
    ) -> Result<Response<CreateInstanceResponse>, Status> {
        let instance_id = r.instance_id.clone();
        self.host.start(r).map_err(failure)?;
        self.push();
        Ok(Response::new(CreateInstanceResponse { instance_id }))
    }
    pub(super) fn turn(
        &mut self,
        r: OrchestratorResponse,
    ) -> Result<Response<CompleteTaskResponse>, Status> {
        self.host.complete(r).map_err(failure)?;
        self.push();
        Ok(Response::new(Default::default()))
    }
    pub(super) fn read(
        &self,
        r: GetInstanceRequest,
    ) -> Result<Response<GetInstanceResponse>, Status> {
        let state = self.host.metadata(&r.instance_id).map_err(failure)?;
        Ok(Response::new(GetInstanceResponse {
            exists: true,
            orchestration_state: Some(state),
        }))
    }
}
pub(super) struct Intake {
    server: Sidecar,
    id: u64,
    rx: mpsc::UnboundedReceiver<WorkItem>,
}
impl Intake {
    pub(super) fn new(server: Sidecar) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut script = server.script.lock().unwrap();
        let s = script.leases.as_mut().unwrap();
        s.streams += 1;
        let id = s.streams;
        tx.send(WorkItem {
            request: Some(work_item::Request::HealthPing(Default::default())),
            ..Default::default()
        })
        .unwrap();
        s.tx = Some(tx);
        s.push();
        drop(script);
        Self { server, id, rx }
    }
}
impl tokio_stream::Stream for Intake {
    type Item = Result<WorkItem, Status>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx).map(|item| item.map(Ok))
    }
}
impl Drop for Intake {
    fn drop(&mut self) {
        let mut script = self.server.script.lock().unwrap();
        let s = script.leases.as_mut().unwrap();
        s.host.close_stream(self.id);
        if self.id == s.streams {
            s.tx = None;
        } else {
            s.push();
        }
    }
}
unary!(ActivityResponse, CompleteTaskResponse, |server, r| {
    let mut script = server.script.lock().unwrap();
    let s = script.leases.as_mut().unwrap();
    let first = s.first.get_or_insert_with(|| r.completion_token.clone());
    if *first == r.completion_token {
        s.failures += 1;
        return Err(failure(s.complete));
    }
    s.host.complete_activity(r).map_err(failure)?;
    s.push();
    Ok(Response::new(Default::default()))
});
unary!(
    AbandonActivityTaskRequest,
    AbandonActivityTaskResponse,
    |server, r| {
        let mut script = server.script.lock().unwrap();
        let s = script.leases.as_mut().unwrap();
        s.abandons += 1;
        assert_eq!(s.first.as_ref(), Some(&r.completion_token));
        if s.abandon != Code::Ok {
            return Err(failure(s.abandon));
        }
        s.host
            .abandon_activity(&r.completion_token)
            .map_err(failure)?;
        s.push();
        Ok(Response::new(Default::default()))
    }
);
#[derive(Default)]
struct Echo(std::sync::atomic::AtomicUsize);
impl Workflow for Echo {
    const NAME: &'static str = "run";
    const VERSION: &'static str = "";
    const ACTIVITIES: &'static [&'static str] = &["echo"];
    fn run(&self, ctx: &mut durabletask::Context<'_>, _: Value) -> anyhow::Result<Value> {
        ctx.activity(
            "echo",
            Value::Null,
            Retry {
                attempts: 1,
                delay: Duration::ZERO,
            },
        )
    }
    fn activity(&self, _: &str, _: i32, name: &str, _: Value) -> anyhow::Result<Value> {
        assert_eq!(name, "echo");
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(json!("done"))
    }
}
fn subscription() -> WorkerSubscription {
    WorkerOptions {
        retry_attempts: 3,
        retry_ns: (1_000_000, 1_000_000),
        reconnect_ns: (1_000_000, 1_000_000),
        capabilities: vec![],
        ..Default::default()
    }
    .prepare(Registry {
        orchestrations: &[("run", "")],
        activities: &[("echo", "")],
        ..Default::default()
    })
    .unwrap()
}

// Termination supersedes suspended work. Its oversized result becomes a failure,
// but the listener cannot finalize it if the held legacy lock has an unreadable member.
#[tokio::test]
async fn termination_requires_every_entity_unlock() {
    use history_event::EventType as Event;
    for readable in [true, false] {
        let f = Fixture::new();
        let member = if readable { "@stock@a" } else { "unknown" };
        let events = [
            Event::OrchestratorStarted(Default::default()),
            Event::ExecutionStarted(ExecutionStartedEvent {
                name: "run".into(),
                ..Default::default()
            }),
            Event::ExecutionSuspended(Default::default()),
            Event::EventSent(EventSentEvent {
                instance_id: "@stock@a".into(),
                name: "op".into(),
                input: Some(
                    json!({"id":"6f1c0f6e-7a50-4c5f-9d8e-2f4a53c1b041","lockset":[member]})
                        .to_string(),
                ),
            }),
            Event::ExecutionTerminated(ExecutionTerminatedEvent {
                input: Some("x".repeat(4_100_000)),
                ..Default::default()
            }),
        ];
        let request = OrchestratorRequest {
            instance_id: "case".into(),
            new_events: events
                .into_iter()
                .map(|event| HistoryEvent {
                    event_id: -1,
                    timestamp: Some(std::time::SystemTime::now().into()),
                    event_type: Some(event),
                })
                .collect(),
            ..Default::default()
        };
        f.script().delivery = Some(WorkItem {
            completion_token: "lease".into(),
            request: Some(work_item::Request::OrchestratorRequest(request)),
        });
        let mut listener = open(f.options(), RpcRole::Worker)
            .await
            .unwrap()
            .listen(subscription(), None)
            .await
            .unwrap();
        let outcome = listener.step(&Echo::default()).await.unwrap();
        let script = f.script();
        if readable {
            assert_eq!(outcome, Outcome::Completed);
            assert_eq!(script.completions[0].actions.len(), 2);
            assert!(script.released.is_empty());
        } else {
            assert_eq!(outcome, Outcome::Abandoned);
            assert_eq!(script.released, ["lease"]);
            assert!(script.completions.is_empty());
        }
    }
}

#[tokio::test]
async fn unconfirmed_settlement_releases_the_original_lease() {
    use Code::{NotFound, Unavailable};
    for (borrowed, complete, abandon, failed, abandoned) in [
        (false, Unavailable, Unavailable, 3, 3),
        (true, Unavailable, Unavailable, 3, 3),
        (false, Unavailable, Code::Ok, 3, 1),
        (false, NotFound, Code::Ok, 1, 1),
        (false, NotFound, NotFound, 1, 1),
        (false, Unavailable, NotFound, 3, 1),
    ] {
        let f = Fixture::new();
        f.script().leases = Some(Scheduler {
            host: LocalHost::default(),
            streams: 0,
            tx: None,
            first: None,
            complete,
            abandon,
            failures: 0,
            abandons: 0,
        });
        let client = f.client(5).await;
        let mut listener = if borrowed {
            let completion = f.client(5).await;
            client
                .listen(subscription(), Some(completion))
                .await
                .unwrap()
        } else {
            open(f.options(), RpcRole::Worker)
                .await
                .unwrap()
                .listen(subscription(), None)
                .await
                .unwrap()
        };
        let flow = Echo::default();
        client.start("case", "run", None).await.unwrap();
        assert_eq!(listener.step(&flow).await.unwrap(), Outcome::Completed);
        let outcome = listener.step(&flow).await.unwrap();
        assert_eq!(
            outcome,
            if abandon == Code::Ok {
                Outcome::Abandoned
            } else {
                Outcome::Reconnected
            }
        );
        assert_eq!(listener.step(&flow).await.unwrap(), Outcome::Completed);
        assert_eq!(listener.step(&flow).await.unwrap(), Outcome::Completed);
        let response = client
            .read(
                InstanceRead::WaitForCompletion,
                GetInstanceRequest {
                    instance_id: "case".into(),
                    get_inputs_and_outputs: true,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            response.orchestration_state.unwrap().output.as_deref(),
            Some("\"done\"")
        );
        assert_eq!(flow.0.load(std::sync::atomic::Ordering::Relaxed), 2);
        listener.stop().await;
        let script = f.script();
        let scheduler = script.leases.as_ref().unwrap();
        assert_eq!(
            (scheduler.failures, scheduler.abandons),
            (failed, abandoned)
        );
        assert_eq!(scheduler.streams, if abandon == Code::Ok { 1 } else { 2 });
        let intake = script
            .calls
            .iter()
            .find(|c| c.method == "GetWorkItems")
            .unwrap();
        for call in script.calls.iter().filter(|c| {
            c.method == "CompleteActivityTask" || c.method == "AbandonTaskActivityWorkItem"
        }) {
            assert_ne!(call.peer, intake.peer);
            assert_eq!(call.workers, intake.workers);
            assert_eq!(call.hub, "default");
            assert_eq!(call.agent, intake.agent);
        }
    }
}

#[tokio::test]
async fn closing_client_stops_intake_but_preserves_borrowed_completion() {
    let f = Fixture::new();
    let client = f.client(5).await;
    let completion = f.client(5).await;
    let error = client.listen(subscription(), None).await.err().unwrap();
    assert!(error.to_string().contains("require separate connections"));
    assert!(
        client
            .listen(subscription(), Some(client.clone()))
            .await
            .is_err()
    );
    let listener = client
        .listen(subscription(), Some(completion.clone()))
        .await
        .unwrap();
    let channel = client.channel();
    assert!(listener.running());
    client.close().await;
    assert!(!listener.running());
    assert!(channel.upgrade().is_none());
    assert_eq!(
        completion.fetch("usable", false).await.unwrap().instance_id,
        "usable"
    );
    listener.stop().await;
    let script = f.script();
    assert_eq!(
        script
            .calls
            .iter()
            .filter(|c| c.method == "GetWorkItems")
            .count(),
        1
    );
    assert_eq!(
        script.calls.iter().filter(|c| c.method == "Hello").count(),
        3
    );
}

#[tokio::test]
async fn borrowed_stream_pins_retired_channel_until_cancelled() {
    let f = Fixture::new();
    let client = f.client(1).await;
    let first = client.channel();
    let listener = client
        .listen(subscription(), Some(f.client(5).await))
        .await
        .unwrap();
    f.script().read_failures = 5;
    let error = client.fetch("lost", false).await.unwrap_err();
    assert_eq!(status(&error).code(), Code::Unavailable);
    assert!(!first.ptr_eq(&client.channel()));
    assert!(first.upgrade().is_some());
    listener.stop().await;
    assert!(first.upgrade().is_none());
}
#[tokio::test]
async fn secure_cookie_provider_is_never_evaluated_on_plaintext() {
    let f = Fixture::new();
    let client = f.client(5).await;
    let calls = std::sync::atomic::AtomicUsize::new(0);
    let error = client
        .read_with_cookie(InstanceRead::Get, Default::default(), || {
            calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok("test-route=credential".into())
        })
        .await
        .unwrap_err();
    assert_eq!(status(&error).code(), Code::Unauthenticated);
    assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 0);
    assert_eq!(f.script().calls.len(), 1);
}
