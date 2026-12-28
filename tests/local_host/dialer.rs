//! durabletask-go/durabletasktest/dial_options_test.go (licenses/go.txt).
use super::{
    Arc, AtomicBool, AtomicUsize, Code, Duration, LocalHost, Ordering::SeqCst, Result, S,
    TaskRegistry, start_request,
};
use durabletask::{
    local_host::dialer::{DialOptions, Phase},
    wire::GetInstanceRequest,
};
use std::sync::Mutex;
use tonic::Status;

const START: &str = "/TaskHubSidecarService/StartInstance";
const ACTIVITY: &str = "/TaskHubSidecarService/CompleteActivityTask";
const TURN: &str = "/TaskHubSidecarService/CompleteOrchestratorTask";
const STREAM: &str = "/TaskHubSidecarService/GetWorkItems";

#[derive(Clone, Default)]
struct Calls(Arc<Mutex<Vec<String>>>);
impl Calls {
    fn record(&self) -> DialOptions {
        let calls = self.clone();
        DialOptions::default().intercept(move |path, phase| {
            if phase == Phase::Request {
                calls.0.lock().unwrap().push(path.to_owned());
            }
            Ok(())
        })
    }
    fn count(&self, path: &str) -> usize {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.as_str() == path)
            .count()
    }
}

#[tokio::test]
async fn lost_client_reply_keeps_committed_instance() -> Result<()> {
    let calls = Calls::default();
    let lost = AtomicBool::new(false);
    let client = calls.record().intercept(move |method, phase| {
        if method == START && phase == Phase::Response && !lost.swap(true, SeqCst) {
            return Err(Status::unavailable("reply lost"));
        }
        Ok(())
    });
    greeting(client, DialOptions::default(), true).await?;
    assert_eq!(calls.count(START), 1);
    assert_eq!(calls.count(ACTIVITY), 0);
    assert_eq!(calls.count(TURN), 0);
    Ok(())
}

#[tokio::test]
async fn worker_retries_only_the_uncommitted_completion() -> Result<()> {
    let calls = Calls::default();
    let failed = AtomicBool::new(false);
    let worker = calls.record().intercept(move |method, phase| {
        if method == ACTIVITY && phase == Phase::Request && !failed.swap(true, SeqCst) {
            return Err(Status::unavailable("service unavailable"));
        }
        Ok(())
    });
    greeting(DialOptions::default(), worker, false).await?;
    assert_eq!(calls.count(ACTIVITY), 2);
    assert!(calls.count(TURN) > 0);
    assert_eq!(calls.count(START), 0);
    Ok(())
}

#[tokio::test]
async fn lost_stream_redelivers_on_new_intercepted_connection() -> Result<()> {
    let connections = Arc::new(AtomicUsize::new(0));
    let opened = connections.clone();
    let streams = Arc::new(Mutex::new(Vec::new()));
    let observed = streams.clone();
    let lost = AtomicBool::new(false);
    let worker = DialOptions::default()
        .on_connect(move || {
            opened.fetch_add(1, SeqCst);
        })
        .intercept(move |method, phase| {
            if method == STREAM {
                if phase == Phase::Request {
                    observed.lock().unwrap().push(connections.load(SeqCst));
                }
                if phase == Phase::Receive && !lost.swap(true, SeqCst) {
                    return Err(Status::unavailable("stream lost"));
                }
            }
            Ok(())
        });
    greeting(DialOptions::default(), worker, false).await?;
    let opened = streams.lock().unwrap();
    assert!(
        opened.len() >= 2 && opened[0] > 0 && opened[1] > opened[0],
        "{opened:?}"
    );
    Ok(())
}

#[tokio::test]
async fn host_owns_both_dial_targets() -> Result<()> {
    let dialed = Arc::new(AtomicUsize::new(0));
    let attempts = dialed.clone();
    let unreachable = DialOptions::default().with_dialer(move || {
        attempts.fetch_add(1, SeqCst);
        Err(Status::unavailable("unreachable"))
    });
    greeting(unreachable.clone(), unreachable.clone(), false).await?;
    assert_eq!(dialed.load(SeqCst), 0);
    assert!(matches!(unreachable.connect(), Err(e) if e.code() == Code::Unavailable));
    assert_eq!(dialed.load(SeqCst), 1);
    Ok(())
}

async fn greeting(client: DialOptions, worker: DialOptions, lose_reply: bool) -> Result<()> {
    let mut registry = TaskRegistry::default();
    let runs = Arc::new(AtomicUsize::new(0));
    let count = runs.clone();
    registry.add_activity(
        "Hello",
        "",
        Some(Box::new(move |_, _| {
            count.fetch_add(1, SeqCst);
            Ok(serde_json::json!("Hello!"))
        })),
    )?;
    registry.add_orchestrator(
        "Greeting",
        "",
        &["Hello"],
        Some(Box::new(|ctx, _| ctx.call_activity("Hello", &(), None))),
    )?;
    let host = LocalHost::default().grpc(client, worker)?;
    let mut rpc = host.client();
    let id = "lost-reply";
    tokio::time::timeout(
        Duration::from_secs(10),
        host.run(&registry, 1, async {
            let response = rpc
                .start_instance(start_request(id, "Greeting", None, None)?)
                .await;
            if lose_reply {
                assert_eq!(response.unwrap_err().code(), Code::Unavailable);
            } else {
                assert_eq!(response?.into_inner().instance_id, id);
            }
            let row = rpc
                .wait_for_instance_completion(GetInstanceRequest {
                    instance_id: id.into(),
                    get_inputs_and_outputs: true,
                })
                .await?
                .into_inner()
                .orchestration_state
                .expect("missing instance");
            assert_eq!(row.instance_id, id);
            assert_eq!(row.orchestration_status(), S::Completed);
            assert_eq!(row.decode_output::<String>()?.as_deref(), Some("Hello!"));
            Ok(())
        }),
    )
    .await??;
    assert_eq!(runs.load(SeqCst), 1);
    Ok(())
}
