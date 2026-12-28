//! The order and the stop rules of the default chain.
use super::{
    chain::Chain,
    fakes::Endpoint,
    managed::ChainedManaged,
    provider::{Access, Failure, Provider},
};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

const SCOPE: &str = "https://durabletask.io/.default";

/// A provider that follows a script. It records its name on each request.
struct Scripted {
    name: &'static str,
    script: Mutex<VecDeque<Result<(), Failure>>>,
    asked: Arc<Mutex<Vec<&'static str>>>,
}

#[tonic::async_trait]
impl Provider for Scripted {
    async fn token(&self, _: &str) -> Result<Access, Failure> {
        self.asked.lock().unwrap().push(self.name);
        // Let a concurrent caller reach the chain during the search.
        tokio::task::yield_now().await;
        let step = self.script.lock().unwrap().pop_front();
        step.expect("unexpected request").map(|()| Access {
            value: self.name.into(),
            expires_on: 1,
        })
    }
}

type Script = Vec<Result<(), Failure>>;

fn scripted(scripts: [Script; 3]) -> (Chain, Arc<Mutex<Vec<&'static str>>>) {
    let asked = Arc::new(Mutex::default());
    let providers = ["first", "second", "third"]
        .into_iter()
        .zip(scripts)
        .map(|(name, script)| {
            let provider = Scripted {
                name,
                script: Mutex::new(script.into()),
                asked: Arc::clone(&asked),
            };
            (name, Box::new(provider) as Box<dyn Provider>)
        })
        .collect();
    (Chain::new(providers), asked)
}

fn absent() -> Result<(), Failure> {
    Err(Failure::unavailable("absent"))
}

fn refused() -> Result<(), Failure> {
    Err(Failure::refused("refused"))
}

#[tokio::test]
async fn chain_stops_at_a_refusal_and_keeps_the_provider_that_succeeds() {
    let (chain, asked) = scripted([
        vec![absent(), absent(), absent()],
        vec![refused(), absent(), Ok(()), absent()],
        vec![absent()],
    ]);
    // A refusal ends the search, so the third provider is not asked.
    let failure = chain.token(SCOPE).await.err().unwrap();
    assert!(!failure.next);
    assert!(failure.reason.contains("second: refused"), "{failure:?}");
    assert_eq!(*asked.lock().unwrap(), ["first", "second"]);
    // A failed search starts again from the first provider.
    assert!(chain.token(SCOPE).await.err().unwrap().next);
    assert_eq!(chain.token(SCOPE).await.ok().unwrap().value, "second");
    // A later failure of the chosen provider does not select another one.
    asked.lock().unwrap().clear();
    assert!(chain.token(SCOPE).await.is_err());
    assert_eq!(*asked.lock().unwrap(), ["second"]);
}

#[tokio::test]
async fn concurrent_callers_share_one_search() {
    let (chain, asked) = scripted([vec![absent()], vec![Ok(()), Ok(()), Ok(())], vec![]]);
    let (a, b, c) = tokio::join!(chain.token(SCOPE), chain.token(SCOPE), chain.token(SCOPE));
    for access in [a, b, c] {
        assert_eq!(access.ok().unwrap().value, "second");
    }
    assert_eq!(
        *asked.lock().unwrap(),
        ["first", "second", "second", "second"]
    );
}

const TOKEN: &str = r#"{"access_token":"synthetic-token","expires_on":"4102444800","resource":"r","token_type":"Bearer"}"#;

#[test]
fn metadata_service_answers_decide_whether_the_chain_continues() -> anyhow::Result<()> {
    const TEST: &str =
        "sign_in::chain_tests::metadata_service_answers_decide_whether_the_chain_continues";
    crate::identity::in_child(TEST, "metadata", &[], |_| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()?
            .block_on(metadata_service())
    })?;
    Ok(())
}

async fn metadata_service() -> anyhow::Result<()> {
    const DOCKER: &str = "connecting to 169.254.169.254:80: host is unreachable";
    for (client, status, body, next) in [
        ("", 403, DOCKER, true),
        ("", 403, "synthetic-private", false),
        ("", 400, "synthetic-private", true),
        ("synthetic-client", 400, "synthetic-private", false),
        ("", 200, "synthetic-private", true),
        ("", 200, r#"{"error":"synthetic-private"}"#, true),
        ("", 401, "synthetic-private", false),
    ] {
        let http = Arc::new(Endpoint::new(move |_| Some((status, body.into()))));
        let provider = ChainedManaged::new(client.into(), http.clone(), true).unwrap();
        let failure = provider.token(SCOPE).await.err().unwrap();
        assert_eq!(failure.next, next, "{status} {body}: {failure:?}");
        assert!(!failure.reason.contains("synthetic"), "{failure:?}");
        assert_eq!(http.count(), 2, "one probe and one token request");
    }

    // The service is absent at first. The paused clock moves to the time limit.
    let available = Arc::new(Mutex::new(false));
    let state = Arc::clone(&available);
    let http = Arc::new(Endpoint::new(move |sent| {
        let available = *state.lock().unwrap();
        match (&sent.metadata, available) {
            (None, false) => None,
            // Any answer to the probe is sufficient. It is not sent again.
            (None, true) => Some((500, String::new())),
            (Some(_), true) => Some((200, TOKEN.into())),
            (Some(_), false) => panic!("token request without an answer to the probe"),
        }
    }));
    let provider = ChainedManaged::new(String::new(), http.clone(), true).unwrap();
    for _ in 0..2 {
        assert!(provider.token(SCOPE).await.err().unwrap().next);
    }
    *available.lock().unwrap() = true;
    for scope in [SCOPE, "https://other.example/.default"] {
        let access = provider.token(scope).await.ok().unwrap();
        assert_eq!(access.value, "synthetic-token");
    }
    let probes: Vec<_> = http
        .sent
        .lock()
        .unwrap()
        .iter()
        .map(|sent| sent.metadata.is_none())
        .collect();
    assert_eq!(probes, [true, true, true, false, false]);

    // Managed identity alone has no probe.
    let http = Arc::new(Endpoint::new(|_| Some((200, TOKEN.into()))));
    let provider = ChainedManaged::new(String::new(), http.clone(), false).unwrap();
    assert!(provider.token(SCOPE).await.is_ok());
    assert!(http.sent.lock().unwrap()[0].metadata.is_some());
    Ok(())
}
