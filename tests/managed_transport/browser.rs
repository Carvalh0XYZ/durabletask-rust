//! The browser sign-in against a scripted user and a scripted token endpoint.
use super::{
    browser::{Browser, Open},
    fakes::{Endpoint, field},
    provider::Provider as _,
};
use azure_core::http::Url;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ring::digest;
use std::{
    io,
    sync::{Arc, Mutex},
};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpStream,
};

const AUTHORITY: &str = "https://login.example";
const SCOPE: &str = "https://durabletask.io/.default";
const OTHER: &str = "https://other.example/.default";
const PRIVATE: &str = "synthetic-private";

fn sign_in(http: &Arc<Endpoint>, open: Open) -> Browser {
    Browser::new(AUTHORITY, String::new(), String::new(), http.clone(), open).unwrap()
}

fn grant(token: &str, expires_in: u64, refresh: Option<&str>) -> Option<(u16, String)> {
    let grant = serde_json::json!({
        "access_token": token, "expires_in": expires_in, "refresh_token": refresh,
    });
    Some((200, grant.to_string()))
}

/// Send one request to the listener and return the status line and the page.
async fn send(page: &Url, method: &str, target: &str, form: &str) -> io::Result<String> {
    let redirect = Url::parse(&field(page, "redirect_uri").unwrap()).unwrap();
    assert_eq!(redirect.host_str(), Some("localhost"));
    let mut stream = TcpStream::connect(("127.0.0.1", redirect.port().unwrap())).await?;
    let request = format!(
        "{method} {target} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{form}",
        form.len()
    );
    stream.write_all(request.as_bytes()).await?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await?;
    Ok(answer)
}

#[tokio::test]
async fn only_the_callback_with_the_state_ends_the_sign_in() {
    let http = Arc::new(Endpoint::new(|_| grant("synthetic-token", 3600, None)));
    let shown = Arc::new(Mutex::new(None));
    let pages = Arc::clone(&shown);
    let browser = sign_in(
        &http,
        Arc::new(move |address| {
            let page = Url::parse(&address).unwrap();
            *pages.lock().unwrap() = Some(page.clone());
            Box::pin(async move {
                let state = field(&page, "state").unwrap();
                let valid = format!("state={state}&code=synthetic%2Bcode");
                // A browser can open a connection and send nothing.
                let port = Url::parse(&field(&page, "redirect_uri").unwrap())
                    .unwrap()
                    .port()
                    .unwrap();
                let _idle = TcpStream::connect(("127.0.0.1", port)).await?;
                for (method, target, form) in [
                    ("GET", &*format!("/?{valid}"), ""),
                    ("POST", "/other", &*valid),
                    ("POST", "/", "state=forged&error=access_denied"),
                    ("POST", "/", "error=access_denied"),
                    ("POST", "/", "code=forged"),
                    ("POST", "/", &*format!("state=forged&{valid}")),
                    ("POST", "/", &*"x".repeat(100_000)),
                ] {
                    // An oversized request can also end with a reset.
                    match send(&page, method, target, form).await {
                        Ok(answer) => assert!(answer.starts_with("HTTP/1.1 400 "), "{answer}"),
                        Err(_) => assert!(form.len() > 64 * 1024),
                    }
                }
                let answer = send(&page, "POST", "/", &valid).await?;
                assert!(answer.starts_with("HTTP/1.1 200 ") && !answer.contains("synthetic"));
                Ok(())
            })
        }),
    );
    let access = browser.token(SCOPE).await.ok().unwrap();
    assert_eq!(access.value, "synthetic-token");

    let page = shown.lock().unwrap().take().unwrap();
    let shown = |name| field(&page, name).unwrap_or_else(|| panic!("{name}"));
    assert!(
        page.as_str()
            .starts_with("https://login.example/organizations/oauth2/v2.0/authorize?")
    );
    assert_eq!(shown("client_id"), "04b07795-8ddb-461a-bbee-02f9e1bf7b46");
    assert_eq!(shown("response_type"), "code");
    assert_eq!(shown("response_mode"), "form_post");
    assert_eq!(shown("code_challenge_method"), "S256");
    assert!(shown("scope").starts_with(SCOPE));
    let sent = http.sent.lock().unwrap();
    let [exchange] = &sent[..] else {
        panic!("one token request");
    };
    assert_eq!(
        exchange.url.as_str(),
        "https://login.example/organizations/oauth2/v2.0/token"
    );
    let verifier = exchange.field("code_verifier").unwrap();
    assert!(!page.as_str().contains(&verifier));
    assert_eq!(
        URL_SAFE_NO_PAD.encode(digest::digest(&digest::SHA256, verifier.as_bytes())),
        shown("code_challenge")
    );
    assert_eq!(exchange.field("code").unwrap(), "synthetic+code");
    assert_eq!(
        exchange.field("redirect_uri").unwrap(),
        shown("redirect_uri")
    );
}

/// A user who answers each page with the given fields after the state.
fn user(answer: &'static str, opened: Arc<Mutex<usize>>) -> Open {
    Arc::new(move |address| {
        *opened.lock().unwrap() += 1;
        Box::pin(async move {
            let page = Url::parse(&address).unwrap();
            let form = format!("state={}&{answer}", field(&page, "state").unwrap());
            send(&page, "POST", "/", &form).await.map(drop)
        })
    })
}

#[tokio::test]
async fn a_session_refreshes_and_opens_the_browser_only_when_that_fails() {
    let http = Arc::new(Endpoint::new({
        let refreshes = Mutex::new(0);
        move |sent| match &*sent.field("grant_type").unwrap() {
            "authorization_code" => grant("signed-in", 3600, Some("refresh-1")),
            "refresh_token" => {
                let mut refreshes = refreshes.lock().unwrap();
                *refreshes += 1;
                let expected = if *refreshes == 1 {
                    "refresh-1"
                } else {
                    "refresh-2"
                };
                assert_eq!(sent.field("refresh_token").unwrap(), expected);
                match *refreshes {
                    // The first token ends at once. The next answer keeps the refresh token.
                    1 => grant("refreshed-1", 0, Some("refresh-2")),
                    2 => grant("refreshed-2", 0, None),
                    _ => Some((400, PRIVATE.into())),
                }
            }
            other => panic!("{other}"),
        }
    }));
    let opened = Arc::new(Mutex::new(0));
    let browser = sign_in(&http, user("code=synthetic-code", Arc::clone(&opened)));
    for (scope, value, windows, requests) in [
        (SCOPE, "signed-in", 1, 1),
        (SCOPE, "signed-in", 1, 1),
        (OTHER, "refreshed-1", 1, 2),
        (OTHER, "refreshed-2", 1, 3),
        (OTHER, "signed-in", 2, 5),
    ] {
        assert_eq!(browser.token(scope).await.ok().unwrap().value, value);
        assert_eq!((*opened.lock().unwrap(), http.count()), (windows, requests));
    }
}

#[tokio::test]
async fn refused_sign_ins_do_not_repeat_the_answer() {
    for (answer, status, body, requests) in [
        (
            "error=access_denied&error_description=synthetic-private&code=x",
            200,
            "",
            0,
        ),
        ("other=synthetic-private", 200, "", 0),
        ("code=synthetic-private", 400, PRIVATE, 1),
        ("code=synthetic-private", 200, PRIVATE, 1),
    ] {
        let http = Arc::new(Endpoint::new(move |_| Some((status, body.into()))));
        let browser = sign_in(&http, user(answer, Arc::default()));
        let failure = browser.token(SCOPE).await.err().unwrap();
        assert!(!failure.reason.contains(PRIVATE), "{failure:?}");
        assert_eq!(http.count(), requests, "{answer}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_missing_browser_or_user_ends_the_sign_in() {
    let http = Arc::new(Endpoint::new(|_| panic!("token request without a code")));
    let missing: Open = Arc::new(|_| Box::pin(async { Err(io::Error::other(PRIVATE)) }));
    // The paused clock moves to the time limit when nobody answers the page.
    let absent: Open = Arc::new(|_| Box::pin(async { Ok(()) }));
    for (open, expected) in [(missing, "browser"), (absent, "in time")] {
        let failure = sign_in(&http, open).token(SCOPE).await.err().unwrap();
        assert!(failure.reason.contains(expected), "{failure:?}");
        assert!(!failure.reason.contains(PRIVATE), "{failure:?}");
    }
}
