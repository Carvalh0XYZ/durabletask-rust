//! Sign in a user in the system browser with an authorization code and PKCE.
//! Tokens stay in the memory of this process.
use super::provider::{Access, Failure, Provider, valid_tenant};
use azure_core::http::{HttpClient, Method, Request, Url};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ring::{
    digest,
    rand::{SecureRandom as _, SystemRandom},
};
use std::{
    collections::HashMap,
    io,
    net::Ipv4Addr,
    pin::{Pin, pin},
    process::Stdio,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use subtle::ConstantTimeEq as _;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream},
    process::Command,
    sync::Mutex,
    task::JoinSet,
    time::timeout,
};

/// The public client that Azure developer tools use.
const DEVELOPER_CLIENT: &str = "04b07795-8ddb-461a-bbee-02f9e1bf7b46";
/// Any tenant for work and school accounts.
const ORGANIZATIONS: &str = "organizations";
const SIGN_IN_LIMIT: Duration = Duration::from_secs(300);
const CONNECTION_LIMIT: Duration = Duration::from_secs(10);
const MAX_CONNECTIONS: usize = 32;
const MAX_REQUEST: usize = 64 * 1024;
/// Replace a token this many seconds before it ends.
const REFRESH_BEFORE: u64 = 300;

type Opening = Pin<Box<dyn Future<Output = io::Result<()>> + Send>>;
pub(super) type Open = Arc<dyn Fn(String) -> Opening + Send + Sync>;

/// Show the address in the default browser of the system.
pub(super) async fn open_browser(address: String) -> io::Result<()> {
    let programs: &[(&str, &[&str])] = if cfg!(windows) {
        &[("rundll32.exe", &["url.dll,FileProtocolHandler"])]
    } else if cfg!(target_os = "macos") {
        &[("open", &[])]
    } else {
        &[
            ("xdg-open", &[]),
            ("x-www-browser", &[]),
            ("www-browser", &[]),
        ]
    };
    for (program, args) in programs {
        let status = Command::new(program)
            .args(*args)
            .arg(&address)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
        match status {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
            // The Windows helper has no usable exit code.
            Ok(status) if status.success() || cfg!(windows) => return Ok(()),
            Ok(_) => return Err(io::Error::other("the browser command failed")),
        }
    }
    Err(io::ErrorKind::NotFound.into())
}

#[derive(serde::Deserialize)]
struct Grant {
    access_token: String,
    expires_in: u64,
    refresh_token: Option<String>,
}

#[derive(Default)]
struct Session {
    refresh_token: Option<String>,
    /// Access token and end in Unix seconds for each scope.
    tokens: HashMap<String, (String, u64)>,
}

impl Session {
    fn keep(&mut self, scope: &str, grant: Grant) -> Access {
        let expires_on = now().saturating_add(grant.expires_in);
        if grant.refresh_token.is_some() {
            self.refresh_token = grant.refresh_token;
        }
        self.tokens
            .insert(scope.into(), (grant.access_token.clone(), expires_on));
        Access {
            value: grant.access_token,
            expires_on,
        }
    }
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

fn random() -> Result<String, Failure> {
    let mut bytes = [0; 32];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| Failure::refused("no random data"))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

pub(super) struct Browser {
    tenant_url: Url,
    client: String,
    http: Arc<dyn HttpClient>,
    open: Open,
    session: Mutex<Session>,
}

impl Browser {
    /// `authority` is an HTTPS origin. Empty identity fields select the
    /// developer client and any work or school tenant.
    pub(super) fn new(
        authority: &str,
        mut tenant: String,
        mut client: String,
        http: Arc<dyn HttpClient>,
        open: Open,
    ) -> Result<Self, Failure> {
        if tenant.is_empty() {
            tenant = ORGANIZATIONS.into();
        }
        if client.is_empty() {
            client = DEVELOPER_CLIENT.into();
        }
        // AD FS has other endpoints.
        if !valid_tenant(&tenant) || tenant.eq_ignore_ascii_case("adfs") {
            return Err(Failure::refused("invalid tenant ID"));
        }
        let tenant_url = Url::parse(authority)
            .and_then(|url| url.join(&format!("/{tenant}/oauth2/v2.0/")))
            .ok()
            .filter(|url| url.scheme() == "https")
            .ok_or_else(|| Failure::refused("authority host must be an HTTPS origin"))?;
        Ok(Self {
            tenant_url,
            client,
            http,
            open,
            session: Mutex::default(),
        })
    }

    fn endpoint(&self, name: &str, fields: &[(&str, &str)]) -> Result<Url, Failure> {
        let mut url = self
            .tenant_url
            .join(name)
            .map_err(|_| Failure::refused("invalid authority host"))?;
        url.query_pairs_mut().extend_pairs(fields);
        Ok(url)
    }

    async fn sign_in(&self, scope: &str) -> Result<Grant, Failure> {
        let unavailable = |_| Failure::refused("the local sign-in listener could not start");
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .map_err(unavailable)?;
        let port = listener.local_addr().map_err(unavailable)?.port();
        // The registration of the application contains this name, not the IP.
        let redirect = format!("http://localhost:{port}");
        let (state, verifier) = (random()?, random()?);
        let challenge =
            URL_SAFE_NO_PAD.encode(digest::digest(&digest::SHA256, verifier.as_bytes()));
        let scopes = all_scopes(scope);
        let page = self.endpoint(
            "authorize",
            &[
                ("client_id", &self.client),
                ("response_type", "code"),
                ("response_mode", "form_post"),
                ("redirect_uri", &redirect),
                ("scope", &scopes),
                ("state", &state),
                ("code_challenge", &challenge),
                ("code_challenge_method", "S256"),
                ("prompt", "select_account"),
            ],
        )?;
        let code = receive(listener, state, (self.open)(page.into())).await?;
        self.redeem(&[
            ("grant_type", "authorization_code"),
            ("code", &code),
            ("code_verifier", &verifier),
            ("redirect_uri", &redirect),
            ("client_id", &self.client),
            ("scope", &scopes),
        ])
        .await
    }

    async fn redeem(&self, fields: &[(&str, &str)]) -> Result<Grant, Failure> {
        let mut url = self.endpoint("token", fields)?;
        // Move the encoded fields from the address to the body.
        let form = url.query().unwrap_or_default().to_owned();
        url.set_query(None);
        let mut request = Request::new(url, Method::Post);
        request.insert_header("content-type", "application/x-www-form-urlencoded");
        request.insert_header("accept", "application/json");
        request.set_body(form);
        let failed = || Failure::refused("the token request failed");
        let response = self
            .http
            .execute_request(&request)
            .await
            .map_err(|_| failed())?;
        if !response.status().is_success() {
            return Err(failed());
        }
        let response = response
            .try_into_raw_response()
            .await
            .map_err(|_| failed())?;
        serde_json::from_slice::<Grant>(response.body())
            .ok()
            .filter(|grant| !grant.access_token.is_empty())
            .ok_or_else(failed)
    }
}

fn all_scopes(scope: &str) -> String {
    format!("{scope} openid offline_access profile")
}

#[tonic::async_trait]
impl Provider for Browser {
    async fn token(&self, scope: &str) -> Result<Access, Failure> {
        // One sign-in at a time. Later callers use its result.
        let mut session = self.session.lock().await;
        if let Some((value, expires_on)) = session.tokens.get(scope)
            && *expires_on > now().saturating_add(REFRESH_BEFORE)
        {
            return Ok(Access {
                value: value.clone(),
                expires_on: *expires_on,
            });
        }
        if let Some(refresh_token) = &session.refresh_token {
            let grant = self
                .redeem(&[
                    ("grant_type", "refresh_token"),
                    ("refresh_token", refresh_token),
                    ("client_id", &self.client),
                    ("scope", &all_scopes(scope)),
                ])
                .await;
            if let Ok(grant) = grant {
                return Ok(session.keep(scope, grant));
            }
        }
        let grant = timeout(SIGN_IN_LIMIT, self.sign_in(scope))
            .await
            .map_err(|_| Failure::refused("the sign-in did not finish in time"))??;
        // The user can select another account. Drop the tokens of the old one.
        *session = Session::default();
        Ok(session.keep(scope, grant))
    }
}

/// Wait for the one request that carries the expected state. A browser can open
/// idle connections, so each connection has its own task and time limit.
async fn receive(
    listener: TcpListener,
    state: String,
    opening: Opening,
) -> Result<String, Failure> {
    let state: Arc<str> = state.into();
    let mut opening = pin!(opening);
    let mut opened = false;
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            result = &mut opening, if !opened => {
                result.map_err(|_| Failure::refused("no browser could be opened"))?;
                opened = true;
            }
            connection = listener.accept(), if connections.len() < MAX_CONNECTIONS => {
                let (stream, _) = connection
                    .map_err(|_| Failure::refused("the local sign-in listener failed"))?;
                connections.spawn(answer(stream, Arc::clone(&state)));
            }
            Some(result) = connections.join_next() => {
                if let Ok(Some(outcome)) = result {
                    return outcome;
                }
            }
        }
    }
}

/// Returns nothing for a request that is not the callback.
async fn answer(mut stream: TcpStream, state: Arc<str>) -> Option<Result<String, Failure>> {
    let form = timeout(CONNECTION_LIMIT, read_form(&mut stream))
        .await
        .ok()
        .flatten();
    let outcome = form.and_then(|form| callback(&form, &state));
    let (status, text) = match &outcome {
        None => ("400 Bad Request", "This is not the answer to the sign-in."),
        Some(Ok(_)) => (
            "200 OK",
            "Return to the application. You can close this page.",
        ),
        Some(Err(_)) => ("200 OK", "The sign-in failed. Return to the application."),
    };
    let page = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain; charset=utf-8\r\nCache-Control: no-store\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{text}",
        text.len()
    );
    // The page is only for the user. The outcome stays valid without it.
    let _ = timeout(CONNECTION_LIMIT, async {
        stream.write_all(page.as_bytes()).await?;
        stream.shutdown().await
    })
    .await;
    outcome
}

/// Compare the state before any other field is read.
fn callback(form: &str, state: &str) -> Option<Result<String, Failure>> {
    let mut url = Url::parse("http://localhost").ok()?;
    url.set_query(Some(form));
    let single = |name: &str| {
        let mut values = url.query_pairs().filter(|(key, _)| key == name);
        let (_, value) = values.next()?;
        values.next().is_none().then(|| value.into_owned())
    };
    if !bool::from(single("state")?.as_bytes().ct_eq(state.as_bytes())) {
        return None;
    }
    if url.query_pairs().any(|(key, _)| key == "error") {
        return Some(Err(Failure::refused("the sign-in was refused")));
    }
    Some(
        single("code")
            .filter(|code| !code.is_empty())
            .ok_or_else(|| Failure::refused("the sign-in returned no code")),
    )
}

/// Read the body of a form request to the root path. Refuse all other requests.
async fn read_form(stream: &mut TcpStream) -> Option<String> {
    let mut request = Vec::new();
    let mut input = stream.take(MAX_REQUEST as u64);
    let body = loop {
        if let Some(end) = request.windows(4).position(|part| part == b"\r\n\r\n") {
            break end + 4;
        }
        if input.read_buf(&mut request).await.ok()? == 0 {
            return None;
        }
    };
    let head = std::str::from_utf8(&request[..body]).ok()?;
    let mut lines = head.split("\r\n");
    let mut target = lines.next()?.split(' ');
    let expected = (target.next(), target.next()) == (Some("POST"), Some("/"));
    let mut length = None;
    for (name, value) in lines.filter_map(|line| line.split_once(':')) {
        if name.eq_ignore_ascii_case("transfer-encoding") {
            return None;
        }
        if name.eq_ignore_ascii_case("content-length")
            && length
                .replace(value.trim().parse::<usize>().ok()?)
                .is_some()
        {
            return None;
        }
    }
    let end = body
        .checked_add(length.unwrap_or(0))
        .filter(|end| *end <= MAX_REQUEST)?;
    while request.len() < end {
        if input.read_buf(&mut request).await.ok()? == 0 {
            return None;
        }
    }
    // Refuse only now. An early close with unread data loses the answer.
    if !expected {
        return None;
    }
    String::from_utf8(request.get(body..end)?.to_vec()).ok()
}
