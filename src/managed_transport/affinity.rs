//! Per-owner scheduler affinity, adapted from durabletask-go/durabletaskscheduler/cookies.go.
//! Only the SDK transport may tag attempts or supply peer evidence. Domain
//! attributes never broaden the destination beyond the exact pinned origin.

use anyhow::{Context as _, Result, ensure};
use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
};
use tonic::{
    codegen::http::{Uri, header::HeaderName},
    metadata::{AsciiMetadataValue, MetadataMap},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Peer {
    VerifiedTls,
    UnverifiedTls,
    Plaintext,
}

struct Owner {
    host: String,
    port: u16,
    tls: bool,
    parent: Option<String>,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    entries: Mutex<Vec<Cookie>>,
}

#[derive(Clone)]
pub(super) struct SchedulerCookies(Arc<Owner>);
pub(super) struct Tag(Arc<Owner>);
#[derive(Clone)]
pub(super) struct Attempt {
    owner: Arc<Owner>,
    method: String,
}

struct Cookie {
    name: String,
    value: String,
    domain: String,
    path: String,
    secure: bool,
    expires: Option<u64>,
}

fn endpoint(raw: &str) -> Result<Uri> {
    ensure!(
        !raw.contains(['@', '?', '#']),
        "invalid scheduler authority"
    );
    let uri: Uri = raw.parse()?;
    let host = uri.host().context("missing scheduler host")?;
    let authority = uri.authority().context("missing authority")?.as_str();
    ensure!(
        !host.is_empty() && matches!(uri.scheme_str(), Some("https" | "http")),
        "invalid scheduler scheme or host"
    );
    ensure!(
        authority == host || uri.port_u16().is_some(),
        "invalid scheduler port"
    );
    Ok(uri)
}

impl SchedulerCookies {
    /// A parent domain must be explicitly authorized by the deployment.
    /// Without one, accept host-only cookies and the exact host only.
    pub(super) fn new(
        raw: &str,
        parent: Option<&str>,
        clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    ) -> Result<Self> {
        let uri = endpoint(raw)?;
        ensure!(
            uri.path() == "/",
            "scheduler endpoint must not contain a path"
        );
        let host = uri
            .host()
            .context("missing scheduler host")?
            .to_ascii_lowercase();
        let tls = uri.scheme_str() == Some("https");
        let parent = parent.map(str::to_ascii_lowercase);
        if let Some(suffix) = &parent {
            ensure!(
                suffix.contains('.')
                    && suffix.split('.').all(|part| !part.is_empty())
                    && host.ends_with(&format!(".{suffix}"))
                    && host.parse::<std::net::IpAddr>().is_err(),
                "invalid scheduler cookie parent"
            );
        }
        Ok(Self(Arc::new(Owner {
            host,
            port: uri.port_u16().unwrap_or(if tls { 443 } else { 80 }),
            tls,
            parent,
            clock,
            entries: Mutex::new(Vec::new()),
        })))
    }

    pub(super) fn tag(&self) -> Tag {
        Tag(self.0.clone())
    }

    /// The gRPC credential audience always uses HTTPS, even for a plaintext
    /// emulator. Only the configured scheme and authenticated channel determine
    /// whether Secure cookies may be used. A rejected attempt has no write token.
    pub(super) fn request(
        &self,
        tag: Option<&Tag>,
        audience: &str,
        peer: Peer,
        method: &str,
        metadata: &mut MetadataMap,
    ) -> Option<Attempt> {
        let owner = &self.0;
        if !Arc::ptr_eq(owner, &tag?.0)
            || !matches!(
                (owner.tls, peer),
                (true, Peer::VerifiedTls) | (false, Peer::Plaintext)
            )
        {
            return None;
        }
        let actual = endpoint(audience).ok()?;
        if actual.scheme_str() != Some("https")
            || !actual.host()?.eq_ignore_ascii_case(&owner.host)
            || actual.port_u16().unwrap_or(443) != owner.port
            || !method.starts_with('/')
            || method.contains(['?', '#'])
        {
            return None;
        }
        let mut supplied = HashSet::new();
        for field in metadata.get_all("cookie").iter() {
            for pair in field.to_str().ok()?.split(';') {
                if let Some((name, _)) = pair.trim().split_once('=') {
                    supplied.insert(name.trim());
                }
            }
        }
        let now = (owner.clock)();
        let header = {
            let mut entries = owner.entries.lock().ok()?;
            entries.retain(|c| c.expires.is_none_or(|end| end > now));
            let mut matched: Vec<_> = entries
                .iter()
                .filter(|c| {
                    (!c.secure || owner.tls)
                        && !supplied.contains(c.name.as_str())
                        && c.matches(method)
                })
                .collect();
            matched.sort_by_key(|c| std::cmp::Reverse(c.path.len()));
            matched
                .into_iter()
                .map(|c| format!("{}={}", c.name, c.value))
                .collect::<Vec<_>>()
                .join("; ")
        };
        if !header.is_empty() {
            let mut value: AsciiMetadataValue = header.parse().ok()?;
            value.set_sensitive(true);
            metadata.append("cookie", value);
        }
        Some(Attempt {
            owner: owner.clone(),
            method: method.into(),
        })
    }
}

impl Attempt {
    /// Apply header and trailer updates in receipt order, including on errors.
    pub(super) fn observe(&self, metadata: &MetadataMap) {
        let now = (self.owner.clock)();
        let Ok(mut entries) = self.owner.entries.lock() else {
            return;
        };
        entries.retain(|c| c.expires.is_none_or(|expires| expires > now));
        for field in metadata.get_all("set-cookie").iter() {
            let Ok(raw) = field.to_str() else { continue };
            let Some(cookie) = Cookie::parse(raw, &self.owner, &self.method, now) else {
                continue;
            };
            let index = entries.iter().position(|c| {
                c.name == cookie.name && c.path == cookie.path && c.domain == cookie.domain
            });
            if cookie.expires.is_some_and(|end| end <= now) {
                if let Some(index) = index {
                    entries.remove(index);
                }
            } else if let Some(index) = index {
                entries[index] = cookie;
            } else {
                entries.push(cookie);
            }
        }
    }
}

impl Cookie {
    fn matches(&self, method: &str) -> bool {
        method.strip_prefix(&self.path).is_some_and(|rest| {
            rest.is_empty() || self.path.ends_with('/') || rest.starts_with('/')
        })
    }

    fn parse(raw: &str, owner: &Owner, method: &str, now: u64) -> Option<Self> {
        let mut fields = raw.split(';');
        let (name, value) = fields.next()?.trim().split_once('=')?;
        HeaderName::from_bytes(name.as_bytes()).ok()?;
        let unquoted = value
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .unwrap_or(value);
        if !unquoted
            .bytes()
            .all(|b| b.is_ascii_graphic() && !matches!(b, b'"' | b',' | b';' | b'\\'))
        {
            return None;
        }
        let default = method
            .rsplit_once('/')
            .map(|(path, _)| path)
            .filter(|path| !path.is_empty())
            .unwrap_or("/");
        let mut path = default;
        let mut domain = owner.host.clone();
        let mut secure = false;
        let mut expires = None;
        let mut max_age = None;
        for field in fields {
            let (key, arg) = field.trim().split_once('=').unwrap_or((field.trim(), ""));
            let arg = arg.trim();
            match key.trim().to_ascii_lowercase().as_str() {
                "secure" => secure = true,
                "domain" => {
                    domain = arg.strip_prefix('.').unwrap_or(arg).to_ascii_lowercase();
                    if domain != owner.host && Some(&domain) != owner.parent.as_ref() {
                        return None;
                    }
                }
                "path" if arg.starts_with('/') => path = arg,
                "max-age" => {
                    let seconds = arg.parse::<i64>().ok()?;
                    max_age = Some(if seconds <= 0 {
                        0
                    } else {
                        now.saturating_add(seconds as u64)
                    });
                }
                "expires" => {
                    let date = chrono::DateTime::parse_from_rfc2822(arg).ok()?;
                    expires = Some(date.timestamp().max(0) as u64);
                }
                _ => {}
            }
        }
        if secure && !owner.tls {
            return None;
        }
        Some(Self {
            name: name.into(),
            value: value.into(),
            domain,
            path: path.into(),
            secure,
            expires: max_age.or(expires),
        })
    }
}

impl SchedulerCookies {
    /// Wrap one SDK-owned attempt after caller metadata is complete. Pass the
    /// effective gRPC audience and transport evidence, never caller headers.
    /// Stream-opening metadata is available here. Subsequent stream trailers
    /// require the stream owner to retain the attempt until the stream ends.
    pub(super) async fn rpc<B, T>(
        &self,
        audience: &str,
        peer: Peer,
        method: &str,
        mut request: tonic::Request<B>,
        invoke: impl AsyncFnOnce(tonic::Request<B>) -> Result<tonic::Response<T>, tonic::Status>,
    ) -> Result<tonic::Response<T>, tonic::Status> {
        let attempt = self.request(
            Some(&self.tag()),
            audience,
            peer,
            method,
            request.metadata_mut(),
        );
        let mut result = invoke(request).await;
        if let Some(attempt) = attempt {
            match &mut result {
                Ok(response) => {
                    attempt.observe(response.metadata());
                    if matches!(
                        method.rsplit('/').next(),
                        Some("GetWorkItems" | "StreamInstanceHistory")
                    ) {
                        response.extensions_mut().insert(attempt);
                    }
                }
                Err(status) => attempt.observe(status.metadata()),
            }
        }
        result
    }
}

impl SchedulerCookies {
    /// Only pass the result of the SDK connector's verified_origin after
    /// connection. A custom or unverified transport gets no affinity state.
    pub(super) async fn sdk_rpc<B, T>(
        &self,
        verified: Option<&Uri>,
        method: &str,
        request: tonic::Request<B>,
        invoke: impl AsyncFnOnce(tonic::Request<B>) -> Result<tonic::Response<T>, tonic::Status>,
    ) -> Result<tonic::Response<T>, tonic::Status> {
        let Some(origin) = verified else {
            return invoke(request).await;
        };
        let Some(authority) = origin.authority() else {
            return invoke(request).await;
        };
        let peer = match origin.scheme_str() {
            Some("https") => Peer::VerifiedTls,
            Some("http") => Peer::Plaintext,
            _ => Peer::UnverifiedTls,
        };
        // gRPC audiences use HTTPS even for plaintext channels. Preserve the
        // effective port so an implicit HTTP port cannot become TLS port 443.
        let default_port = if peer == Peer::Plaintext && origin.port().is_none() {
            ":80"
        } else {
            ""
        };
        let audience = format!("https://{authority}{default_port}/TaskHubSidecarService");
        let path = format!("/TaskHubSidecarService/{method}");
        self.rpc(&audience, peer, &path, request, invoke).await
    }
}
