//! Replacements for the network and for developer tools.
use azure_core::{
    Bytes,
    http::{AsyncRawResponse, Body, HttpClient, Request, Url, headers::Headers},
};
use std::{fmt, sync::Mutex};

type Answer = dyn Fn(&Sent) -> Option<(u16, String)> + Send + Sync;

#[derive(Clone)]
pub(super) struct Sent {
    pub(super) url: Url,
    /// The value of the metadata header.
    pub(super) metadata: Option<String>,
    pub(super) form: String,
}

impl Sent {
    pub(super) fn field(&self, name: &str) -> Option<String> {
        let mut url = self.url.clone();
        url.set_query(Some(&self.form));
        field(&url, name)
    }
}

pub(super) fn field(url: &Url, name: &str) -> Option<String> {
    url.query_pairs()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
}

/// An endpoint that never answers when the function returns nothing.
pub(super) struct Endpoint {
    answer: Box<Answer>,
    pub(super) sent: Mutex<Vec<Sent>>,
}

impl Endpoint {
    pub(super) fn new(
        answer: impl Fn(&Sent) -> Option<(u16, String)> + Send + Sync + 'static,
    ) -> Self {
        Self {
            answer: Box::new(answer),
            sent: Mutex::default(),
        }
    }

    pub(super) fn count(&self) -> usize {
        self.sent.lock().unwrap().len()
    }
}

impl fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Endpoint")
    }
}

#[tonic::async_trait]
impl HttpClient for Endpoint {
    async fn execute_request(&self, request: &Request) -> azure_core::Result<AsyncRawResponse> {
        let form = match request.body() {
            Body::Bytes(bytes) => String::from_utf8_lossy(bytes).into_owned(),
            Body::SeekableStream(_) => panic!("unexpected stream"),
        };
        let sent = Sent {
            url: request.url().clone(),
            metadata: request
                .headers()
                .iter()
                .find(|(name, _)| name.as_str() == "metadata")
                .map(|(_, value)| value.as_str().to_owned()),
            form,
        };
        self.sent.lock().unwrap().push(sent.clone());
        match (self.answer)(&sent) {
            Some((status, body)) => Ok(AsyncRawResponse::from_bytes(
                status.into(),
                Headers::default(),
                Bytes::from(body),
            )),
            None => std::future::pending().await,
        }
    }
}
