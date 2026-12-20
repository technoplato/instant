//! File storage: upload, delete, and download.
//!
//! ```text
//!   upload_file / upload_from_file ──▶ PUT    {api}/storage/upload
//!                                       headers: app-id, app_id, path,
//!                                       authorization, content-type,
//!                                       content-disposition; body: the file
//!   delete        ──▶ DELETE {api}/storage/files?app_id=..&filename=..
//!   download_url  ──▶ GET    {api}/storage/signed-download-url?app_id=..&filename=..
//!   download_to_file ──▶ GET the link, written to a file as it arrives
//! ```
//!
//! The routes are the server's (`server/src/instant/storage/routes.clj`) and
//! the requests are the TypeScript client's (`StorageAPI.ts`), header for
//! header. The app is named in two headers, `app-id` and `app_id`: some
//! proxies drop a header with an underscore, and the server reads either.
//!
//! A file's row is in the `$files` namespace once it is uploaded; a query for
//! `$files` returns its `url`. `download_url` asks for a link by path without
//! a query.
//!
//! A refused request is an [`ClientError::Http`] carrying the server's status
//! and error type, which [`crate::WriteFailure::classify`] reads the same way
//! it reads a refused write: a permission rule, an invalid request, or a
//! failure worth trying again.

use crate::connection::ConnectionConfig;
use crate::error::{ClientError, Result};
use futures_util::StreamExt;
use serde_json::Value;
use std::path::Path;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const DEFAULT_API_URI: &str = "https://api.instantdb.com";

/// How much of a file is read and sent at a time by `upload_from_file`.
const UPLOAD_CHUNK: usize = 64 * 1024;

/// Client-side storage handle for file upload and download.
pub struct Storage {
    app_id: String,
    api_uri: String,
    http: reqwest::Client,
    /// The signed-in user's token. Without one the server treats the request
    /// as a guest's, and the app's rules for `$files` decide.
    refresh_token: Option<String>,
}

/// Options for file upload.
#[derive(Debug, Clone, Default)]
pub struct UploadOpts {
    pub content_type: Option<String>,
    pub content_disposition: Option<String>,
}

/// A file the server stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadResult {
    /// The id of the file's row in `$files`.
    pub id: String,
}

/// How far an upload from a file has got.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UploadProgress {
    /// Bytes handed to the connection so far.
    pub sent: u64,
    /// The file's size.
    pub total: u64,
}

fn encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

impl Storage {
    /// A handle for Instant Cloud. For any other server use
    /// [`Storage::for_connection`] or [`Storage::with_api_uri`].
    pub fn new(app_id: &str, refresh_token: Option<&str>) -> Self {
        Self::with_api_uri(app_id, DEFAULT_API_URI, refresh_token)
    }

    /// A handle for the server at `api_uri`.
    pub fn with_api_uri(app_id: &str, api_uri: &str, refresh_token: Option<&str>) -> Self {
        Self {
            app_id: app_id.to_string(),
            api_uri: api_uri.trim_end_matches('/').to_string(),
            http: reqwest::Client::new(),
            refresh_token: refresh_token.map(|s| s.to_string()),
        }
    }

    /// A handle for the server a connection talks to, as its user. A client
    /// of its own Instant server uploads there, never to Instant Cloud.
    pub fn for_connection(config: &ConnectionConfig) -> Self {
        Self::with_api_uri(
            &config.app_id,
            &config.api_uri(),
            config.refresh_token.as_deref(),
        )
    }

    fn upload_request(&self, path: &str, opts: &UploadOpts) -> reqwest::RequestBuilder {
        let mut request = self
            .http
            .put(format!("{}/storage/upload", self.api_uri))
            .header("app-id", &self.app_id)
            .header("app_id", &self.app_id)
            .header("path", path)
            .header(
                "content-type",
                opts.content_type
                    .as_deref()
                    .unwrap_or("application/octet-stream"),
            );
        if let Some(token) = &self.refresh_token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        if let Some(disposition) = &opts.content_disposition {
            request = request.header("content-disposition", disposition);
        }
        request
    }

    /// Upload `data` to `path`. A file already at that path is replaced.
    pub async fn upload_file(
        &self,
        path: &str,
        data: Vec<u8>,
        opts: Option<UploadOpts>,
    ) -> Result<UploadResult> {
        let opts = opts.unwrap_or_default();
        let body = Self::answer(self.upload_request(path, &opts).body(data).send().await).await?;
        Self::uploaded(&body)
    }

    /// Upload the file at `source` to `path`, reading it a piece at a time,
    /// so a file larger than memory can be sent. `progress` is called as the
    /// pieces are handed to the connection.
    pub async fn upload_from_file(
        &self,
        path: &str,
        source: impl AsRef<Path>,
        opts: Option<UploadOpts>,
        mut progress: impl FnMut(UploadProgress) + Send + 'static,
    ) -> Result<UploadResult> {
        let opts = opts.unwrap_or_default();
        let file = tokio::fs::File::open(source.as_ref())
            .await
            .map_err(|e| ClientError::Other(format!("cannot open the file to upload: {e}")))?;
        let total = file
            .metadata()
            .await
            .map_err(|e| ClientError::Other(format!("cannot read the file's size: {e}")))?
            .len();
        let pieces = futures_util::stream::unfold((file, 0u64), move |(mut file, sent)| {
            let mut piece = vec![0u8; UPLOAD_CHUNK];
            async move {
                match file.read(&mut piece).await {
                    Ok(0) => None,
                    Ok(n) => {
                        piece.truncate(n);
                        Some((Ok((piece, sent + n as u64)), (file, sent + n as u64)))
                    }
                    Err(e) => Some((Err(e), (file, sent))),
                }
            }
        })
        .map(move |piece| {
            piece.map(|(bytes, sent)| {
                progress(UploadProgress { sent, total });
                bytes
            })
        });
        let request = self
            .upload_request(path, &opts)
            // The server reads the size from this header; a streamed body
            // would otherwise be sent without one.
            .header("content-length", total)
            .body(reqwest::Body::wrap_stream(pieces));
        let body = Self::answer(request.send().await).await?;
        Self::uploaded(&body)
    }

    fn uploaded(body: &Value) -> Result<UploadResult> {
        body.get("data")
            .and_then(|d| d.get("id"))
            .and_then(Value::as_str)
            .map(|id| UploadResult { id: id.to_string() })
            .ok_or_else(|| {
                ClientError::Other(format!("the upload's answer names no file id: {body}"))
            })
    }

    /// Delete the file at `path`. Returns the id of the file that was
    /// removed, or `None` when there was none there.
    pub async fn delete(&self, path: &str) -> Result<Option<String>> {
        let url = format!(
            "{}/storage/files?app_id={}&filename={}",
            self.api_uri,
            encode(&self.app_id),
            encode(path)
        );
        let body = Self::answer(self.authorized(self.http.delete(url)).send().await).await?;
        Ok(body
            .get("data")
            .and_then(|d| d.get("id"))
            .and_then(Value::as_str)
            .map(String::from))
    }

    /// A link the file at `path` can be downloaded from, for a while.
    pub async fn download_url(&self, path: &str) -> Result<String> {
        let url = format!(
            "{}/storage/signed-download-url?app_id={}&filename={}",
            self.api_uri,
            encode(&self.app_id),
            encode(path)
        );
        let body = Self::answer(self.authorized(self.http.get(url)).send().await).await?;
        body.get("data")
            .and_then(Value::as_str)
            .map(String::from)
            .ok_or_else(|| ClientError::Other(format!("the answer holds no link: {body}")))
    }

    /// Fetch `url` (a file's link) into the file at `dest`, written as it
    /// arrives. Returns how many bytes were written.
    pub async fn download_to_file(&self, url: &str, dest: impl AsRef<Path>) -> Result<u64> {
        let response = self
            .http
            .get(url)
            .send()
            .await
            .map_err(|e| ClientError::Other(format!("the download failed: {e}")))?;
        if !response.status().is_success() {
            return Err(ClientError::Http {
                status: response.status().as_u16(),
                server_type: None,
                message: "the file's link was refused".into(),
            });
        }
        let mut file = tokio::fs::File::create(dest.as_ref())
            .await
            .map_err(|e| ClientError::Other(format!("cannot create the file: {e}")))?;
        let mut written = 0u64;
        let mut pieces = response.bytes_stream();
        while let Some(piece) = pieces.next().await {
            let piece = piece.map_err(|e| ClientError::Other(format!("the download broke off: {e}")))?;
            file.write_all(&piece)
                .await
                .map_err(|e| ClientError::Other(format!("cannot write the file: {e}")))?;
            written += piece.len() as u64;
        }
        file.flush()
            .await
            .map_err(|e| ClientError::Other(format!("cannot write the file: {e}")))?;
        Ok(written)
    }

    fn authorized(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        let request = request.header("content-type", "application/json");
        match &self.refresh_token {
            Some(token) => request.header("authorization", format!("Bearer {token}")),
            None => request,
        }
    }

    /// The JSON of a successful answer, or the server's refusal with its
    /// status and error type.
    async fn answer(sent: reqwest::Result<reqwest::Response>) -> Result<Value> {
        let response =
            sent.map_err(|e| ClientError::Other(format!("the storage request failed: {e}")))?;
        let status = response.status();
        let body: Value = response.json().await.unwrap_or(Value::Null);
        if status.is_success() {
            return Ok(body);
        }
        Err(ClientError::Http {
            status: status.as_u16(),
            server_type: body.get("type").and_then(Value::as_str).map(String::from),
            message: body
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("the server refused the request")
                .to_string(),
        })
    }
}
