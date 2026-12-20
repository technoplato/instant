//! File storage, against an HTTP server on loopback that records what it is
//! sent. The routes and headers are the server's
//! (`server/src/instant/storage/routes.clj`) and the TypeScript client's
//! (`client/packages/core/src/StorageAPI.ts`).

use instant_client::storage::{Storage, UploadOpts, UploadProgress};
use instant_client::{ClientError, ConnectionConfig, WriteFailure};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// One request the server received.
#[derive(Debug, Clone, Default)]
struct Seen {
    method: String,
    target: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

/// A server that answers every request with `status` and `body`.
async fn serve(status: u16, body: &'static str) -> (String, Arc<Mutex<Vec<Seen>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let seen: Arc<Mutex<Vec<Seen>>> = Arc::default();
    let record = seen.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else { return };
            let record = record.clone();
            tokio::spawn(async move {
                let mut buffer = Vec::new();
                let head_end = loop {
                    let mut chunk = [0u8; 4096];
                    let n = socket.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    buffer.extend_from_slice(&chunk[..n]);
                    if let Some(at) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
                        break at + 4;
                    }
                };
                let head = String::from_utf8_lossy(&buffer[..head_end]).to_string();
                let mut lines = head.split("\r\n");
                let mut request_line = lines.next().unwrap_or_default().split(' ');
                let mut request = Seen {
                    method: request_line.next().unwrap_or_default().to_string(),
                    target: request_line.next().unwrap_or_default().to_string(),
                    ..Seen::default()
                };
                for line in lines {
                    if let Some((name, value)) = line.split_once(':') {
                        request
                            .headers
                            .insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
                    }
                }
                let length: usize = request
                    .headers
                    .get("content-length")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);
                let mut received = buffer[head_end..].to_vec();
                while received.len() < length {
                    let mut chunk = [0u8; 4096];
                    let n = socket.read(&mut chunk).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    received.extend_from_slice(&chunk[..n]);
                }
                request.body = received;
                record.lock().unwrap().push(request);
                let reply = format!(
                    "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(reply.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    (base, seen)
}

fn storage(base: &str) -> Storage {
    Storage::with_api_uri("app-1", base, Some("refresh-token-1"))
}

#[tokio::test]
async fn an_upload_is_one_put_with_the_file_as_its_body() {
    let (base, seen) = serve(200, r#"{"data":{"id":"file-1"}}"#).await;
    let result = storage(&base)
        .upload_file(
            "photos/cat.png",
            b"png bytes".to_vec(),
            Some(UploadOpts {
                content_type: Some("image/png".into()),
                content_disposition: Some("attachment; filename=\"cat.png\"".into()),
            }),
        )
        .await
        .expect("uploaded");
    assert_eq!(result.id, "file-1");

    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1, "one request, not a signed link and then a second");
    let request = &seen[0];
    assert_eq!((request.method.as_str(), request.target.as_str()), ("PUT", "/storage/upload"));
    assert_eq!(request.body, b"png bytes");
    // The app is named twice: some proxies drop a header with an underscore.
    assert_eq!(request.headers["app-id"], "app-1");
    assert_eq!(request.headers["app_id"], "app-1");
    assert_eq!(request.headers["path"], "photos/cat.png");
    assert_eq!(request.headers["authorization"], "Bearer refresh-token-1");
    assert_eq!(request.headers["content-type"], "image/png");
    assert_eq!(
        request.headers["content-disposition"],
        "attachment; filename=\"cat.png\""
    );
}

#[tokio::test]
async fn an_upload_from_a_file_sends_its_bytes_with_their_length_and_reports_progress() {
    let (base, seen) = serve(200, r#"{"data":{"id":"file-2"}}"#).await;
    let source = std::env::temp_dir().join(format!("instant-upload-{}.bin", std::process::id()));
    let bytes: Vec<u8> = (0..300_000u32).map(|n| (n % 251) as u8).collect();
    std::fs::write(&source, &bytes).unwrap();

    let reports: Arc<Mutex<Vec<UploadProgress>>> = Arc::default();
    let sink = reports.clone();
    let result = storage(&base)
        .upload_from_file("audio/part-1.m4s", &source, None, move |progress| {
            sink.lock().unwrap().push(progress);
        })
        .await
        .expect("uploaded");
    assert_eq!(result.id, "file-2");

    let seen = seen.lock().unwrap();
    assert_eq!(seen[0].headers["content-length"], "300000");
    assert_eq!(seen[0].body, bytes);
    let reports = reports.lock().unwrap();
    assert!(reports.len() >= 2, "more than one report for 300 kB: {}", reports.len());
    assert!(reports.windows(2).all(|w| w[0].sent <= w[1].sent));
    assert_eq!(reports.last().unwrap().sent, 300_000);
    assert!(reports.iter().all(|r| r.total == 300_000));
    let _ = std::fs::remove_file(&source);
}

#[tokio::test]
async fn a_delete_names_the_file_in_the_query() {
    let (base, seen) = serve(200, r#"{"data":{"id":"file-1"}}"#).await;
    let deleted = storage(&base).delete("photos/my cat.png").await.unwrap();
    assert_eq!(deleted.as_deref(), Some("file-1"));
    let seen = seen.lock().unwrap();
    assert_eq!(seen[0].method, "DELETE");
    assert_eq!(
        seen[0].target,
        "/storage/files?app_id=app-1&filename=photos%2Fmy%20cat.png"
    );
    assert_eq!(seen[0].headers["authorization"], "Bearer refresh-token-1");
}

#[tokio::test]
async fn a_delete_of_a_file_that_is_not_there_says_so() {
    let (base, _seen) = serve(200, r#"{"data":{"id":null}}"#).await;
    assert_eq!(storage(&base).delete("missing.png").await.unwrap(), None);
}

#[tokio::test]
async fn an_upload_a_permission_rule_refuses_says_which_kind_of_failure_it_is() {
    let (base, _seen) = serve(
        400,
        r#"{"type":"permission-denied","message":"Permission denied: not perms-pass?"}"#,
    )
    .await;
    let error = storage(&base)
        .upload_file("private/x.png", vec![1], None)
        .await
        .expect_err("refused");
    match error {
        ClientError::Http {
            status,
            server_type,
            message,
        } => {
            assert_eq!(status, 400);
            assert_eq!(server_type.as_deref(), Some("permission-denied"));
            assert!(message.contains("Permission denied"));
            assert_eq!(
                WriteFailure::classify(Some(status as i64), server_type.as_deref()),
                WriteFailure::PermissionDenied
            );
        }
        other => panic!("not an HTTP refusal: {other:?}"),
    }
}

#[tokio::test]
async fn a_download_link_is_asked_for_by_path_and_the_file_fetched_to_disk() {
    let (base, seen) = serve(200, r#"{"data":"https://files.example/signed?x=1"}"#).await;
    let link = storage(&base).download_url("photos/cat.png").await.unwrap();
    assert_eq!(link, "https://files.example/signed?x=1");
    assert_eq!(
        seen.lock().unwrap()[0].target,
        "/storage/signed-download-url?app_id=app-1&filename=photos%2Fcat.png"
    );

    // Fetching a link writes the bytes to a file.
    let (files, _) = serve(200, "the file's bytes").await;
    let dest = std::env::temp_dir().join(format!("instant-download-{}.bin", std::process::id()));
    let written = storage(&base)
        .download_to_file(&format!("{files}/signed"), &dest)
        .await
        .unwrap();
    assert_eq!(written, 16);
    assert_eq!(std::fs::read(&dest).unwrap(), b"the file's bytes");
    let _ = std::fs::remove_file(&dest);
}

#[tokio::test]
async fn storage_for_a_connection_talks_to_that_connections_server() {
    let (base, seen) = serve(200, r#"{"data":{"id":"file-3"}}"#).await;
    let socket = format!("{}/runtime/session", base.replace("http://", "ws://"));
    let config = ConnectionConfig::user("app-1", "refresh-token-1").with_ws_uri(&socket);
    Storage::for_connection(&config)
        .upload_file("a.txt", b"a".to_vec(), None)
        .await
        .expect("uploaded to the connection's own server");
    assert_eq!(seen.lock().unwrap().len(), 1);
}
