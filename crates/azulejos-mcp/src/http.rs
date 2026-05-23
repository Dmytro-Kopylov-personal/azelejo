//! Drive the axum control-plane router via `tower::ServiceExt::oneshot`.

use axum::body::Body;
use axum::http::{header::CONTENT_TYPE, Request, StatusCode};
use http_body_util::BodyExt;
use tower::util::ServiceExt;

pub async fn call_bytes(
    app: axum::Router,
    method: &str,
    uri: impl AsRef<str>,
    body: Option<Vec<u8>>,
    content_type: Option<&str>,
) -> Result<(StatusCode, Vec<u8>), String> {
    let mut req = Request::builder().method(method).uri(uri.as_ref());
    if let Some(ct) = content_type {
        req = req.header(CONTENT_TYPE, ct);
    }
    let req = req
        .body(body.map(Body::from).unwrap_or_else(Body::empty))
        .map_err(|e| e.to_string())?;

    let resp = app
        .oneshot(req)
        .await
        .map_err(|e| format!("routing error: {e}"))?;
    let status = resp.status();
    let bytes = resp
        .into_body()
        .collect()
        .await
        .map_err(|e| e.to_string())?
        .to_bytes();
    Ok((status, bytes.to_vec()))
}

pub async fn call_json_response(
    app: axum::Router,
    method: &str,
    uri: impl AsRef<str>,
    body: Option<Vec<u8>>,
    content_type: Option<&str>,
) -> Result<(StatusCode, serde_json::Value), String> {
    let (status, bytes) = call_bytes(app, method, uri, body, content_type).await?;
    if bytes.is_empty() {
        return Ok((status, serde_json::json!({})));
    }
    let v = serde_json::from_slice(&bytes).map_err(|e| {
        format!(
            "invalid JSON response: {e}; prefix {}",
            String::from_utf8_lossy(&bytes[..bytes.len().min(256)])
        )
    })?;
    Ok((status, v))
}
