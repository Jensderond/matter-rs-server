//! `POST /ota-upload/<id>`: receives a firmware image for the ticket that
//! `initiate_ota_upload` gave out. Statuses and bodies are those of
//! matterjs-server.
//!
//! The image goes to a file as it arrives, never into memory as a whole.

use std::net::SocketAddr;
use std::time::Duration;

use axum::body::{Body, BodyDataStream};
use axum::extract::{ConnectInfo, Request, State};
use axum::http::{header, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures_util::StreamExt as _;
use serde_json::json;
use tokio::io::AsyncWriteExt as _;

use matter_rs_controller::api::CommandError;
use matter_rs_controller::ota::uploads::is_upload_id;
use matter_rs_wire::error::ServerErrorCode;

use crate::http::AppState;

/// A client that sends nothing for this long loses its slot.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// How long the rest of a refused body is read. Without that, the connection is
/// reset while the client is still sending, and it never gets to see why.
const DISCARD_TIMEOUT: Duration = Duration::from_secs(10);

pub async fn upload(State(state): State<AppState>, request: Request) -> Response {
    // As in matterjs-server, where the endpoint does not exist with --disable-ota.
    let Some(ota) = state.controller.ota() else { return StatusCode::NOT_FOUND.into_response() };
    if request.method() != Method::POST {
        return (StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, "POST")]).into_response();
    }
    if *state.shutdown.borrow() {
        return failure(StatusCode::SERVICE_UNAVAILABLE, "Server is shutting down");
    }
    let id = request.uri().path().strip_prefix("/ota-upload/").filter(|id| is_upload_id(id));
    let Some(id) = id else {
        return failure(StatusCode::NOT_FOUND, "Upload id missing; request one via the initiate_ota_upload command");
    };
    let peer = request.extensions().get::<ConnectInfo<SocketAddr>>().map(|info| info.0.ip());
    // Dropped before the answer is sent, so that the slot is free by the time the
    // client knows; or when the client hangs up, which drops this whole future.
    let upload = match ota.uploads.claim(id, peer) {
        Ok(upload) => upload,
        Err(e) => return refusal(e),
    };

    let limit = ota.uploads.max_size();
    let too_large = |body| {
        discard(body);
        let message = format!("Firmware image exceeds the {} MB limit", (limit + 512 * 1024) / (1024 * 1024));
        ([(header::CONNECTION, "close")], failure(StatusCode::PAYLOAD_TOO_LARGE, &message)).into_response()
    };
    let announced = request.headers().get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok());
    let mut body = request.into_body().into_data_stream();
    if announced.is_some_and(|size| size > limit) {
        return too_large(body);
    }

    match receive(&mut body, &upload.path, limit).await {
        Ok(()) => {}
        Err(Failure::TooLarge) => return too_large(body),
        Err(Failure::Client(e)) => {
            tracing::debug!("a firmware upload was cut off: {e}");
            return failure(StatusCode::BAD_REQUEST, "The upload was cut off");
        }
        Err(Failure::Storage(e)) => {
            tracing::warn!("cannot store a firmware upload: {e}");
            discard(body);
            return failure(StatusCode::INTERNAL_SERVER_ERROR, "Failed to store OTA image");
        }
    }

    let stored = tokio::task::spawn_blocking(move || ota.store_local(&upload.path)).await;
    match stored {
        Ok(Ok(version)) => {
            tracing::info!("received firmware {:#06x}/{:#06x} version {} ({})", version.vid, version.pid,
                           version.software_version, version.software_version_string);
            Json(version).into_response()
        }
        Ok(Err(e)) => refusal(CommandError::new(
            ServerErrorCode::OtaUploadError, format!("Failed to store OTA image: {e}"))),
        Err(e) => {
            tracing::error!("storing a firmware upload panicked: {e}");
            failure(StatusCode::INTERNAL_SERVER_ERROR, "Failed to store OTA image")
        }
    }
}

enum Failure {
    TooLarge,
    Client(String),
    Storage(std::io::Error),
}

async fn receive(body: &mut BodyDataStream, to: &std::path::Path, limit: u64) -> Result<(), Failure> {
    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        // Never through a file, or a link, that someone else put there first.
        .create_new(true)
        .mode(0o600)
        .open(to).await.map_err(Failure::Storage)?;
    let mut size = 0;
    loop {
        let chunk = match tokio::time::timeout(IDLE_TIMEOUT, body.next()).await {
            Err(_) => return Err(Failure::Client("nothing received for a while".into())),
            Ok(None) => break,
            Ok(Some(chunk)) => chunk.map_err(|e| Failure::Client(e.to_string()))?,
        };
        size += chunk.len() as u64;
        if size > limit {
            return Err(Failure::TooLarge);
        }
        file.write_all(&chunk).await.map_err(Failure::Storage)?;
    }
    file.sync_all().await.map_err(Failure::Storage)
}

fn discard(mut body: BodyDataStream) {
    tokio::spawn(tokio::time::timeout(DISCARD_TIMEOUT, async move {
        while let Some(Ok(_)) = body.next().await {}
    }));
}

fn failure(status: StatusCode, message: &str) -> Response<Body> {
    (status, Json(json!({"error": message}))).into_response()
}

fn refusal(e: CommandError) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({"error_code": e.code.code(), "message": e.details}))).into_response()
}
