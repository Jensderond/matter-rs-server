//! The keepalive pings, on a paused clock: it jumps to the next timer whenever nothing
//! else is left to do, so half a minute passes at once.

use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use matter_rs_controller::stub::StubController;
use tokio::time::{sleep, Instant};
use tokio_tungstenite::tungstenite::Message;

mod common;
use common::{spawn_server, test_server_info};

#[tokio::test(start_paused = true)]
async fn a_client_that_answers_is_pinged_for_as_long_as_it_stays() {
    let (addr, _s) = spawn_server(Arc::new(StubController::new(test_server_info()))).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws")).await.unwrap();
    assert!(matches!(ws.next().await, Some(Ok(Message::Text(_)))));

    // tungstenite sends the pong itself, on the next read.
    let start = Instant::now();
    for _ in 0..10 {
        assert!(matches!(ws.next().await, Some(Ok(Message::Ping(_)))));
    }
    assert!(start.elapsed() >= Duration::from_secs(290), "{:?}", start.elapsed());
}

#[tokio::test(start_paused = true)]
async fn a_client_that_went_silent_is_let_go() {
    let (addr, _s) = spawn_server(Arc::new(StubController::new(test_server_info()))).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/ws")).await.unwrap();
    assert!(matches!(ws.next().await, Some(Ok(Message::Text(_)))));

    // Not reading means not answering either.
    sleep(Duration::from_secs(600)).await;
    let mut pings = 0;
    while let Some(Ok(msg)) = ws.next().await {
        assert!(matches!(msg, Message::Ping(_)), "{msg:?}");
        pings += 1;
    }
    // Fewer when answering the first runs into the closed connection.
    assert!((1..=3).contains(&pings), "{pings}");
}
