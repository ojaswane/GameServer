use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{env, error::Error, process::Command, time::Duration};
use tokio_tungstenite::{connect_async, tungstenite::Message};

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);

type WorkerResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("worker agent failed: {error}");
        std::process::exit(1);
    }
}

async fn run() -> WorkerResult<()> {
    let control_panel_url = env::var("CONTROL_PANEL_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:8080".to_string())
        .trim_end_matches('/')
        .to_string();
    let worker_id = env::var("WORKER_ID")
        .map_err(|_| "WORKER_ID must be set to this worker's registered ID")?;
    let max_sessions = env::var("MAX_SESSIONS")
        .unwrap_or_else(|_| "1".to_string())
        .parse::<u32>()?;

    if max_sessions == 0 {
        return Err("MAX_SESSIONS must be greater than zero".into());
    }

    let worker_path_id = encode_path_segment(&worker_id);
    let (status, body) = http_request(
        "POST",
        format!("{control_panel_url}/workers/register"),
        Some(json!({
            "id": worker_id,
            "max_sessions": max_sessions,
        })),
    )
    .await?;
    if !(200..300).contains(&status) {
        return Err(format!("worker registration failed ({status}): {body}").into());
    }
    println!("Worker '{worker_id}' registered with the ControlPanel.");

    let heartbeat_url = format!("{control_panel_url}/workers/{worker_path_id}/heartbeat");
    let websocket_url =
        make_websocket_url(&control_panel_url, &format!("/ws/workers/{worker_path_id}"))?;
    let (socket, _) = connect_async(&websocket_url).await?;
    let (mut sink, mut stream) = socket.split();
    println!("Connected to the ControlPanel worker channel.");

    let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
    loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                let url = heartbeat_url.clone();
                let (status, body) = http_request("POST", url, None).await?;
                if !(200..300).contains(&status) {
                    return Err(format!("worker heartbeat failed ({status}): {body}").into());
                }
                sink.send(Message::Text("heartbeat".into())).await?;
            }
            incoming = stream.next() => {
                match incoming {
                    Some(Ok(Message::Text(payload))) => {
                        let session: Value = serde_json::from_str(payload.as_ref())?;
                        let session_id = session
                            .get("id")
                            .and_then(Value::as_str)
                            .ok_or("assigned session is missing its id")?;
                        let game_name = session
                            .get("game_name")
                            .and_then(Value::as_str)
                            .ok_or("assigned session is missing its game_name")?;
                        println!(
                            "Received game request: game_name={game_name} session_id={session_id}"
                        );
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        sink.send(Message::Pong(payload)).await?;
                    }
                    Some(Ok(Message::Close(frame))) => {
                        return Err(format!("worker control connection closed: {frame:?}").into());
                    }
                    Some(Ok(Message::Binary(_))) | Some(Ok(Message::Pong(_))) => {}
                    Some(Ok(Message::Frame(_))) => {}
                    Some(Err(error)) => return Err(error.into()),
                    None => return Err("worker control connection ended".into()),
                }
            }
        }
    }
}

async fn http_request(
    method: &'static str,
    url: String,
    body: Option<Value>,
) -> WorkerResult<(u16, String)> {
    Ok(tokio::task::spawn_blocking(move || request(method, &url, body.as_ref())).await??)
}

fn request(method: &str, url: &str, body: Option<&Value>) -> WorkerResult<(u16, String)> {
    let mut command = Command::new("curl");
    command.args([
        "--silent",
        "--show-error",
        "--connect-timeout",
        "5",
        "--max-time",
        "15",
        "--write-out",
        "\n%{http_code}",
        "--request",
        method,
    ]);

    if let Some(body) = body {
        command.args(["--header", "Content-Type: application/json"]);
        command.args(["--data", &body.to_string()]);
    }

    let output = command.arg(url).output()?;
    if !output.status.success() {
        return Err(format!(
            "curl failed for {url}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )
        .into());
    }

    let response = String::from_utf8(output.stdout)?;
    let (body, status) = response
        .rsplit_once('\n')
        .ok_or("curl response did not include an HTTP status")?;
    Ok((status.parse()?, body.to_string()))
}

fn make_websocket_url(base_url: &str, path: &str) -> WorkerResult<String> {
    if let Some(rest) = base_url.strip_prefix("http://") {
        Ok(format!("ws://{rest}{path}"))
    } else if let Some(rest) = base_url.strip_prefix("https://") {
        Ok(format!("wss://{rest}{path}"))
    } else {
        Err("CONTROL_PANEL_URL must start with http:// or https://".into())
    }
}

fn encode_path_segment(value: &str) -> String {
    let mut encoded = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(byte as char);
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}
