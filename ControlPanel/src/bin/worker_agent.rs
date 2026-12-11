use serde_json::{json, Value};
use std::{
    env,
    error::Error,
    process::Command,
    thread,
    time::{Duration, Instant},
};

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
const POLL_INTERVAL: Duration = Duration::from_secs(2);

fn main() {
    if let Err(error) = run() {
        eprintln!("worker agent failed: {error}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), Box<dyn Error>> {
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
    let (status, body) = request(
        "POST",
        &format!("{control_panel_url}/workers/register"),
        Some(&json!({
            "id": worker_id,
            "max_sessions": max_sessions,
        })),
    )?;
    if !(200..300).contains(&status) {
        return Err(format!("worker registration failed ({status}): {body}").into());
    }
    println!("Worker '{worker_id}' registered with the ControlPanel.");

    let heartbeat_url = format!("{control_panel_url}/workers/{worker_path_id}/heartbeat");
    let game_setup_url = format!("{control_panel_url}/workers/{worker_path_id}/game-setup");
    let mut last_heartbeat = Instant::now();

    loop {
        if last_heartbeat.elapsed() >= HEARTBEAT_INTERVAL {
            let (status, body) = request("POST", &heartbeat_url, None)?;
            if !(200..300).contains(&status) {
                return Err(format!("worker heartbeat failed ({status}): {body}").into());
            }
            last_heartbeat = Instant::now();
        }

        let (status, body) = request("POST", &game_setup_url, None)?;
        match status {
            200 => {
                let session: Value = serde_json::from_str(&body)?;
                if !session.is_null() {
                    let session = session
                        .as_object()
                        .ok_or("game setup response must be a session object or null")?;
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
            }
            409 => {
                // The ControlPanel returns 409 when this worker has no free slots.
            }
            _ => {
                return Err(format!("game setup request failed ({status}): {body}").into());
            }
        }

        thread::sleep(POLL_INTERVAL);
    }
}

fn request(method: &str, url: &str, body: Option<&Value>) -> Result<(u16, String), Box<dyn Error>> {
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
