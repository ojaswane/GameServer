use crate::{
    session::{SessionRegistry, SessionStatus},
    workers::{WorkerRegistry, WorkerStatus},
};
use axum::{
    extract::{
        Path, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::StatusCode,
    response::Response,
};
use futures_util::{SinkExt, StreamExt};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::{RwLock, mpsc};

type WorkerControlRegistry = Arc<RwLock<HashMap<String, mpsc::Sender<Message>>>>;

#[derive(Clone)]
pub struct WorkerDispatchState {
    workers: WorkerRegistry,
    sessions: SessionRegistry,
    connections: WorkerControlRegistry,
}

impl WorkerDispatchState {
    pub fn new(workers: WorkerRegistry, sessions: SessionRegistry) -> Self {
        Self {
            workers,
            sessions,
            connections: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn dispatch_queued_sessions(&self) -> Result<(), String> {
        let mut workers = self.workers.write().await;
        let mut sessions = self.sessions.write().await;
        let connections = self.connections.read().await;
        let queued_keys: Vec<String> = sessions
            .iter()
            .filter(|(_, session)| session.status == SessionStatus::Queued)
            .map(|(key, _)| key.clone())
            .collect();

        for key in queued_keys {
            let mut blocked_workers = HashSet::new();
            loop {
                let available_worker = workers.iter().find_map(|(worker_id, worker)| {
                    if blocked_workers.contains(worker_id)
                        || worker.status != WorkerStatus::Online
                        || worker.available_slots() == 0
                    {
                        return None;
                    }

                    connections
                        .get(worker_id)
                        .filter(|sender| !sender.is_closed())
                        .map(|sender| (worker_id.clone(), sender.clone()))
                });
                let Some((worker_id, sender)) = available_worker else {
                    break;
                };

                let session = sessions
                    .get_mut(&key)
                    .ok_or_else(|| format!("queued session registry entry '{key}' disappeared"))?;
                session.worker_id = Some(worker_id.clone());
                session.status = SessionStatus::Starting;
                session.updated_at = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;
                let payload = match serde_json::to_string(&*session) {
                    Ok(payload) => payload,
                    Err(error) => {
                        session.worker_id = None;
                        session.status = SessionStatus::Queued;
                        return Err(format!(
                            "failed to serialize session '{}': {error}",
                            session.id
                        ));
                    }
                };

                match sender.try_send(Message::Text(payload.into())) {
                    Ok(()) => {
                        let worker = workers.get_mut(&worker_id).ok_or_else(|| {
                            format!("selected worker '{worker_id}' disappeared during dispatch")
                        })?;
                        worker.active_sessions += 1;
                        tracing::info!(
                            worker_id = %worker_id,
                            session_id = %session.id,
                            game_name = %session.game_name,
                            active_sessions = worker.active_sessions,
                            "session dispatched to worker"
                        );
                        break;
                    }
                    Err(error) => {
                        session.worker_id = None;
                        session.status = SessionStatus::Queued;
                        blocked_workers.insert(worker_id.clone());
                        tracing::warn!(
                            worker_id = %worker_id,
                            %error,
                            "worker control connection could not accept session"
                        );
                    }
                }
            }
        }

        Ok(())
    }

    async fn is_registered(&self, worker_id: &str) -> bool {
        self.workers.read().await.contains_key(worker_id)
    }

    async fn connect_worker(&self, worker_id: String, socket: WebSocket) {
        let (outbound, mut outgoing) = mpsc::channel::<Message>(64);
        let previous = self
            .connections
            .write()
            .await
            .insert(worker_id.clone(), outbound.clone());
        if let Some(previous) = previous {
            let _ = previous.send(Message::Close(None)).await;
        }

        tracing::info!(worker_id = %worker_id, "worker control WebSocket connected");
        if let Err(error) = self.dispatch_queued_sessions().await {
            tracing::error!(worker_id = %worker_id, %error, "failed to dispatch queued sessions");
        }

        let (mut sink, mut stream) = socket.split();
        loop {
            tokio::select! {
                incoming = stream.next() => {
                    match incoming {
                        Some(Ok(Message::Ping(bytes))) => {
                            if sink.send(Message::Pong(bytes)).await.is_err() {
                                break;
                            }
                        }
                        Some(Ok(Message::Text(_))) => {
                            if let Err(error) = self.dispatch_queued_sessions().await {
                                tracing::error!(
                                    worker_id = %worker_id,
                                    %error,
                                    "failed to dispatch queued sessions"
                                );
                            }
                        }
                        Some(Ok(Message::Binary(_))) | Some(Ok(Message::Pong(_))) => {}
                        Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    }
                }
                outgoing_message = outgoing.recv() => {
                    match outgoing_message {
                        Some(message) => {
                            if sink.send(message).await.is_err() {
                                break;
                            }
                        }
                        None => break,
                    }
                }
            }
        }

        let mut connections = self.connections.write().await;
        if connections
            .get(&worker_id)
            .is_some_and(|active| active.same_channel(&outbound))
        {
            connections.remove(&worker_id);
        }
        tracing::info!(worker_id = %worker_id, "worker control WebSocket disconnected");
    }
}

pub async fn worker_control_socket(
    Path(worker_id): Path<String>,
    State(state): State<WorkerDispatchState>,
    ws: WebSocketUpgrade,
) -> Result<Response, (StatusCode, String)> {
    if !state.is_registered(&worker_id).await {
        return Err((
            StatusCode::NOT_FOUND,
            format!("Worker '{worker_id}' was not found"),
        ));
    }

    Ok(ws.on_upgrade(move |socket| async move {
        state.connect_worker(worker_id, socket).await;
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::ClientSession;
    use crate::workers::Worker;
    use std::time::Instant;

    #[tokio::test]
    async fn dispatches_queued_session_json_to_available_worker() {
        let worker_id = "worker-1".to_string();
        let workers = Arc::new(RwLock::new(HashMap::from([(
            worker_id.clone(),
            Worker {
                id: worker_id.clone(),
                ip: "127.0.0.1".to_string(),
                status: WorkerStatus::Online,
                max_sessions: 1,
                active_sessions: 0,
                last_heartbeat: Instant::now(),
            },
        )])));
        let session = ClientSession::queued(
            "session-1".to_string(),
            "127.0.0.1".to_string(),
            "RDR2".to_string(),
            1,
        );
        let sessions = Arc::new(RwLock::new(HashMap::from([(
            "idempotency-key".to_string(),
            session,
        )])));
        let state = WorkerDispatchState::new(workers.clone(), sessions.clone());
        let (sender, mut receiver) = mpsc::channel(1);
        state
            .connections
            .write()
            .await
            .insert(worker_id.clone(), sender);

        state.dispatch_queued_sessions().await.unwrap();

        let Message::Text(payload) = receiver.recv().await.unwrap() else {
            panic!("expected a JSON text message");
        };
        let sent_session: ClientSession = serde_json::from_str(payload.as_ref()).unwrap();
        assert_eq!(sent_session.game_name, "RDR2");
        assert_eq!(sent_session.worker_id.as_deref(), Some("worker-1"));
        assert_eq!(sent_session.status, SessionStatus::Starting);

        let workers = workers.read().await;
        assert_eq!(workers["worker-1"].active_sessions, 1);
    }
}
