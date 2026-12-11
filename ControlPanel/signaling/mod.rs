// This is for the webRTC signaling between browser and game agent so that
// agent knows where to send the data peer-to peer
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};
use crate::{
    session::SessionRegistry,
    workers::{self, SessionConnectionInfo, WorkerRegistry},
};

pub async fn signaling(
    Path(session_id): Path<String>,
    State((workers, sessions)): State<(WorkerRegistry, SessionRegistry)>,
) -> Result<Json<SessionConnectionInfo>, (StatusCode, String)> {

    workers::session_connection_info(
        Path(session_id),
        State((workers, sessions)),
    )
    .await

}