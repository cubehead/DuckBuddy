//! One peer's control channel, as a pipe to the services that own the answers.
//!
//! Transport-agnostic on purpose: this takes lines in and gives lines out, and knows nothing about
//! datachannels. That is what makes it testable without a WebRTC peer — the tests below drive it
//! over channels against fake daemons on real unix sockets — and it is also what would let a
//! WebSocket surface (`remote-webrtc.md` §11) reuse it unchanged.
//!
//! ## What it does not do
//!
//! **It never parses an upstream reply.** Requests are read far enough to route them and no further;
//! everything a service emits is forwarded verbatim. Two things follow, and both matter:
//!
//! - A subscription works with no special case. It is a stream of notifications on an open
//!   connection, and every one has to reach the peer — which correlating replies to requests would
//!   break, keeping the first and dropping the rest.
//! - Adding a method to the API costs nothing here. `duck-ipc-proto` stays the only place a method
//!   is defined, and this file does not grow a case for it.
//!
//! **It does not authenticate.** `remote-webrtc.md` §4: there is no gate on the robot. A LAN peer
//! may drive it, and a bridged peer authenticated to the rendezvous service — on both sides —
//! before arriving. `route::permits` refuses `system.authenticate` by name rather than answering
//! it, so a client that asks gets a clear no instead of a lie.

use duck_ipc_proto as proto;
use tokio::sync::mpsc;

use crate::route::{self, Route};
use crate::upstream::Pool;

/// Drive one peer's control channel until its inbound stream ends.
///
/// `inbound` carries one JSON-RPC object per item, as the peer sent it. `outbound` is where replies
/// and notifications go, merged from every service — the peer sorts them out by `id`, which is its
/// business rather than ours.
/// What the video is: the frame the encoder sends, and how far the camera is mounted from upright.
///
/// Held by the session because a peer has to be able to *ask*. Pushing it when the channel appears
/// races the browser: `mediad` writes the line the moment `webrtcsink` hands over the channel, and
/// if the peer's datachannel is not open yet the line is dropped — which is exactly what happened,
/// and the console showed a sideways picture with nothing in the log to say why. The push is kept
/// as a courtesy for a client that only listens; `media.video` as a *call* is what the console uses,
/// because a question it asks when it is ready cannot arrive too early.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Video {
    pub width: u32,
    pub height: u32,
    /// Degrees clockwise the camera is mounted from upright.
    pub rotate: u32,
}

/// The method a peer asks with. Answered here rather than routed: no service owns it.
const VIDEO_METHOD: &str = "media.video";

/// What the video is, told to a peer once when its channel opens.
///
/// **The rotation is the whole point.** Nothing on the robot rotates pixels any more — a `videoflip`
/// in the pipeline cost the encoder its zero-copy path and the board 22 fps — so the stream a
/// browser receives is the picture the camera took, sideways on a robot whose camera is mounted a
/// quarter turn off. The page cannot work out by how much: a 180° mount is indistinguishable from an
/// upright one, and even a quarter turn is only a guess from the aspect ratio. So it is told.
///
/// A notification, with no id, because the page already treats an id-less line as something that
/// streams (`robot.state` is the other one) — no new mechanism at either end.
pub fn video_notification(video: Video) -> String {
    let Video {
        width,
        height,
        rotate,
    } = video;
    format!(
        r#"{{"jsonrpc":"2.0","method":"{VIDEO_METHOD}","params":{{"width":{width},"height":{height},"rotate":{rotate}}}}}"#
    )
}

// R16 does not implement these V48 robotd handlers. Advertise the same schema,
// without claiming a mode is present, and keep motor control behind the guard.
fn duckbuddy_features(roam: Option<bool>) -> serde_json::Value {
    let features = [
        "autonomous",
        "laser_follow",
        "person_follow",
        "duck_follow",
        "pickup_auto_stop",
        "m4_head_imu",
    ]
    .map(|id| {
        if id == "autonomous" && let Some(enabled) = roam {
            return serde_json::json!({"id":id,"control":"toggle","available":true,"enabled":enabled});
        }
        serde_json::json!({
            "id": id, "control": "toggle", "available": false, "enabled": false,
            "reason_code": "unsupported",
        })
    });
    serde_json::json!({"schema_version": 1, "features": features})
}

fn reply(id: Option<proto::Id>, result: &serde_json::Value) -> String {
    serde_json::to_string(&proto::Response::ok(id, result)).expect("Response serialises")
}

pub async fn run(
    inbound: mpsc::Receiver<String>,
    outbound: mpsc::Sender<String>,
    pool: Pool,
    video: Video,
) {
    run_inner(
        inbound,
        outbound,
        pool,
        video,
        #[cfg(target_os = "linux")]
        None,
        #[cfg(target_os = "linux")]
        None,
        #[cfg(target_os = "linux")]
        None,
    )
    .await;
}

#[cfg(target_os = "linux")]
pub type LocalCheck = std::sync::Arc<
    dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send>> + Send + Sync,
>;

#[cfg(target_os = "linux")]
pub async fn run_with_recorder(
    inbound: mpsc::Receiver<String>,
    outbound: mpsc::Sender<String>,
    pool: Pool,
    video: Video,
    recorder: Option<std::sync::Arc<crate::recordings::Recorder>>,
    roam: Option<std::sync::Arc<crate::duckbuddy_roam::Roam>>,
    local_check: LocalCheck,
) {
    run_inner(
        inbound,
        outbound,
        pool,
        video,
        recorder,
        roam,
        Some(local_check),
    )
    .await;
}

async fn run_inner(
    mut inbound: mpsc::Receiver<String>,
    outbound: mpsc::Sender<String>,
    mut pool: Pool,
    video: Video,
    #[cfg(target_os = "linux")] recorder: Option<std::sync::Arc<crate::recordings::Recorder>>,
    #[cfg(target_os = "linux")] roam: Option<std::sync::Arc<crate::duckbuddy_roam::Roam>>,
    #[cfg(target_os = "linux")] local_check: Option<LocalCheck>,
) {
    #[cfg(target_os = "linux")]
    let mut tick = tokio::time::interval(std::time::Duration::from_millis(500));
    #[cfg(target_os = "linux")]
    let mut last = None;
    loop {
        #[cfg(not(target_os = "linux"))]
        let line = inbound.recv().await;
        #[cfg(target_os = "linux")]
        let line = tokio::select! {
            line = inbound.recv() => line,
            _ = outbound.closed() => break,
            _ = tick.tick(), if recorder.is_some() && local_check.is_some() => {
                let state = recorder.as_ref().unwrap().status();
                if last.as_ref() != Some(&state) && is_direct_lan(local_check.as_ref()).await {
                    let msg = serde_json::json!({"jsonrpc":"2.0","method":"media.recording.state","params":state}).to_string();
                    if outbound.try_send(msg).is_ok() {
                        last = Some(state);
                    }
                }
                continue;
            }
        };
        let Some(line) = line else { break };
        let line = line.trim().to_string();
        if line.is_empty() {
            continue;
        }
        if let Some(reply) = handle(
            &line,
            &mut pool,
            video,
            #[cfg(target_os = "linux")]
            recorder.as_ref(),
            #[cfg(target_os = "linux")]
            roam.as_deref(),
            #[cfg(target_os = "linux")]
            local_check.as_ref(),
        )
        .await
        {
            // A closed outbound means the peer is gone; there is nothing left to do for it.
            if outbound.send(reply).await.is_err() {
                break;
            }
        }
    }
    tracing::debug!("control channel ended");
}

#[cfg(target_os = "linux")]
async fn is_direct_lan(check: Option<&LocalCheck>) -> bool {
    if let Some(check) = check {
        tokio::time::timeout(std::time::Duration::from_secs(2), check())
            .await
            .unwrap_or(false)
    } else {
        false
    }
}

/// Route one line. Returns a reply to send back only when this transport answers it itself —
/// which is to say, only when it refuses.
async fn handle(
    line: &str,
    pool: &mut Pool,
    video: Video,
    #[cfg(target_os = "linux")] recorder: Option<&std::sync::Arc<crate::recordings::Recorder>>,
    #[cfg(target_os = "linux")] roam: Option<&crate::duckbuddy_roam::Roam>,
    #[cfg(target_os = "linux")] local_check: Option<&LocalCheck>,
) -> Option<String> {
    let request: proto::Request = match serde_json::from_str(line) {
        Ok(request) => request,
        Err(e) => {
            // Unparseable, so there is no `id` to answer against and no method to name. A
            // JSON-RPC parse error with a null id is the honest reply.
            tracing::debug!(error = %e, "unparseable frame on the control channel");
            return Some(error_line(
                None,
                proto::Error::new(proto::code::PARSE_ERROR, "not a JSON-RPC object"),
            ));
        }
    };

    // The id, kept before the request is consumed. A notification has none, and `Response`
    // serialises that as `null` — which is right: a refusal to a notification is still worth
    // sending, because silence would look like acceptance.
    let id = request.id.clone();

    // Answered here, before anything tries to make a `Call` of it: this is `mediad`'s own question
    // about `mediad`'s own pipeline, and there is no service to route it to.
    if request.method == VIDEO_METHOD {
        return Some(
            serde_json::to_string(&proto::Response::ok(
                id,
                &serde_json::json!({
                    "width": video.width,
                    "height": video.height,
                    "rotate": video.rotate,
                }),
            ))
            .expect("Response serialises"),
        );
    }

    if pool.read_only {
        // The old Flutter autonomy switch reads back via robot.mode. Preserve
        // the actual walking/roller mode from robotd; do not infer it from roam.
        #[cfg(target_os = "linux")]
        if request.method == "robot.mode"
            && let Some(backend) = roam
            && is_direct_lan(local_check).await
            && let Some(enabled) = backend.state().await
            && let Ok(mut mode) = crate::duckbuddy_roam::local_rpc(
                pool.robot_path(),
                "robot.mode",
                serde_json::json!({}),
                std::time::Duration::from_millis(450),
            )
            .await
            && mode["mode"].is_string()
        {
            mode["autonomous"] = serde_json::json!(enabled);
            return Some(reply(id, &mode));
        }
        if request.method == "robot.features" {
            let active = None;
            #[cfg(target_os = "linux")]
            let active = match roam {
                Some(backend) if is_direct_lan(local_check).await => backend.state().await,
                _ => active,
            };
            return Some(reply(id, &duckbuddy_features(active)));
        }
        if matches!(
            request.method.as_str(),
            "robot.featureSet" | "robot.autonomous" | "robot.modeStop"
        ) {
            #[cfg(target_os = "linux")]
            if let Some(backend) = roam {
                let params = request.params.as_ref().and_then(|p| p.as_object());
                let desired = match (request.method.as_str(), params) {
                    ("robot.featureSet", Some(p))
                        if p.len() == 2
                            && p.get("feature").and_then(|v| v.as_str()) == Some("autonomous") =>
                    {
                        p.get("enabled").and_then(|v| v.as_bool())
                    }
                    ("robot.autonomous", Some(p)) if p.len() == 1 => {
                        p.get("active").and_then(|v| v.as_bool())
                    }
                    _ => None,
                };
                if let (Some(_), Some(desired)) = (&id, desired)
                    && is_direct_lan(local_check).await
                {
                    return Some(reply(id, &backend.set(desired).await));
                }
            }
            return Some(error_line(
                id,
                proto::Error::new(
                    proto::code::METHOD_NOT_FOUND,
                    format!(
                        "{}: R16 does not have the V48 motion backend enabled",
                        request.method
                    ),
                ),
            ));
        }
        if matches!(
            request.method.as_str(),
            "media.recording.status"
                | "media.recording.list"
                | "media.recording.chunk"
                | "media.recording.start"
                | "media.recording.stop"
        ) {
            #[cfg(target_os = "linux")]
            if let Some(recorder) = recorder {
                if id.is_none() {
                    return None; // A recording RPC must have a reply, especially start/stop.
                }
                if !is_direct_lan(local_check).await {
                    return Some(error_line(
                        id,
                        proto::Error::new(
                            proto::code::METHOD_NOT_FOUND,
                            "R16 recording requires a direct private LAN connection",
                        ),
                    ));
                }
                let recorder = recorder.clone();
                let method = request.method;
                let params = request.params.unwrap_or_else(|| serde_json::json!({}));
                return Some(
                    match tokio::task::spawn_blocking(move || recorder.call(&method, &params)).await
                    {
                        Ok(Ok(value)) => reply(id, &value),
                        Ok(Err(error)) => {
                            tracing::debug!(%error, "recording request rejected");
                            error_line(
                                id,
                                proto::Error::new(
                                    proto::code::INVALID_PARAMS,
                                    "Recording request rejected; check recording state or clip ID",
                                ),
                            )
                        }
                        Err(_) => error_line(
                            id,
                            proto::Error::new(
                                proto::code::INTERNAL_ERROR,
                                "Recording worker failed",
                            ),
                        ),
                    },
                );
            }
            return Some(error_line(
                id,
                proto::Error::new(
                    proto::code::METHOD_NOT_FOUND,
                    "On-board recording is not configured on R16",
                ),
            ));
        }
    }

    let call = match request.as_call() {
        Ok(call) => call,
        Err(e) => {
            // An unknown method or a params shape this release does not know. `as_call` names
            // which, and that message is the whole value — a version skew fails on the one call
            // that cannot be served rather than on the handshake.
            return Some(error_line(id, e));
        }
    };

    if pool.read_only {
        if matches!(&call, proto::Call::Hello(_)) {
            return serde_json::to_string(&proto::Response::ok(
                id,
                &serde_json::json!({
                    "api_version": proto::API_VERSION,
                    "daemon_version": null,
                    "revision": null,
                }),
            ))
            .ok();
        }
        if matches!(&call, proto::Call::RobotHealth) {
            // Do not put host counters behind a socket that connected but
            // never replies because the motor bus is still starting.
            #[cfg(target_os = "linux")]
            let native = crate::duckbuddy_roam::local_rpc(
                pool.robot_path(),
                "robot.health",
                serde_json::json!({}),
                std::time::Duration::from_millis(350),
            )
            .await
            .ok();
            #[cfg(not(target_os = "linux"))]
            let native = None;
            return Some(reply(id, &duckbuddy_health(native)));
        }
        if !matches!(
            &call,
            proto::Call::RobotMode | proto::Call::RobotSubscribe(_) | proto::Call::TofStream
        ) {
            return Some(error_line(id, route::refusal(&call)));
        }
    }

    match route::route_for(&call) {
        Route::Refused => {
            tracing::debug!(method = call.method(), "refused over WebRTC");
            Some(error_line(id, route::refusal(&call)))
        }
        Route::To(service, lane) => {
            match pool.send(service, lane, line).await {
                Ok(()) => None,
                Err(e) => {
                    // The service is not there, or stopped reading. Answering is important: a
                    // client that gets silence cannot tell "the robot is thinking" from "nothing
                    // will ever come back", and `robotd` is the service most likely to be missing
                    // because it is the one an update restarts.
                    tracing::debug!(method = call.method(), error = %e, "upstream unreachable");
                    if pool.read_only && matches!(call, proto::Call::TofStream) {
                        return Some(reply(
                            id,
                            &serde_json::json!({
                                "accepted": false, "unavailable": "R16 ToF 服务未就绪",
                                "rows":0, "cols":0, "hz":0,
                            }),
                        ));
                    }
                    Some(error_line(
                        id,
                        proto::Error::new(
                            proto::code::INTERNAL_ERROR,
                            format!("{:?} is not answering: {e}", service),
                        ),
                    ))
                }
            }
        }
    }
}

/// R16's motor-bus guard may intentionally prevent robotd from starting.
fn duckbuddy_health(native: Option<serde_json::Value>) -> serde_json::Value {
    use crate::host_health;
    let usage = host_health::usage();
    let mut result = native
        .filter(serde_json::Value::is_object)
        .unwrap_or_else(|| {
            serde_json::json!({
                "healthy": false, "degraded": true,
                "reason": "robotd unavailable; board telemetry only",
            })
        });
    let fields = serde_json::json!({
        "board_model": host_health::board_model(),
        "cpu_percent": usage.cpu_percent,
        "cpu_temp_c": usage.cpu_temp_c.or(usage.soc_temp_c),
        "soc_temp_c": usage.soc_temp_c,
        "gpu_temp_c": usage.gpu_temp_c,
        "memory_total": usage.memory_total,
        "memory_available": usage.memory_available,
        "memory_used": usage.memory_total.zip(usage.memory_available)
            .map(|(total, available)| total - available),
    });
    let result_fields = result.as_object_mut().expect("filtered object");
    for (name, value) in fields.as_object().expect("host readings object") {
        if !value.is_null() {
            result_fields.insert(name.clone(), value.clone());
        }
    }
    result
}

/// One refusal, as a line. Built through [`proto::Response`] rather than by hand so the envelope
/// has exactly one definition — the same reason `duck-ipc-proto` exists.
fn error_line(id: Option<proto::Id>, error: proto::Error) -> String {
    // A `Response` cannot fail to serialise: every field is a `String`, an `Id` or an `Error`.
    serde_json::to_string(&proto::Response::err(id, error)).expect("Response serialises")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::upstream::Sockets;
    use std::path::Path;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    #[tokio::test]
    async fn duckbuddy_v48_rpc_reports_only_real_features() {
        let dir = tempfile::tempdir().unwrap();
        let (tx, mut forwarded) = mpsc::channel(8);
        let mut pool = Pool::new(sockets_in(dir.path()), tx);
        pool.read_only = true;
        let video = Video {
            width: 640,
            height: 360,
            rotate: 0,
        };
        let call = |method| serde_json::json!({"jsonrpc":"2.0","id":9,"method":method}).to_string();
        for (method, code) in [
            ("robot.featureSet", proto::code::METHOD_NOT_FOUND),
            ("robot.modeStop", proto::code::METHOD_NOT_FOUND),
            ("media.recording.status", proto::code::METHOD_NOT_FOUND),
            ("media.recording.list", proto::code::METHOD_NOT_FOUND),
            ("media.recording.chunk", proto::code::METHOD_NOT_FOUND),
            ("media.recording.start", proto::code::METHOD_NOT_FOUND),
            ("media.recording.stop", proto::code::METHOD_NOT_FOUND),
        ] {
            let response = handle(
                &call(method),
                &mut pool,
                video,
                #[cfg(target_os = "linux")]
                None,
                #[cfg(target_os = "linux")]
                None,
                #[cfg(target_os = "linux")]
                None,
            )
            .await
            .unwrap();
            let response: serde_json::Value = serde_json::from_str(&response).unwrap();
            assert_eq!(response["id"], 9);
            assert_eq!(response["error"]["code"], code, "{method}");
        }
        let raw = handle(
            &call("robot.features"),
            &mut pool,
            video,
            #[cfg(target_os = "linux")]
            None,
            #[cfg(target_os = "linux")]
            None,
            #[cfg(target_os = "linux")]
            None,
        )
        .await
        .unwrap();
        let response: serde_json::Value = serde_json::from_str(&raw).unwrap();
        let features = response["result"]["features"].as_array().unwrap();
        assert_eq!(response["result"]["schema_version"], 1);
        assert_eq!(features.len(), 6);
        assert!(features.iter().all(|f| f["available"] == false
            && f["enabled"] == false
            && f["reason_code"] == "unsupported"));
        assert!(forwarded.try_recv().is_err());
    }

    #[tokio::test]
    async fn duckbuddy_read_only_cannot_relax_or_initialize_servos() {
        let (out, _rx) = mpsc::channel(1);
        let mut pool = Pool::new(Sockets::default(), out);
        pool.read_only = true;
        let video = Video {
            width: 640,
            height: 360,
            rotate: 0,
        };
        for method in ["robot.init", "robot.relax", "robot.stop", "robot.shutdown"] {
            let line = format!(r#"{{"jsonrpc":"2.0","id":1,"method":"{method}"}}"#);
            let result = handle(
                &line,
                &mut pool,
                video,
                #[cfg(target_os = "linux")]
                None,
                #[cfg(target_os = "linux")]
                None,
                #[cfg(target_os = "linux")]
                None,
            )
            .await
            .expect("explicit refusal");
            assert!(result.contains("not available over WebRTC"), "{result}");
        }
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn duckbuddy_returns_host_readings_without_robotd() {
        let dir = tempfile::tempdir().unwrap();
        let (out, _rx) = mpsc::channel(1);
        let mut pool = Pool::new(sockets_in(dir.path()), out);
        pool.read_only = true;
        let video = Video {
            width: 640,
            height: 360,
            rotate: 0,
        };
        let line = r#"{"jsonrpc":"2.0","id":42,"method":"robot.health"}"#;
        let reply = handle(
            line,
            &mut pool,
            video,
            #[cfg(target_os = "linux")]
            None,
            #[cfg(target_os = "linux")]
            None,
            #[cfg(target_os = "linux")]
            None,
        )
        .await
        .unwrap();
        let reply: serde_json::Value = serde_json::from_str(&reply).unwrap();
        assert_eq!(reply["id"], 42);
        let result = reply["result"].as_object().unwrap();
        assert_eq!(result["healthy"], false);
        assert_eq!(result["degraded"], true);
        assert!(result["memory_total"].as_u64().unwrap() > 0);
        for key in ["imu", "motors", "battery", "control_loop"] {
            assert!(!result.contains_key(key), "{key} must not be fabricated");
        }
    }

    #[tokio::test]
    #[cfg(target_os = "linux")]
    async fn duckbuddy_health_timeout_keeps_host_metrics() {
        let dir = tempfile::tempdir().unwrap();
        let sockets = sockets_in(dir.path());
        let listener = tokio::net::UnixListener::bind(&sockets.robot).unwrap();
        let hung = tokio::spawn(async move {
            let (_s, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        });
        let (out, mut forwarded) = mpsc::channel(1);
        let mut pool = Pool::new(sockets, out);
        pool.read_only = true;
        let video = Video {
            width: 640,
            height: 360,
            rotate: 0,
        };
        let res = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            handle(
                r#"{"jsonrpc":"2.0","id":42,"method":"robot.health"}"#,
                &mut pool,
                video,
                None,
                None,
                None,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        let res: serde_json::Value = serde_json::from_str(&res).unwrap();
        assert_eq!(res["result"]["degraded"], true);
        assert!(res["result"]["memory_total"].as_u64().unwrap() > 0);
        assert!(forwarded.try_recv().is_err());
        hung.abort();
    }

    #[test]
    fn duckbuddy_health_preserves_real_robot_fields() {
        let combined = duckbuddy_health(Some(
            serde_json::json!({"battery_mv":7400,"degraded":false}),
        ));
        assert_eq!(combined["battery_mv"], 7400);
        assert_eq!(combined["degraded"], false);
    }

    #[tokio::test]
    async fn duckbuddy_tof_uses_independent_socket_without_robotd() {
        let d = tempfile::tempdir().unwrap();
        let listener = tokio::net::UnixListener::bind(d.path().join("tof.sock")).unwrap();
        let mock = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let mut request = String::new();
            stream.read_line(&mut request).await.unwrap();
            assert!(request.contains("tof.stream"));
            let ack = serde_json::json!({"jsonrpc":"2.0","id":1,"result":{"accepted":true,"rows":8,"cols":8,"hz":15}});
            let frame = serde_json::json!({"jsonrpc":"2.0","method":"tof.frame","params":{
                "seq":1,"rows":8,"cols":8,"distance_mm":vec![350;64],"status":vec![5;64]
            }});
            stream
                .get_mut()
                .write_all(format!("{ack}\n{frame}\n").as_bytes())
                .await
                .unwrap();
        });
        let (out, mut rx) = mpsc::channel(8);
        let mut pool = Pool::new(sockets_in(d.path()), out);
        pool.read_only = true;
        let video = Video {
            width: 640,
            height: 360,
            rotate: 0,
        };
        let own = handle(
            r#"{"jsonrpc":"2.0","id":1,"method":"tof.stream","params":{}}"#,
            &mut pool,
            video,
            #[cfg(target_os = "linux")]
            None,
            #[cfg(target_os = "linux")]
            None,
            #[cfg(target_os = "linux")]
            None,
        )
        .await;
        assert!(own.is_none(), "{own:?}");
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            assert!(rx.recv().await.unwrap().contains("accepted"));
            let frame: serde_json::Value = serde_json::from_str(&rx.recv().await.unwrap()).unwrap();
            assert_eq!(frame["method"], "tof.frame");
            assert_eq!(frame["params"]["distance_mm"].as_array().unwrap().len(), 64);
            mock.await.unwrap();
        })
        .await
        .unwrap();
    }

    /// A daemon that reads one line, replies with the next canned line, and remembers what it saw.
    fn fake_daemon(
        dir: &Path,
        name: &str,
        replies: Vec<String>,
    ) -> mpsc::UnboundedReceiver<String> {
        let path = dir.join(name);
        let listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
        listener.set_nonblocking(true).unwrap();
        let listener = tokio::net::UnixListener::from_std(listener).unwrap();
        let (seen_tx, seen_rx) = mpsc::unbounded_channel();

        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let seen = seen_tx.clone();
                let mut replies = replies.clone().into_iter();
                tokio::spawn(async move {
                    let (read, mut write) = stream.into_split();
                    let mut lines = BufReader::new(read).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        let _ = seen.send(line);
                        if let Some(reply) = replies.next() {
                            let _ = write.write_all(format!("{reply}\n").as_bytes()).await;
                            let _ = write.flush().await;
                        }
                    }
                });
            }
        });
        seen_rx
    }

    struct Harness {
        to_peer: mpsc::Receiver<String>,
        from_peer: mpsc::Sender<String>,
        _dir: tempfile::TempDir,
    }

    fn harness(sockets: Sockets, dir: tempfile::TempDir) -> Harness {
        let (from_peer, inbound) = mpsc::channel(16);
        let (outbound, to_peer) = mpsc::channel(64);
        let (replies_tx, mut replies_rx) = mpsc::channel::<String>(64);
        let pool = Pool::new(sockets, replies_tx);

        // Everything a service emits goes to the peer, exactly as the datachannel writer will.
        let peer_writer = outbound.clone();
        tokio::spawn(async move {
            while let Some(line) = replies_rx.recv().await {
                if peer_writer.send(line).await.is_err() {
                    break;
                }
            }
        });
        tokio::spawn(run(
            inbound,
            outbound,
            pool,
            Video {
                width: 1280,
                height: 720,
                rotate: 90,
            },
        ));
        Harness {
            to_peer,
            from_peer,
            _dir: dir,
        }
    }

    fn sockets_in(dir: &Path) -> Sockets {
        Sockets {
            updater: dir.join("updaterd.sock"),
            robot: dir.join("robotd.sock"),
            config: dir.join("configd.sock"),
            pad: dir.join("pad.sock"),
            tof: dir.join("tof.sock"),
        }
    }

    /// A permitted call reaches the service that owns it, and its reply comes back.
    #[tokio::test]
    async fn a_permitted_call_reaches_its_service() {
        let dir = tempfile::tempdir().unwrap();
        let mut robot_seen = fake_daemon(
            dir.path(),
            "robotd.sock",
            vec![r#"{"jsonrpc":"2.0","id":1,"result":{"healthy":true}}"#.into()],
        );
        let mut updater_seen = fake_daemon(dir.path(), "updaterd.sock", vec![]);
        let mut h = harness(sockets_in(dir.path()), dir);

        h.from_peer
            .send(r#"{"jsonrpc":"2.0","id":1,"method":"robot.health"}"#.into())
            .await
            .unwrap();

        let seen = robot_seen.recv().await.unwrap();
        assert!(seen.contains("robot.health"), "{seen}");
        let reply = h.to_peer.recv().await.unwrap();
        assert!(reply.contains(r#""healthy":true"#), "{reply}");
        // And it did not go to the wrong service.
        assert!(updater_seen.try_recv().is_err());
    }

    /// A refused call is answered by `mediad` and never reaches a socket.
    ///
    /// `net.connect` is the interesting one: it is *permitted over BLE* and refused here, because
    /// reconfiguring wifi would take this session with it.
    #[tokio::test]
    async fn a_refused_call_is_answered_here_and_forwarded_nowhere() {
        let dir = tempfile::tempdir().unwrap();
        let mut config_seen = fake_daemon(dir.path(), "configd.sock", vec![]);
        let mut h = harness(sockets_in(dir.path()), dir);

        h.from_peer
            .send(
                r#"{"jsonrpc":"2.0","id":7,"method":"net.connect","params":{"ssid":"x","psk":"y"}}"#
                    .into(),
            )
            .await
            .unwrap();

        let reply = h.to_peer.recv().await.unwrap();
        assert!(reply.contains("not available over WebRTC"), "{reply}");
        assert!(reply.contains(r#""id":7"#), "{reply}");
        assert!(
            config_seen.try_recv().is_err(),
            "a refused call reached configd"
        );
    }

    /// The pad tap reaches `padd`, which is a socket `btd` deliberately does not hold.
    ///
    /// The concrete difference between the two transports, so it is worth a test of its own rather
    /// than only a route-table assertion.
    #[tokio::test]
    async fn the_pad_tap_reaches_padd() {
        let dir = tempfile::tempdir().unwrap();
        let mut pad_seen = fake_daemon(dir.path(), "pad.sock", vec![]);
        let mut h = harness(sockets_in(dir.path()), dir);

        h.from_peer
            .send(r#"{"jsonrpc":"2.0","id":2,"method":"pad.input"}"#.into())
            .await
            .unwrap();

        let seen = pad_seen.recv().await.unwrap();
        assert!(seen.contains("pad.input"), "{seen}");
        // Nothing came back to the peer: `padd` answers with a stream, and this transport does not
        // invent a reply for it.
        assert!(h.to_peer.try_recv().is_err());
    }

    /// Every notification in a stream reaches the peer.
    ///
    /// This is the case that breaks if replies are ever correlated to requests, which is why it is
    /// pinned here as well as in `btd`.
    #[tokio::test]
    async fn every_notification_in_a_stream_reaches_the_peer() {
        let dir = tempfile::tempdir().unwrap();
        let progress: Vec<String> = (0..3)
            .map(|i| {
                format!(
                    r#"{{"jsonrpc":"2.0","method":"update.progress","params":{{"percent":{}}}}}"#,
                    i * 50
                )
            })
            .collect();
        let _updater_seen = fake_daemon(dir.path(), "updaterd.sock", progress);
        let mut h = harness(sockets_in(dir.path()), dir);

        // One request, then two more lines to make the fake emit its remaining replies.
        for _ in 0..3 {
            h.from_peer
                .send(r#"{"jsonrpc":"2.0","id":3,"method":"update.subscribe"}"#.into())
                .await
                .unwrap();
        }

        let mut seen = 0;
        for _ in 0..3 {
            let line = h.to_peer.recv().await.unwrap();
            assert!(line.contains("update.progress"), "{line}");
            seen += 1;
        }
        assert_eq!(seen, 3);
    }

    /// A missing service is reported, not met with silence.
    ///
    /// `robotd` is the one most likely to be absent, because it is the one an update restarts — and
    /// a peer that gets nothing back cannot tell "thinking" from "never coming".
    #[tokio::test]
    async fn an_absent_service_is_reported() {
        let dir = tempfile::tempdir().unwrap();
        // No fake daemon at all: the socket does not exist.
        let mut h = harness(sockets_in(dir.path()), dir);

        h.from_peer
            .send(r#"{"jsonrpc":"2.0","id":9,"method":"robot.health"}"#.into())
            .await
            .unwrap();

        let reply = h.to_peer.recv().await.unwrap();
        assert!(reply.contains("is not answering"), "{reply}");
        assert!(reply.contains(r#""id":9"#), "{reply}");
    }

    /// An unknown method is refused by name rather than forwarded, which is what makes a version
    /// skew fail on the one call that cannot be served.
    #[tokio::test]
    async fn an_unknown_method_names_itself() {
        let dir = tempfile::tempdir().unwrap();
        let mut h = harness(sockets_in(dir.path()), dir);

        h.from_peer
            .send(r#"{"jsonrpc":"2.0","id":4,"method":"robot.teleport"}"#.into())
            .await
            .unwrap();

        let reply = h.to_peer.recv().await.unwrap();
        assert!(reply.contains("robot.teleport"), "{reply}");
    }

    /// The line that tells a page how the camera is mounted.
    ///
    /// Hand-built JSON, so this is the only thing between a console that rotates the picture and one
    /// that shows it sideways and says nothing.
    #[test]
    fn the_video_notification_carries_the_mount_rotation() {
        let line = video_notification(Video {
            width: 1280,
            height: 720,
            rotate: 90,
        });
        let parsed: serde_json::Value = serde_json::from_str(&line).expect("valid json");
        assert_eq!(parsed["method"], "media.video");
        assert!(parsed.get("id").is_none(), "a notification carries no id");
        assert_eq!(parsed["params"]["width"], 1280);
        assert_eq!(parsed["params"]["height"], 720);
        assert_eq!(parsed["params"]["rotate"], 90);
    }

    /// `media.video` is answered by the session, not routed to a service.
    ///
    /// This is the path the console uses, and it exists because pushing the same information when
    /// the channel appears races the browser's datachannel and loses — a sideways picture with
    /// nothing in the log. A question the page asks when it is ready cannot arrive too early.
    #[tokio::test]
    async fn the_page_can_ask_what_the_video_is() {
        let dir = tempfile::tempdir().unwrap();
        let mut h = harness(sockets_in(dir.path()), dir);

        h.from_peer
            .send(r#"{"jsonrpc":"2.0","id":7,"method":"media.video","params":{}}"#.into())
            .await
            .unwrap();

        let reply = h.to_peer.recv().await.unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&reply).expect("valid json");
        assert_eq!(parsed["id"], 7, "{reply}");
        assert_eq!(parsed["result"]["width"], 1280);
        assert_eq!(parsed["result"]["height"], 720);
        assert_eq!(parsed["result"]["rotate"], 90);
        // No service was involved: it is answered here, and nothing was forwarded.
        assert!(parsed.get("error").is_none(), "{reply}");
    }

    /// Garbage is answered rather than dropped, with a null id because there is none to echo.
    #[tokio::test]
    async fn garbage_gets_a_parse_error() {
        let dir = tempfile::tempdir().unwrap();
        let mut h = harness(sockets_in(dir.path()), dir);

        h.from_peer.send("not json at all".into()).await.unwrap();

        let reply = h.to_peer.recv().await.unwrap();
        assert!(reply.contains("not a JSON-RPC object"), "{reply}");
        assert!(reply.contains(r#""id":null"#), "{reply}");
    }
}
