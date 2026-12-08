//! Adapter to R16's existing ducklife MotionOwner. Never falls back to lifed,
//! robotd, or a console demo. The native service owns every motion decision.
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::Mutex;

pub struct Roam {
    socket: PathBuf,
    calls: Mutex<()>,
}

impl Roam {
    pub fn new(socket: PathBuf) -> Result<Self> {
        ensure!(
            socket.is_absolute(),
            "ducklife socket must be an absolute path"
        );
        Ok(Self {
            socket,
            calls: Mutex::new(()),
        })
    }

    async fn rpc(&self, method: &str, params: Value) -> Result<Value> {
        local_rpc(&self.socket, method, params, Duration::from_secs(2)).await
    }

    async fn native_state(&self) -> Result<bool> {
        let state = self.rpc("life.state", json!({})).await?;
        ensure!(
            state["service"] == "ducklife",
            "not the R16 ducklife backend"
        );
        state["roam"]["enabled"]
            .as_bool()
            .context("no native roam support")
    }

    pub async fn state(&self) -> Option<bool> {
        let _guard = self.calls.try_lock().ok()?;
        self.native_state().await.ok()
    }

    pub async fn set(&self, enabled: bool) -> Value {
        let Ok(_guard) = self.calls.try_lock() else {
            return json!({"accepted":false,"reason":"自主模式正在处理中，请先刷新状态。"});
        };
        match self.native_state().await {
            Ok(current) if current == enabled => return json!({"accepted":true}),
            Ok(_) => {}
            Err(_) => return json!({"accepted":false,"reason":"R16 自主服务不可用。"}),
        }
        // No automatic retry after write, including if the reply was lost.
        match self
            .rpc("life.event", json!({"type":"roam","on":enabled}))
            .await
        {
            Ok(reply) if reply["accepted"] == true => json!({"accepted":true}),
            Ok(_) => {
                json!({"accepted":false,"reason":"R16 自主服务拒绝了切换，请检查机器人状态。"})
            }
            Err(_) => json!({"accepted":false,"reason":"自主开关结果未确认，请刷新状态。"}),
        }
    }
}

pub(crate) async fn local_rpc(
    socket: &Path,
    method: &str,
    params: Value,
    timeout: Duration,
) -> Result<Value> {
    tokio::time::timeout(timeout, async {
        let mut stream = UnixStream::connect(socket).await?;
        let uid = stream.peer_cred()?.uid();
        // SAFETY: geteuid is a side-effect-free POSIX process property.
        ensure!(
            uid == 0 || uid == unsafe { libc::geteuid() },
            "untrusted ducklife peer"
        );
        let mut request =
            serde_json::to_vec(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))?;
        request.push(b'\n');
        stream.write_all(&request).await?;
        let mut reader = BufReader::new(stream.take(128 * 1024));
        let mut line = Vec::new();
        reader.read_until(b'\n', &mut line).await?;
        ensure!(line.last() == Some(&b'\n'), "incomplete ducklife reply");
        let reply: Value = serde_json::from_slice(&line)?;
        ensure!(
            reply["jsonrpc"] == "2.0" && reply["id"] == 1 && reply["error"].is_null(),
            "ducklife rejected RPC"
        );
        reply
            .get("result")
            .cloned()
            .context("missing ducklife result")
    })
    .await
    .context("ducklife timed out")?
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::UnixListener;

    #[tokio::test]
    async fn uses_native_motion_owner_and_never_sends_direct_robot_commands() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("ducklife.sock");
        let socket = UnixListener::bind(&path).unwrap();
        let mock = tokio::spawn(async move {
            for expected in ["life.state", "life.event"] {
                let (stream, _) = socket.accept().await.unwrap();
                let mut io = BufReader::new(stream);
                let mut line = String::new();
                io.read_line(&mut line).await.unwrap();
                let req: Value = serde_json::from_str(&line).unwrap();
                assert_eq!(req["method"], expected);
                let result = if expected == "life.state" {
                    json!({"service":"ducklife","roam":{"enabled":false}})
                } else {
                    assert_eq!(req["params"], json!({"type":"roam","on":true}));
                    json!({"accepted":true,"enabled":true})
                };
                let reply = json!({"jsonrpc":"2.0","id":1,"result":result}).to_string() + "\n";
                io.get_mut().write_all(reply.as_bytes()).await.unwrap();
            }
        });
        let result = Roam::new(path).unwrap().set(true).await;
        assert_eq!(result["accepted"], true);
        mock.await.unwrap();
    }
}
