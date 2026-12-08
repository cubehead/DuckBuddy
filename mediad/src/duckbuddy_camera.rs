//! Use the R16 console's existing shared-camera broker; never open /dev/video directly.
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU32, Ordering},
};
use std::time::{Duration, Instant};

use gst::prelude::*;
use gstreamer as gst;
use gstreamer_app as app;

const PLACEHOLDER: &[u8] = include_bytes!("duckbuddy-wait.jpg");
const MAX_RESPONSE: u64 = 1_048_576;

fn shared_frame() -> Option<Vec<u8>> {
    fetch_frame(Duration::from_secs(8))
}

pub(crate) fn recording_frame() -> Option<Vec<u8>> {
    fetch_frame(Duration::from_millis(600))
}

fn fetch_frame(timeout: Duration) -> Option<Vec<u8>> {
    let target = SocketAddr::from(([127, 0, 0, 1], 8088));
    let mut stream = TcpStream::connect_timeout(&target, Duration::from_millis(250)).ok()?;
    stream.set_read_timeout(Some(timeout)).ok()?;
    stream
        .set_write_timeout(Some(Duration::from_millis(500)))
        .ok()?;
    stream.write_all(b"GET /api/console/preview HTTP/1.0\r\nHost: 127.0.0.1:8088\r\nConnection: close\r\n\r\n").ok()?;
    let mut raw = Vec::new();
    stream.take(MAX_RESPONSE + 1).read_to_end(&mut raw).ok()?;
    parse_response(&raw).map(<[u8]>::to_vec)
}

fn parse_response(raw: &[u8]) -> Option<&[u8]> {
    if raw.len() as u64 > MAX_RESPONSE {
        return None;
    }
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n")?;
    let headers = std::str::from_utf8(&raw[..split]).ok()?;
    let status = headers.lines().next()?.split_ascii_whitespace().nth(1)?;
    let body = &raw[split + 4..];
    if status == "200"
        && headers.lines().any(|line| {
            line.split_once(':').is_some_and(|(name, value)| {
                name.eq_ignore_ascii_case("content-type")
                    && value.trim().eq_ignore_ascii_case("image/jpeg")
            })
        })
        && body.starts_with(b"\xff\xd8")
        && body.ends_with(b"\xff\xd9")
    {
        Some(body)
    } else {
        None
    }
}

pub fn start(source: app::AppSrc, consumers: Arc<AtomicU32>, fps: u32) {
    let frames: Arc<Mutex<Option<(Instant, Arc<Vec<u8>>)>>> = Arc::new(Mutex::new(None));
    let latest = frames.clone();
    let n = consumers.clone();
    let weak = source.downgrade();
    std::thread::spawn(move || {
        while weak.upgrade().is_some() {
            if n.load(Ordering::Relaxed) > 0 {
                if let Some(jpeg) = shared_frame() {
                    *latest.lock().unwrap() = Some((Instant::now(), Arc::new(jpeg)));
                }
            } else {
                *latest.lock().unwrap() = None;
            }
            std::thread::sleep(Duration::from_millis(200));
        }
    });
    let duration = Duration::from_nanos(1_000_000_000 / u64::from(fps.max(1)));
    let weak = source.downgrade();
    std::thread::spawn(move || {
        loop {
            let Some(source) = weak.upgrade() else { break };
            let current = frames
                .lock()
                .unwrap()
                .as_ref()
                .filter(|(at, _)| at.elapsed() < Duration::from_secs(3))
                .map(|(_, bytes)| bytes.clone());
            let buf = gst::Buffer::from_slice(
                current
                    .as_deref()
                    .map(Vec::as_slice)
                    .unwrap_or(PLACEHOLDER)
                    .to_vec(),
            );
            let _ = source.push_buffer(buf);
            drop(source);
            std::thread::sleep(duration);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validates_jpeg_response_before_forwarding() {
        let good = b"HTTP/1.0 200 OK\r\nContent-Type: image/jpeg\r\n\r\n\xff\xd8x\xff\xd9";
        assert_eq!(parse_response(good), Some(b"\xff\xd8x\xff\xd9".as_slice()));
        assert!(
            parse_response(b"HTTP/1.0 503 Busy\r\nContent-Type: application/json\r\n\r\n{}")
                .is_none()
        );
        assert!(parse_response(&good[..good.len() - 1]).is_none());
    }
}
