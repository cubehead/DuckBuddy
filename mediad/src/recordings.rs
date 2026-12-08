//! V48 recording wire format, backed by the R16 shared camera broker.
//! Never opens a V4L2 device or records the WebRTC waiting image.
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use gst::prelude::*;
use gstreamer as gst;
use gstreamer_app::AppSrc;
use serde_json::{Value, json};
use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::{
    ffi::OsStrExt,
    fs::{OpenOptionsExt, PermissionsExt},
};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const MAX_CLIPS: usize = 16;
const MAX_BYTES: u64 = 32 * 1024 * 1024;
const CHUNK: usize = 12 * 1024;
const LIMIT: Duration = Duration::from_secs(120);
const PARTIAL: &str = ".current.partial";

#[derive(Default)]
struct State {
    active: Option<Arc<AtomicBool>>,
    phase: &'static str,
    error: Option<String>,
}

pub struct Recorder {
    root: PathBuf,
    rotate: u32,
    frame: fn() -> Option<Vec<u8>>,
    state: Mutex<State>,
}

impl Recorder {
    pub fn new(path: PathBuf, rotate: u32) -> Result<Arc<Self>> {
        ensure!(
            path.is_absolute()
                && path.is_dir()
                && !path.is_symlink()
                && fs::metadata(&path)?.permissions().mode() & 0o077 == 0,
            "recording directory unavailable (use mode 0700)"
        );
        for element in [
            "appsrc",
            "jpegdec",
            "videoconvert",
            "x264enc",
            "h264parse",
            "mp4mux",
            "filesink",
        ] {
            ensure!(
                gst::ElementFactory::find(element).is_some(),
                "missing recording element {element}"
            );
        }
        let partial = path.join(PARTIAL);
        if partial.exists() {
            fs::remove_file(partial)?;
        }
        Ok(Arc::new(Self {
            root: path,
            rotate,
            frame: crate::duckbuddy_camera::recording_frame,
            state: Mutex::new(State::default()),
        }))
    }

    pub(crate) fn status(&self) -> Value {
        let state = self.state.lock().expect("recording state");
        json!({"state": if state.active.is_some() { state.phase } else { "idle" },
               "error":state.error })
    }

    fn list(&self) -> Result<Vec<Value>> {
        let mut entries = Vec::new();
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(id) = name.to_str().and_then(|name| name.strip_suffix(".mp4")) else {
                continue;
            };
            if !valid_id(id) || !entry.file_type()?.is_file() {
                continue;
            }
            let bytes = entry.metadata()?.len();
            if bytes > 0 && bytes <= MAX_BYTES {
                entries.push((id.to_owned(), json!({"id":id,"bytes":bytes})));
            }
        }
        entries.sort_unstable_by(|a, b| b.0.cmp(&a.0));
        Ok(entries
            .into_iter()
            .take(MAX_CLIPS)
            .map(|(_, value)| value)
            .collect())
    }

    fn chunk(&self, params: &Value) -> Result<Value> {
        let id = params["id"].as_str().context("missing clip ID")?;
        ensure!(valid_id(id), "invalid clip ID");
        let offset = params["offset"].as_u64().context("missing offset")?;
        let mut file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(self.root.join(format!("{id}.mp4")))?;
        let meta = file.metadata()?;
        let total = meta.len();
        ensure!(
            meta.is_file() && total <= MAX_BYTES && offset < total,
            "clip or offset invalid"
        );
        file.seek(SeekFrom::Start(offset))?;
        let mut bytes = vec![0u8; (total - offset).min(CHUNK as u64) as usize];
        file.read_exact(&mut bytes)?;
        Ok(json!({"id":id,"offset":offset,"total":total,"data":STANDARD.encode(bytes)}))
    }

    fn start(self: &Arc<Self>) -> Result<()> {
        let mut state = self.state.lock().expect("recording state");
        ensure!(state.active.is_none(), "a clip is already in progress");
        ensure!(
            self.list()?.len() < MAX_CLIPS,
            "the recording library is full"
        );
        let free = available_bytes(&self.root)?;
        ensure!(
            free >= 3 * MAX_BYTES,
            "not enough free space for a recording"
        );
        let ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
        let id = format!("clip-{ms:013}");
        ensure!(
            !self.root.join(format!("{id}.mp4")).exists(),
            "clip ID already exists"
        );
        let stop = Arc::new(AtomicBool::new(false));
        state.active = Some(stop.clone());
        state.phase = "starting";
        state.error = None;
        let this = self.clone();
        let task = std::thread::Builder::new()
            .name("mediad-recorder".into())
            .spawn(move || {
                let partial = this.root.join(PARTIAL);
                let finished = this.root.join(format!("{id}.mp4"));
                let phase_changed = |phase| {
                    let mut state = this.state.lock().expect("recording state");
                    if phase == "finishing" || !stop.load(Relaxed) {
                        state.phase = phase;
                    }
                };
                let result = write_shared_clip(&partial, &stop, phase_changed, this.frame)
                    .and_then(|()| {
                        let mut file = OpenOptions::new().read(true).write(true).open(&partial)?;
                        set_rotation(&mut file, this.rotate)?;
                        ensure!(
                            file.metadata()?.len() <= MAX_BYTES,
                            "clip exceeds size limit"
                        );
                        file.sync_all()?;
                        fs::rename(&partial, &finished)?;
                        Ok(())
                    });
                let mut state = this.state.lock().expect("recording state");
                if let Err(error) = result {
                    let _ = fs::remove_file(&partial);
                    tracing::warn!(%error, "recording not saved");
                    state.error = Some("录像未保存：共享摄像头、编码或磁盘写入异常。".into());
                }
                state.active = None;
            });
        if let Err(error) = task {
            state.active = None;
            return Err(error.into());
        }
        Ok(())
    }

    pub fn call(self: &Arc<Self>, method: &str, params: &Value) -> Result<Value> {
        match method {
            "media.recording.status" => Ok(self.status()),
            "media.recording.list" => Ok(json!({"clips":self.list()?})),
            "media.recording.chunk" => self.chunk(params),
            "media.recording.start" => {
                self.start()?;
                Ok(self.status())
            }
            "media.recording.stop" => {
                let mut state = self.state.lock().expect("recording state");
                if let Some(stop) = state.active.as_ref() {
                    stop.store(true, Relaxed);
                    state.phase = "finishing";
                }
                drop(state);
                Ok(self.status())
            }
            _ => bail!("unknown recording method"),
        }
    }
}

fn valid_id(id: &str) -> bool {
    id.strip_prefix("clip-")
        .is_some_and(|n| n.len() == 13 && n.bytes().all(|c| c.is_ascii_digit()))
}
fn available_bytes(p: &Path) -> Result<u64> {
    let p = CString::new(p.as_os_str().as_bytes())?;
    let mut info = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    ensure!(
        unsafe { libc::statvfs(p.as_ptr(), info.as_mut_ptr()) } == 0,
        "cannot check free space"
    );
    let info = unsafe { info.assume_init() };
    Ok(u64::try_from(info.f_bavail)?.saturating_mul(u64::try_from(info.f_frsize)?))
}

// MP4 player orientation lives in the track header matrix. The recorder muxes
// only the video track, so this leaves the audio and original MPP pixels untouched.
fn set_rotation(file: &mut File, rotate: u32) -> Result<()> {
    if rotate == 0 {
        return Ok(());
    }
    let moov = unique_box(file, 0, file.metadata()?.len(), *b"moov")?;
    let trak = track_by_handler(file, moov, *b"vide")?;
    let tkhd = unique_box(file, trak.0, trak.1, *b"tkhd")?;
    file.seek(SeekFrom::Start(tkhd.0))?;
    let mut version = [0u8; 1];
    file.read_exact(&mut version)?;
    let matrix = tkhd.0
        + match version[0] {
            0 => 40,
            1 => 52,
            _ => bail!("invalid track header version"),
        };
    ensure!(matrix + 44 <= tkhd.1, "truncated MP4 track header");
    let u = 1i32 << 16;
    file.seek(SeekFrom::Start(matrix + 36))?;
    let w = read_i32(file)?;
    let h = read_i32(file)?;
    ensure!(w > 0 && h > 0, "invalid MP4 display size");
    let fields: [i32; 9] = match rotate {
        90 => [0, u, 0, -u, 0, 0, h, 0, 1 << 30],
        180 => [-u, 0, 0, 0, -u, 0, w, h, 1 << 30],
        270 => [0, -u, 0, u, 0, 0, 0, w, 1 << 30],
        _ => bail!("invalid recording orientation"),
    };
    file.seek(SeekFrom::Start(matrix))?;
    for f in fields {
        file.write_all(&f.to_be_bytes())?;
    }
    Ok(())
}

fn read_i32(file: &mut File) -> Result<i32> {
    let mut n = [0u8; 4];
    file.read_exact(&mut n)?;
    Ok(i32::from_be_bytes(n))
}

fn track_by_handler(file: &mut File, moov: (u64, u64), kind: [u8; 4]) -> Result<(u64, u64)> {
    let mut found = None;
    for track in boxes(file, moov.0, moov.1, *b"trak")? {
        let mdia = unique_box(file, track.0, track.1, *b"mdia")?;
        let handler = unique_box(file, mdia.0, mdia.1, *b"hdlr")?;
        ensure!(handler.1 - handler.0 >= 12, "truncated MP4 handler");
        file.seek(SeekFrom::Start(handler.0 + 8))?;
        let mut tag = [0; 4];
        file.read_exact(&mut tag)?;
        if tag == kind {
            ensure!(found.is_none(), "duplicate MP4 track handler");
            found = Some(track);
        }
    }
    found.context("missing MP4 track handler")
}

fn unique_box(file: &mut File, offset: u64, end: u64, name: [u8; 4]) -> Result<(u64, u64)> {
    let found = boxes(file, offset, end, name)?;
    ensure!(found.len() == 1, "missing or duplicate MP4 atom");
    Ok(found[0])
}

fn boxes(file: &mut File, mut offset: u64, end: u64, name: [u8; 4]) -> Result<Vec<(u64, u64)>> {
    let mut found = Vec::new();
    while offset < end {
        ensure!(end - offset >= 8, "truncated MP4 atom");
        file.seek(SeekFrom::Start(offset))?;
        let mut header = [0u8; 8];
        file.read_exact(&mut header)?;
        let (len, head) = match u32::from_be_bytes(header[..4].try_into()?) {
            0 => (end - offset, 8),
            1 => {
                let mut n = [0u8; 8];
                file.read_exact(&mut n)?;
                (u64::from_be_bytes(n), 16)
            }
            n => (u64::from(n), 8),
        };
        ensure!(len >= head && len <= end - offset, "invalid MP4 atom size");
        if header[4..] == name {
            found.push((offset + head, offset + len));
        }
        offset += len;
    }
    Ok(found)
}

// The existing console owns the camera. Pull small, real preview JPEGs only
// while recording; the AppSrc queue is bounded and the waiting image is never used.
fn write_shared_clip(
    path: &Path,
    stop: &AtomicBool,
    phase: impl Fn(&'static str),
    frame: fn() -> Option<Vec<u8>>,
) -> Result<()> {
    let pipeline = gst::parse::launch(concat!(
        "appsrc name=record_source is-live=true do-timestamp=true format=time caps=image/jpeg,framerate=5/1 ! ",
        "jpegdec ! videoconvert ! video/x-raw,format=I420 ! ",
        "x264enc speed-preset=ultrafast tune=zerolatency bitrate=1600 key-int-max=10 ! ",
        "h264parse name=record_parser ! mp4mux ! filesink name=record_file"
    ))?.downcast::<gst::Pipeline>().map_err(|_| anyhow::anyhow!("invalid recording pipeline"))?;
    let source = pipeline
        .by_name("record_source")
        .context("missing recording source")?
        .downcast::<AppSrc>()
        .map_err(|_| anyhow::anyhow!("invalid recording source"))?;
    pipeline
        .by_name("record_file")
        .context("missing recorder sink")?
        .set_property("location", path.to_str().context("invalid recording path")?);
    let bytes = Arc::new(AtomicU64::new(0));
    let bounded = Arc::new(AtomicBool::new(false));
    let cap = bounded.clone();
    let count = bytes.clone();
    pipeline
        .by_name("record_parser")
        .context("missing parser")?
        .static_pad("src")
        .context("missing parser pad")?
        .add_probe(gst::PadProbeType::BUFFER, move |_, info| {
            if let Some(buffer) = info.buffer() {
                if cap.load(Relaxed)
                    || count
                        .fetch_update(Relaxed, Relaxed, |n| {
                            let next = n.saturating_add(buffer.size() as u64);
                            (next <= MAX_BYTES - 1024 * 1024).then_some(next)
                        })
                        .is_err()
                {
                    cap.store(true, Relaxed);
                    return gst::PadProbeReturn::Drop;
                }
            }
            gst::PadProbeReturn::Ok
        })
        .context("cannot cap recording size")?;
    struct Reset(gst::Pipeline);
    impl Drop for Reset {
        fn drop(&mut self) {
            let _ = self.0.set_state(gst::State::Null);
        }
    }
    let _reset = Reset(pipeline.clone());
    let bus = pipeline.bus().context("no recorder bus")?;
    pipeline.set_state(gst::State::Playing)?;
    let began = Instant::now();
    let mut last_frame = began;
    let mut reported = false;
    while !stop.load(Relaxed) && !bounded.load(Relaxed) && began.elapsed() < LIMIT {
        let next = Instant::now() + Duration::from_millis(200);
        if source.current_level_buffers() < 2 {
            if let Some(jpeg) = frame() {
                let mut buffer = gst::Buffer::from_mut_slice(jpeg);
                buffer
                    .get_mut()
                    .expect("new buffer")
                    .set_duration(gst::ClockTime::from_mseconds(200));
                source.push_buffer(buffer)?;
                last_frame = Instant::now();
            }
        }
        if !reported && bytes.load(Relaxed) > 0 {
            phase("recording");
            reported = true;
        }
        ensure!(
            last_frame.elapsed() < Duration::from_secs(6),
            "R16 preview source stalled"
        );
        if let Some(msg) = bus.timed_pop_filtered(
            gst::ClockTime::from_nseconds(
                next.saturating_duration_since(Instant::now()).as_nanos() as u64,
            ),
            &[gst::MessageType::Error, gst::MessageType::Eos],
        ) {
            match msg.view() {
                gst::MessageView::Error(error) => bail!("{}", error.error()),
                _ => bail!("recording source ended early"),
            }
        }
    }
    phase("finishing");
    source.end_of_stream()?;
    let msg = bus
        .timed_pop_filtered(
            gst::ClockTime::from_seconds(5),
            &[gst::MessageType::Eos, gst::MessageType::Error],
        )
        .context("MP4 did not finalize")?;
    ensure!(
        matches!(msg.view(), gst::MessageView::Eos(..)) && bytes.load(Relaxed) > 0,
        "MP4 contains no video"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v48_rpc_can_record_list_and_download_a_finalized_mp4() -> Result<()> {
        gst::init()?;
        let dir = tempfile::tempdir()?;
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700))?;
        let mut recorder = match Recorder::new(dir.path().to_owned(), 180) {
            Ok(recorder) => recorder,
            Err(error) if std::env::var_os("R16_REQUIRE_RECORDING_TEST").is_none() => {
                eprintln!("recording integration requires GStreamer runtime plugins: {error}");
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        Arc::get_mut(&mut recorder).unwrap().frame =
            || Some(include_bytes!("duckbuddy-wait.jpg").to_vec());
        assert_eq!(
            recorder.call("media.recording.status", &json!({}))?["state"],
            "idle"
        );
        recorder.call("media.recording.start", &json!({}))?;
        let timeout = Instant::now();
        while recorder.status()["state"] == "starting" && timeout.elapsed() < Duration::from_secs(4)
        {
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(
            recorder.status()["state"],
            "recording",
            "{}",
            recorder.status()
        );
        std::thread::sleep(Duration::from_millis(450));
        recorder.call("media.recording.stop", &json!({}))?;
        while recorder.status()["state"] != "idle" && timeout.elapsed() < Duration::from_secs(7) {
            std::thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(recorder.status()["state"], "idle");
        let clips = recorder.call("media.recording.list", &json!({}))?;
        let id = clips["clips"][0]["id"]
            .as_str()
            .context("clip not finalized")?;
        let reply = recorder.call("media.recording.chunk", &json!({"id":id,"offset":0}))?;
        let data = STANDARD.decode(reply["data"].as_str().context("no chunk")?)?;
        assert_eq!(&data[4..8], b"ftyp");
        assert!(
            recorder
                .call("media.recording.chunk", &json!({"id":"../x","offset":0}))
                .is_err()
        );
        Ok(())
    }
}
