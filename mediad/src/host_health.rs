//! Slow board telemetry, independent of the servo loop.
use std::fs;
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Default)]
pub struct Sample {
    pub cpu_temp_c: Option<f64>,
    pub soc_temp_c: Option<f64>,
    pub gpu_temp_c: Option<f64>,
    pub cpu_percent: Option<f64>,
    pub memory_total: Option<u64>,
    pub memory_available: Option<u64>,
}

#[derive(Default)]
struct Cache {
    at: Option<Instant>,
    cpu: Option<(u64, u64)>,
    sample: Sample,
}

fn counters(s: &str) -> Option<(u64, u64)> {
    let mut fields = s.lines().next()?.split_whitespace();
    if fields.next()? != "cpu" {
        return None;
    }
    let n: Vec<u64> = fields
        .take(8)
        .map(str::parse)
        .collect::<Result<_, _>>()
        .ok()?;
    Some((
        n.iter().try_fold(0u64, |a, b| a.checked_add(*b))?,
        n.get(3)?.checked_add(*n.get(4)?)?,
    ))
}

fn cpu_load(prev: (u64, u64), now: (u64, u64)) -> Option<f64> {
    let total = now.0.checked_sub(prev.0)?;
    let idle = now.1.checked_sub(prev.1)?;
    Some(100.0 * total.checked_sub(idle)? as f64 / total as f64).filter(|n| n.is_finite())
}

fn memory(s: &str) -> Option<(u64, u64)> {
    let read = |name| {
        let mut fields = s
            .lines()
            .find_map(|line| line.strip_prefix(name))?
            .split_whitespace();
        let kb = fields.next()?.parse::<u64>().ok()?;
        (fields.next()? == "kB").then_some(())?;
        kb.checked_mul(1024)
    };
    let (total, available) = (read("MemTotal:")?, read("MemAvailable:")?);
    (available <= total && total > 0).then_some((total, available))
}

fn parse_board_model(bytes: &[u8]) -> Option<&str> {
    let text = std::str::from_utf8(bytes.split(|b| *b == 0).next()?)
        .ok()?
        .trim();
    (!text.is_empty() && text.len() <= 128 && !text.chars().any(char::is_control)).then_some(text)
}

pub fn board_model() -> Option<&'static str> {
    static BOARD: LazyLock<Option<String>> = LazyLock::new(|| {
        [
            "/sys/firmware/devicetree/base/model",
            "/proc/device-tree/model",
        ]
        .iter()
        .find_map(|path| parse_board_model(&fs::read(path).ok()?).map(str::to_owned))
    });
    BOARD.as_deref()
}

pub fn usage() -> Sample {
    static CACHE: LazyLock<Mutex<Cache>> = LazyLock::new(|| Mutex::new(Cache::default()));
    let mut state = CACHE.lock().unwrap_or_else(|e| e.into_inner());
    let now = Instant::now();
    if state
        .at
        .is_some_and(|t| now.duration_since(t) < Duration::from_secs(3))
    {
        return state.sample;
    }
    let cpu = fs::read_to_string("/proc/stat")
        .ok()
        .and_then(|s| counters(&s));
    let mem = fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|s| memory(&s));
    let mut sample = Sample {
        cpu_percent: state.cpu.zip(cpu).and_then(|(a, b)| cpu_load(a, b)),
        memory_total: mem.map(|m| m.0),
        memory_available: mem.map(|m| m.1),
        ..Sample::default()
    };
    for zone in fs::read_dir("/sys/class/thermal")
        .into_iter()
        .flatten()
        .flatten()
    {
        if !zone
            .file_name()
            .to_string_lossy()
            .starts_with("thermal_zone")
        {
            continue;
        }
        let Ok(kind) = fs::read_to_string(zone.path().join("type")) else {
            continue;
        };
        let Some(temp) = fs::read_to_string(zone.path().join("temp"))
            .ok()
            .and_then(|s| s.trim().parse::<f64>().ok())
            .map(|m| m / 1000.0)
            .filter(|c| (0.0..=150.0).contains(c))
        else {
            continue;
        };
        let kind = kind.trim().to_ascii_lowercase();
        let offer = |slot: &mut Option<f64>| *slot = Some(slot.map_or(temp, |t| t.max(temp)));
        if kind.contains("gpu") {
            offer(&mut sample.gpu_temp_c);
        } else if kind.contains("cpu") {
            offer(&mut sample.cpu_temp_c);
        } else if kind.starts_with("soc") || kind == "ths" {
            offer(&mut sample.soc_temp_c);
        }
    }
    state.at = Some(now);
    state.cpu = cpu;
    state.sample = sample;
    sample
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn board_model_uses_device_tree_string() {
        assert_eq!(parse_board_model(b"Radxa ZERO 3W\0"), Some("Radxa ZERO 3W"));
        assert_eq!(
            parse_board_model(b"Orange Pi Zero 3W\0"),
            Some("Orange Pi Zero 3W")
        );
        assert_eq!(parse_board_model(b"\0"), None);
        assert_eq!(parse_board_model(b"invalid\nmodel"), None);
    }

    #[test]
    fn aggregate_cpu_includes_iowait_as_idle_and_excludes_guest() {
        let a = counters("cpu 100 10 20 200 10 1 2 3 40 5\ncpu0 1").unwrap();
        let b = counters("cpu 120 10 20 270 20 1 2 3 80 5").unwrap();
        assert_eq!(cpu_load(a, b), Some(20.0));
        assert_eq!(cpu_load(b, b), None);
        assert_eq!(cpu_load(b, a), None);
    }
    #[test]
    fn memory_in_bytes_never_overcommits() {
        assert_eq!(
            memory("MemTotal: 4096 kB\nMemAvailable: 3072 kB"),
            Some((4194304, 3145728))
        );
        assert_eq!(memory("MemTotal: 9 kB\nMemAvailable: 10 kB"), None);
    }
}
