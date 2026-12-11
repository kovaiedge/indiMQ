//! Logging: stderr, an optional rotating file, and a ring buffer of recent
//! lines for the dashboard. The filter can be changed while running.

use std::{
    collections::VecDeque,
    fmt::Write as _,
    path::Path,
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

use indimq_config::{LogControl, LogLine};
use tracing::{field::Visit, Event, Level, Subscriber};
use tracing_appender::{non_blocking::WorkerGuard, rolling};
use tracing_subscriber::{layer::Context, prelude::*, reload, EnvFilter, Layer, Registry};

const RING: usize = 5000;

struct Ring(Mutex<VecDeque<LogLine>>);

struct RingLayer(Arc<Ring>);

struct Msg(String);

impl Visit for Msg {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0.insert_str(0, &format!("{value:?}"));
        } else {
            let _ = write!(self.0, " {}={value:?}", field.name());
        }
    }
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" {
            self.0.insert_str(0, value);
        } else {
            let _ = write!(self.0, " {}={value}", field.name());
        }
    }
}

fn level_name(l: &Level) -> &'static str {
    match *l {
        Level::ERROR => "error",
        Level::WARN => "warn",
        Level::INFO => "info",
        Level::DEBUG => "debug",
        Level::TRACE => "trace",
    }
}

fn rank(l: &str) -> u8 {
    match l {
        "error" => 0,
        "warn" => 1,
        "info" => 2,
        "debug" => 3,
        _ => 4,
    }
}

impl<S: Subscriber> Layer<S> for RingLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let mut m = Msg(String::new());
        event.record(&mut m);
        let line = LogLine {
            ts: SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0),
            level: level_name(event.metadata().level()),
            target: event.metadata().target().to_string(),
            message: m.0.trim().to_string(),
        };
        let mut b = self.0 .0.lock().unwrap();
        if b.len() >= RING {
            b.pop_front();
        }
        b.push_back(line);
    }
}

pub struct Logs {
    handle: reload::Handle<EnvFilter, Registry>,
    current: Mutex<String>,
    ring: Arc<Ring>,
    file: Option<String>,
}

impl LogControl for Logs {
    fn filter(&self) -> String {
        self.current.lock().unwrap().clone()
    }

    fn set_filter(&self, filter: &str) -> Result<(), String> {
        let f = EnvFilter::try_new(filter).map_err(|e| format!("log filter '{filter}': {e}"))?;
        self.handle.reload(f).map_err(|e| e.to_string())?;
        *self.current.lock().unwrap() = filter.to_string();
        Ok(())
    }

    fn recent(&self, limit: usize, min_level: Option<&str>, q: Option<&str>) -> Vec<LogLine> {
        let max = min_level.map(rank).unwrap_or(4);
        let q = q.map(|q| q.to_lowercase()).filter(|q| !q.is_empty());
        let b = self.ring.0.lock().unwrap();
        let mut out: Vec<LogLine> = b
            .iter()
            .rev()
            .filter(|l| rank(l.level) <= max)
            .filter(|l| q.as_ref().is_none_or(|q| l.message.to_lowercase().contains(q) || l.target.to_lowercase().contains(q)))
            .take(limit)
            .cloned()
            .collect();
        out.reverse();
        out
    }

    fn file(&self) -> Option<String> {
        self.file.clone()
    }
}

/// Install the global subscriber. `RUST_LOG` wins over `filter`.
pub fn init(filter: &str, file: Option<&Path>, rotation: &str, max_files: usize) -> Result<(Arc<Logs>, Option<WorkerGuard>), String> {
    let start = std::env::var("RUST_LOG").ok().filter(|v| !v.is_empty()).unwrap_or_else(|| filter.to_string());
    let env = EnvFilter::try_new(&start).map_err(|e| format!("broker.log '{start}': {e}"))?;
    let (filter_layer, handle) = reload::Layer::new(env);
    let ring = Arc::new(Ring(Mutex::new(VecDeque::with_capacity(RING))));
    let (file_layer, guard, desc) = match file {
        Some(p) => {
            let dir = p.parent().filter(|d| !d.as_os_str().is_empty()).unwrap_or(Path::new("."));
            let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("indimq.log");
            let rot = match rotation {
                "hourly" => rolling::Rotation::HOURLY,
                "never" => rolling::Rotation::NEVER,
                "daily" | "" => rolling::Rotation::DAILY,
                o => return Err(format!("broker.log_rotation: unknown '{o}' (daily, hourly, never)")),
            };
            let appender = rolling::Builder::new()
                .rotation(rot)
                .filename_prefix(name)
                .max_log_files(max_files.max(1))
                .build(dir)
                .map_err(|e| format!("broker.log_file {}: {e}", p.display()))?;
            let (w, g) = tracing_appender::non_blocking(appender);
            let layer = tracing_subscriber::fmt::layer().with_writer(w).with_ansi(false).with_target(true);
            (Some(layer), Some(g), Some(format!("{} ({rotation}, keep {})", p.display(), max_files.max(1))))
        }
        None => (None, None, None),
    };
    tracing_subscriber::registry()
        .with(filter_layer)
        .with(tracing_subscriber::fmt::layer().with_target(false))
        .with(file_layer)
        .with(RingLayer(ring.clone()))
        .try_init()
        .map_err(|e| e.to_string())?;
    Ok((Arc::new(Logs { handle, current: Mutex::new(start), ring, file: desc }), guard))
}
