//! Every log line a test binary writes, captured by one global subscriber, so
//! lines from spawned tasks on any worker thread are seen. Each test filters
//! on its own marker (its namespace).

use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

/// Installs the subscriber on first use and returns the buffer.
pub fn captured() -> Arc<Mutex<Vec<u8>>> {
    static LINES: OnceLock<Arc<Mutex<Vec<u8>>>> = OnceLock::new();
    LINES
        .get_or_init(|| {
            let lines = Arc::new(Mutex::new(Vec::new()));
            let sink = Arc::clone(&lines);
            tracing_subscriber::fmt()
                .with_writer(move || Sink(Arc::clone(&sink)))
                .with_ansi(false)
                .init();
            lines
        })
        .clone()
}

struct Sink(Arc<Mutex<Vec<u8>>>);

impl Write for Sink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Every captured line holding `marker`.
pub fn lines_with(marker: &str) -> Vec<String> {
    let bytes = captured()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    String::from_utf8_lossy(&bytes)
        .lines()
        .filter(|l| l.contains(marker))
        .map(str::to_owned)
        .collect()
}
