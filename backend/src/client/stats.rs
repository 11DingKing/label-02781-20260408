use chrono::Local;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::time::{interval, Duration};

#[derive(Debug, Clone)]
pub struct TrafficStats {
    pub total_bytes_in: u64,
    pub total_bytes_out: u64,
    pub traffic_per_min: f64,
}

impl Default for TrafficStats {
    fn default() -> Self {
        Self {
            total_bytes_in: 0,
            total_bytes_out: 0,
            traffic_per_min: 0.0,
        }
    }
}

impl TrafficStats {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_incoming(&mut self, bytes: usize) {
        self.total_bytes_in += bytes as u64;
    }

    pub fn add_outgoing(&mut self, bytes: usize) {
        self.total_bytes_out += bytes as u64;
    }

    pub fn total(&self) -> u64 {
        self.total_bytes_in + self.total_bytes_out
    }
}

#[derive(Debug, Clone)]
pub struct LogBuffer {
    logs: Vec<String>,
    max_size: usize,
}

impl Default for LogBuffer {
    fn default() -> Self {
        Self {
            logs: Vec::new(),
            max_size: 200,
        }
    }
}

impl LogBuffer {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_size(max_size: usize) -> Self {
        Self {
            logs: Vec::new(),
            max_size,
        }
    }

    pub fn add(&mut self, msg: &str) {
        let ts = Local::now().format("%H:%M:%S").to_string();
        let entry = format!("[{}] {}", ts, msg);
        self.logs.push(entry);
        if self.logs.len() > self.max_size {
            self.logs.drain(0..self.logs.len() - self.max_size);
        }
    }

    pub fn logs(&self) -> &[String] {
        &self.logs
    }

    pub fn len(&self) -> usize {
        self.logs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.logs.is_empty()
    }
}

pub type SharedTrafficStats = Arc<Mutex<TrafficStats>>;
pub type SharedLogBuffer = Arc<Mutex<LogBuffer>>;

pub async fn traffic_calculator(stats: SharedTrafficStats) {
    let mut tick = interval(Duration::from_secs(60));
    let mut last_total: u64 = 0;

    loop {
        tick.tick().await;

        let mut s = stats.lock().await;
        let current_total = s.total();
        let diff = current_total - last_total;
        s.traffic_per_min = diff as f64 / 1024.0;
        last_total = current_total;
    }
}
