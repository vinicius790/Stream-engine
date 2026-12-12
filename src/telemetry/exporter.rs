//! Production-grade Prometheus telemetry exporter and latency histogram tracker.
//!
//! This module provides in-memory metric registries and high-performance latency
//! histograms capable of exporting metrics in standard Prometheus text exposition
//! format as well as structured JSON for diagnostics and external ingestion.

use std::collections::{BTreeMap, BTreeSet};

/// Default latency histogram bucket upper bounds in microseconds.
/// Ranging from 10 µs to 10 seconds.
pub const DEFAULT_BUCKET_BOUNDS_US: &[u64] = &[
    10, 25, 50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000, 25_000, 50_000, 100_000, 250_000,
    500_000, 1_000_000, 2_500_000, 5_000_000, 10_000_000,
];

/// A latency histogram tracking microsecond execution times, computing summary
/// statistics (min, max, mean, percentiles), and rendering Prometheus histogram buckets.
#[derive(Debug, Clone, PartialEq)]
pub struct LatencyHistogram {
    count: u64,
    sum_us: u128,
    min_us: u64,
    max_us: u64,
    bucket_bounds: Vec<u64>,
    bucket_counts: Vec<u64>,
    samples: Vec<u64>,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self::new()
    }
}

impl LatencyHistogram {
    /// Creates a new `LatencyHistogram` with standard microsecond bucket bounds.
    pub fn new() -> Self {
        Self::with_buckets(DEFAULT_BUCKET_BOUNDS_US)
    }

    /// Creates a new `LatencyHistogram` with custom bucket upper bounds in microseconds.
    pub fn with_buckets(buckets: &[u64]) -> Self {
        let mut sorted_bounds = buckets.to_vec();
        sorted_bounds.sort_unstable();
        sorted_bounds.dedup();
        let bucket_counts = vec![0u64; sorted_bounds.len()];
        Self {
            count: 0,
            sum_us: 0,
            min_us: 0,
            max_us: 0,
            bucket_bounds: sorted_bounds,
            bucket_counts,
            samples: Vec::new(),
        }
    }

    /// Records a single latency sample in microseconds.
    pub fn record_us(&mut self, latency_us: u64) {
        if self.count == 0 {
            self.min_us = latency_us;
            self.max_us = latency_us;
        } else {
            if latency_us < self.min_us {
                self.min_us = latency_us;
            }
            if latency_us > self.max_us {
                self.max_us = latency_us;
            }
        }
        self.count += 1;
        self.sum_us = self.sum_us.saturating_add(latency_us as u128);

        // Update cumulative Prometheus bucket counters
        for (idx, &bound) in self.bucket_bounds.iter().enumerate() {
            if latency_us <= bound {
                self.bucket_counts[idx] += 1;
            }
        }

        // Keep up to 100,000 samples for high-precision percentile calculation
        if self.samples.len() < 100_000 {
            self.samples.push(latency_us);
        }
    }

    /// Merges another `LatencyHistogram` into `self`.
    pub fn merge(&mut self, other: &Self) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            self.min_us = other.min_us;
            self.max_us = other.max_us;
        } else {
            if other.min_us < self.min_us {
                self.min_us = other.min_us;
            }
            if other.max_us > self.max_us {
                self.max_us = other.max_us;
            }
        }
        self.count += other.count;
        self.sum_us = self.sum_us.saturating_add(other.sum_us);

        // Merge bucket counts
        if self.bucket_bounds == other.bucket_bounds {
            for (i, &cnt) in other.bucket_counts.iter().enumerate() {
                self.bucket_counts[i] += cnt;
            }
        } else {
            for (other_idx, &other_bound) in other.bucket_bounds.iter().enumerate() {
                if let Some(pos) = self.bucket_bounds.iter().position(|&b| b == other_bound) {
                    self.bucket_counts[pos] += other.bucket_counts[other_idx];
                }
            }
        }

        // Merge sample buffer respecting cap
        let remaining_cap = 100_000usize.saturating_sub(self.samples.len());
        if remaining_cap > 0 {
            let to_take = remaining_cap.min(other.samples.len());
            self.samples.extend_from_slice(&other.samples[..to_take]);
        }
    }

    /// Returns the total number of recorded observations.
    #[inline]
    pub fn count(&self) -> u64 {
        self.count
    }

    /// Returns the total sum of recorded latencies in microseconds.
    #[inline]
    pub fn sum_us(&self) -> u128 {
        self.sum_us
    }

    /// Returns the minimum recorded latency in microseconds, or 0 if empty.
    #[inline]
    pub fn min_us(&self) -> u64 {
        if self.count == 0 {
            0
        } else {
            self.min_us
        }
    }

    /// Returns the maximum recorded latency in microseconds, or 0 if empty.
    #[inline]
    pub fn max_us(&self) -> u64 {
        if self.count == 0 {
            0
        } else {
            self.max_us
        }
    }

    /// Returns the arithmetic mean latency in microseconds, or 0.0 if empty.
    #[inline]
    pub fn mean_us(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.sum_us as f64 / self.count as f64
        }
    }

    /// Computes the given percentile (e.g., 50.0 for p50, 99.0 for p99, or 0.99).
    pub fn percentile_us(&self, p: f64) -> u64 {
        if self.count == 0 {
            return 0;
        }

        let ratio = if p > 1.0 {
            (p / 100.0).clamp(0.0, 1.0)
        } else {
            p.clamp(0.0, 1.0)
        };

        if !self.samples.is_empty() {
            let mut sorted = self.samples.clone();
            sorted.sort_unstable();
            if ratio <= 0.0 {
                return sorted[0];
            }
            if ratio >= 1.0 {
                return *sorted.last().unwrap_or(&0);
            }
            let rank = ((sorted.len() as f64) * ratio).ceil() as usize;
            let idx = rank.saturating_sub(1).min(sorted.len() - 1);
            sorted[idx]
        } else {
            // Fallback estimation using histogram buckets
            let target = ((self.count as f64) * ratio).ceil() as u64;
            for (i, &bound) in self.bucket_bounds.iter().enumerate() {
                if self.bucket_counts[i] >= target {
                    return bound;
                }
            }
            self.max_us
        }
    }

    /// Formats this histogram into Prometheus exposition text lines.
    pub fn to_prometheus(&self, metric_name: &str) -> String {
        let mut out = String::new();
        out.push_str(&format!(
            "# HELP {} Latency histogram in microseconds\n",
            metric_name
        ));
        out.push_str(&format!("# TYPE {} histogram\n", metric_name));
        for (i, &bound) in self.bucket_bounds.iter().enumerate() {
            out.push_str(&format!(
                "{}_bucket{{le=\"{}\"}} {}\n",
                metric_name, bound, self.bucket_counts[i]
            ));
        }
        out.push_str(&format!(
            "{}_bucket{{le=\"+Inf\"}} {}\n",
            metric_name, self.count
        ));
        out.push_str(&format!("{}_sum {}\n", metric_name, self.sum_us));
        out.push_str(&format!("{}_count {}\n", metric_name, self.count));
        out
    }
}

/// A centralized registry managing counters, labeled counters, gauges, and latency histograms.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PrometheusRegistry {
    counters: BTreeMap<String, u64>,
    labeled_counters: BTreeMap<String, BTreeMap<(String, String), u64>>,
    gauges: BTreeMap<String, f64>,
    histograms: BTreeMap<String, LatencyHistogram>,
}

impl PrometheusRegistry {
    /// Creates an empty metric registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Increments an unlabeled counter metric by `delta`.
    pub fn inc_counter(&mut self, name: &str, delta: u64) {
        *self.counters.entry(name.to_string()).or_insert(0) += delta;
    }

    /// Increments a labeled counter metric with a specific key-value label pair.
    pub fn inc_labeled_counter(
        &mut self,
        name: &str,
        label_key: &str,
        label_val: &str,
        delta: u64,
    ) {
        *self
            .labeled_counters
            .entry(name.to_string())
            .or_default()
            .entry((label_key.to_string(), label_val.to_string()))
            .or_insert(0) += delta;
    }

    /// Sets the value of a gauge metric.
    pub fn set_gauge(&mut self, name: &str, val: f64) {
        self.gauges.insert(name.to_string(), val);
    }

    /// Registers or updates a latency histogram under `name`.
    pub fn register_histogram(&mut self, name: &str, hist: LatencyHistogram) {
        self.histograms.insert(name.to_string(), hist);
    }

    /// Retrieves an unlabeled counter value if present.
    pub fn get_counter(&self, name: &str) -> Option<u64> {
        self.counters.get(name).copied()
    }

    /// Retrieves a labeled counter value if present.
    pub fn get_labeled_counter(&self, name: &str, label_key: &str, label_val: &str) -> Option<u64> {
        self.labeled_counters
            .get(name)
            .and_then(|m| m.get(&(label_key.to_string(), label_val.to_string())))
            .copied()
    }

    /// Retrieves a gauge value if present.
    pub fn get_gauge(&self, name: &str) -> Option<f64> {
        self.gauges.get(name).copied()
    }

    /// Retrieves a reference to a registered histogram if present.
    pub fn get_histogram(&self, name: &str) -> Option<&LatencyHistogram> {
        self.histograms.get(name)
    }

    /// Renders all registered metrics into standard Prometheus text exposition format.
    pub fn render_text(&self) -> String {
        let mut out = String::new();

        // Collect distinct counter names
        let mut all_counters = BTreeSet::new();
        all_counters.extend(self.counters.keys().cloned());
        all_counters.extend(self.labeled_counters.keys().cloned());

        for name in all_counters {
            out.push_str(&format!("# TYPE {} counter\n", name));
            if let Some(val) = self.counters.get(&name) {
                out.push_str(&format!("{} {}\n", name, val));
            }
            if let Some(labels) = self.labeled_counters.get(&name) {
                for ((k, v), val) in labels {
                    out.push_str(&format!("{}{{{}=\"{}\"}} {}\n", name, k, v, val));
                }
            }
        }

        // Gauges
        for (name, val) in &self.gauges {
            out.push_str(&format!("# TYPE {} gauge\n", name));
            out.push_str(&format!("{} {}\n", name, val));
        }

        // Histograms
        for (name, hist) in &self.histograms {
            out.push_str(&hist.to_prometheus(name));
        }

        out
    }

    /// Renders all registered metrics into a well-structured JSON document.
    pub fn render_json(&self) -> String {
        let mut out = String::new();
        out.push_str("{\n");

        // Counters
        out.push_str("  \"counters\": {");
        if self.counters.is_empty() {
            out.push_str("},\n");
        } else {
            out.push('\n');
            let total = self.counters.len();
            for (idx, (k, v)) in self.counters.iter().enumerate() {
                out.push_str(&format!("    \"{}\": {}", escape_json(k), v));
                if idx + 1 < total {
                    out.push_str(",\n");
                } else {
                    out.push('\n');
                }
            }
            out.push_str("  },\n");
        }

        // Labeled counters
        out.push_str("  \"labeled_counters\": {");
        if self.labeled_counters.is_empty() {
            out.push_str("},\n");
        } else {
            out.push('\n');
            let total_names = self.labeled_counters.len();
            for (n_idx, (name, entries)) in self.labeled_counters.iter().enumerate() {
                out.push_str(&format!("    \"{}\": [\n", escape_json(name)));
                let total_entries = entries.len();
                for (e_idx, ((k, v), count)) in entries.iter().enumerate() {
                    out.push_str("      {\n");
                    out.push_str(&format!("        \"label_key\": \"{}\",\n", escape_json(k)));
                    out.push_str(&format!("        \"label_val\": \"{}\",\n", escape_json(v)));
                    out.push_str(&format!("        \"value\": {}\n", count));
                    out.push_str("      }");
                    if e_idx + 1 < total_entries {
                        out.push_str(",\n");
                    } else {
                        out.push('\n');
                    }
                }
                out.push_str("    ]");
                if n_idx + 1 < total_names {
                    out.push_str(",\n");
                } else {
                    out.push('\n');
                }
            }
            out.push_str("  },\n");
        }

        // Gauges
        out.push_str("  \"gauges\": {");
        if self.gauges.is_empty() {
            out.push_str("},\n");
        } else {
            out.push('\n');
            let total = self.gauges.len();
            for (idx, (k, v)) in self.gauges.iter().enumerate() {
                out.push_str(&format!("    \"{}\": {}", escape_json(k), v));
                if idx + 1 < total {
                    out.push_str(",\n");
                } else {
                    out.push('\n');
                }
            }
            out.push_str("  },\n");
        }

        // Histograms
        out.push_str("  \"histograms\": {");
        if self.histograms.is_empty() {
            out.push_str("}\n");
        } else {
            out.push('\n');
            let total = self.histograms.len();
            for (idx, (name, hist)) in self.histograms.iter().enumerate() {
                out.push_str(&format!("    \"{}\": {{\n", escape_json(name)));
                out.push_str(&format!("      \"count\": {},\n", hist.count()));
                out.push_str(&format!("      \"sum_us\": {},\n", hist.sum_us()));
                out.push_str(&format!("      \"min_us\": {},\n", hist.min_us()));
                out.push_str(&format!("      \"max_us\": {},\n", hist.max_us()));
                out.push_str(&format!("      \"mean_us\": {:.2},\n", hist.mean_us()));
                out.push_str(&format!(
                    "      \"p50_us\": {},\n",
                    hist.percentile_us(50.0)
                ));
                out.push_str(&format!(
                    "      \"p90_us\": {},\n",
                    hist.percentile_us(90.0)
                ));
                out.push_str(&format!("      \"p99_us\": {}\n", hist.percentile_us(99.0)));
                out.push_str("    }");
                if idx + 1 < total {
                    out.push_str(",\n");
                } else {
                    out.push('\n');
                }
            }
            out.push_str("  }\n");
        }

        out.push_str("}\n");
        out
    }
}

/// Helper function to escape JSON strings.
fn escape_json(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            other => out.push(other),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_histogram_empty() {
        let h = LatencyHistogram::new();
        assert_eq!(h.count(), 0);
        assert_eq!(h.sum_us(), 0);
        assert_eq!(h.min_us(), 0);
        assert_eq!(h.max_us(), 0);
        assert_eq!(h.mean_us(), 0.0);
        assert_eq!(h.percentile_us(50.0), 0);
    }

    #[test]
    fn test_histogram_record_and_summary() {
        let mut h = LatencyHistogram::new();
        h.record_us(100);
        h.record_us(200);
        h.record_us(300);

        assert_eq!(h.count(), 3);
        assert_eq!(h.sum_us(), 600);
        assert_eq!(h.min_us(), 100);
        assert_eq!(h.max_us(), 300);
        assert!((h.mean_us() - 200.0).abs() < 1e-6);
    }

    #[test]
    fn test_histogram_percentiles() {
        let mut h = LatencyHistogram::new();
        for val in 1..=100 {
            h.record_us(val * 10);
        }

        assert_eq!(h.count(), 100);
        assert_eq!(h.min_us(), 10);
        assert_eq!(h.max_us(), 1000);
        assert_eq!(h.percentile_us(0.0), 10);
        assert_eq!(h.percentile_us(50.0), 500);
        assert_eq!(h.percentile_us(0.5), 500);
        assert_eq!(h.percentile_us(90.0), 900);
        assert_eq!(h.percentile_us(99.0), 990);
        assert_eq!(h.percentile_us(100.0), 1000);
    }

    #[test]
    fn test_histogram_merge() {
        let mut h1 = LatencyHistogram::new();
        h1.record_us(100);
        h1.record_us(200);

        let mut h2 = LatencyHistogram::new();
        h2.record_us(300);
        h2.record_us(400);

        h1.merge(&h2);

        assert_eq!(h1.count(), 4);
        assert_eq!(h1.sum_us(), 1000);
        assert_eq!(h1.min_us(), 100);
        assert_eq!(h1.max_us(), 400);
        assert!((h1.mean_us() - 250.0).abs() < 1e-6);
    }

    #[test]
    fn test_histogram_to_prometheus() {
        let mut h = LatencyHistogram::new();
        h.record_us(20);
        h.record_us(80);

        let output = h.to_prometheus("request_latency_us");
        assert!(output.contains("# TYPE request_latency_us histogram"));
        assert!(output.contains("request_latency_us_bucket{le=\"25\"} 1"));
        assert!(output.contains("request_latency_us_bucket{le=\"100\"} 2"));
        assert!(output.contains("request_latency_us_bucket{le=\"+Inf\"} 2"));
        assert!(output.contains("request_latency_us_sum 100"));
        assert!(output.contains("request_latency_us_count 2"));
    }

    #[test]
    fn test_registry_counter() {
        let mut reg = PrometheusRegistry::new();
        reg.inc_counter("pipeline_events_total", 5);
        reg.inc_counter("pipeline_events_total", 3);

        assert_eq!(reg.get_counter("pipeline_events_total"), Some(8));
        assert_eq!(reg.get_counter("unknown"), None);
    }

    #[test]
    fn test_registry_labeled_counter() {
        let mut reg = PrometheusRegistry::new();
        reg.inc_labeled_counter("http_requests_total", "method", "POST", 10);
        reg.inc_labeled_counter("http_requests_total", "method", "GET", 25);
        reg.inc_labeled_counter("http_requests_total", "method", "POST", 5);

        assert_eq!(
            reg.get_labeled_counter("http_requests_total", "method", "POST"),
            Some(15)
        );
        assert_eq!(
            reg.get_labeled_counter("http_requests_total", "method", "GET"),
            Some(25)
        );
        assert_eq!(
            reg.get_labeled_counter("http_requests_total", "method", "DELETE"),
            None
        );
    }

    #[test]
    fn test_registry_gauge() {
        let mut reg = PrometheusRegistry::new();
        reg.set_gauge("buffer_utilization", 0.75);
        assert_eq!(reg.get_gauge("buffer_utilization"), Some(0.75));

        reg.set_gauge("buffer_utilization", 0.90);
        assert_eq!(reg.get_gauge("buffer_utilization"), Some(0.90));
    }

    #[test]
    fn test_registry_register_histogram() {
        let mut reg = PrometheusRegistry::new();
        let mut h = LatencyHistogram::new();
        h.record_us(50);
        h.record_us(150);

        reg.register_histogram("stream_batch_duration_us", h);

        let retrieved = reg
            .get_histogram("stream_batch_duration_us")
            .expect("histogram should exist");
        assert_eq!(retrieved.count(), 2);
        assert_eq!(retrieved.min_us(), 50);
        assert_eq!(retrieved.max_us(), 150);
    }

    #[test]
    fn test_registry_render_text() {
        let mut reg = PrometheusRegistry::new();
        reg.inc_counter("messages_processed", 42);
        reg.inc_labeled_counter("http_responses", "status", "200", 100);
        reg.set_gauge("memory_allocated_mb", 512.0);

        let mut hist = LatencyHistogram::new();
        hist.record_us(500);
        reg.register_histogram("dispatch_latency_us", hist);

        let rendered = reg.render_text();
        assert!(rendered.contains("# TYPE messages_processed counter"));
        assert!(rendered.contains("messages_processed 42"));
        assert!(rendered.contains("http_responses{status=\"200\"} 100"));
        assert!(rendered.contains("# TYPE memory_allocated_mb gauge"));
        assert!(rendered.contains("memory_allocated_mb 512"));
        assert!(rendered.contains("# TYPE dispatch_latency_us histogram"));
        assert!(rendered.contains("dispatch_latency_us_count 1"));
    }

    #[test]
    fn test_registry_render_json() {
        let mut reg = PrometheusRegistry::new();
        reg.inc_counter("orders_total", 10);
        reg.inc_labeled_counter("errors_total", "code", "TIMEOUT", 2);
        reg.set_gauge("cpu_usage_pct", 34.5);

        let mut hist = LatencyHistogram::new();
        hist.record_us(100);
        hist.record_us(200);
        reg.register_histogram("query_time_us", hist);

        let json = reg.render_json();
        assert!(json.contains("\"counters\":"));
        assert!(json.contains("\"orders_total\": 10"));
        assert!(json.contains("\"labeled_counters\":"));
        assert!(json.contains("\"label_key\": \"code\""));
        assert!(json.contains("\"label_val\": \"TIMEOUT\""));
        assert!(json.contains("\"gauges\":"));
        assert!(json.contains("\"cpu_usage_pct\": 34.5"));
        assert!(json.contains("\"histograms\":"));
        assert!(json.contains("\"query_time_us\": {"));
        assert!(json.contains("\"count\": 2"));
    }
}
