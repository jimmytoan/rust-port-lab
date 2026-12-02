use indexmap::IndexMap;
use serde_json::{Map, Value, json};
use std::{
    collections::{HashMap, VecDeque},
    sync::Mutex,
};

#[derive(Default)]
pub struct Metrics(Mutex<Routes>);

#[derive(Default)]
struct Routes {
    sampled: IndexMap<String, Counters>,
    unsampled_errors: HashMap<String, u64>,
}

#[derive(Default)]
struct Counters {
    samples: VecDeque<f64>,
    count: u64,
    errors: u64,
}

impl Metrics {
    pub fn record(&self, group: &str, handled: bool, server_error: bool, ms: f64) {
        let mut all = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if !handled && !all.sampled.contains_key(group) {
            if server_error {
                *all.unsampled_errors.entry(group.into()).or_default() += 1;
            }
            return;
        }
        let previous_errors = all.unsampled_errors.remove(group).unwrap_or_default();
        let row = all.sampled.entry(group.into()).or_default();
        row.errors += previous_errors;
        if handled {
            if row.samples.len() == 500 {
                row.samples.pop_front();
            }
            row.samples.push_back(ms);
            row.count += 1;
        }
        if server_error {
            row.errors += 1;
        }
    }

    pub fn snapshot(&self) -> Map<String, Value> {
        let all = self.0.lock().unwrap_or_else(|e| e.into_inner());
        all.sampled.iter().filter_map(|(route,row)| {
            let n = row.samples.len();
            if n == 0 { return None; }
            let mut s: Vec<f64> = row.samples.iter().copied().collect();
            s.sort_unstable_by(f64::total_cmp);
            let i95 = ((n as f64 * 0.95) as usize).checked_sub(1).unwrap_or(n-1);
            // Decimal formatting rounds like Python, without rounding a scaled intermediate.
            let round = |n: f64| format!("{n:.1}").parse::<f64>().unwrap_or(n);
            Some((route.clone(),json!({
                "count":row.count,"errors":row.errors,"p50_ms":round(s[n/2]),"p95_ms":round(s[i95]),
            })))
        }).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generic_errors_are_not_samples_and_single_sample_has_p95() {
        let m = Metrics::default();
        m.record("cart", false, true, 999.0);
        assert!(m.snapshot().is_empty());
        m.record("health", true, false, 0.0);
        m.record("cart", true, true, 1.25);
        let report = m.snapshot();
        assert_eq!(report.keys().collect::<Vec<_>>(), ["health", "cart"]);
        assert_eq!(
            report["cart"],
            json!({"count": 1, "errors": 2, "p50_ms": 1.2, "p95_ms": 1.2})
        );
    }

    #[test]
    fn retains_only_the_last_500_latencies() {
        let m = Metrics::default();
        for i in 0..510 {
            m.record("products", true, false, i as f64);
        }
        assert_eq!(
            m.snapshot()["products"],
            json!({"count": 510, "errors": 0, "p50_ms": 260.0, "p95_ms": 484.0})
        );
    }
}
