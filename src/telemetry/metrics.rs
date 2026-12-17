use super::models::METRIC_IDLE_RETENTION;
use super::TelemetryStore;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;

impl TelemetryStore {
    pub fn set_backend_gauge(&self, backend_name: &str, kind: &str, up: bool) {
        if let Ok(mut m) = self.metrics.lock() {
            m.backend_up.insert(
                (backend_name.to_string(), kind.to_string()),
                if up { 1 } else { 0 },
            );
        }
    }

    pub fn set_model_context_gauge(&self, backend_name: &str, model: &str, ctx: i64) {
        if let Ok(mut m) = self.metrics.lock() {
            m.model_context
                .insert((backend_name.to_string(), model.to_string()), ctx);
        }
    }

    /// Removes stale Prometheus state: gauges for deleted backends or unloaded models, plus request
    /// series whose backend is gone and that saw no traffic inside `METRIC_IDLE_RETENTION`.
    pub fn prune_metrics(
        &self,
        live_backends: &HashSet<(String, String)>,
        live_models: &HashSet<(String, String)>,
        live_backend_names: &HashSet<String>,
    ) {
        if let Ok(mut m) = self.metrics.lock() {
            m.backend_up.retain(|k, _| live_backends.contains(k));
            m.model_context.retain(|k, _| live_models.contains(k));
            m.series.retain(|k, s| {
                live_backend_names.contains(&k.1) || s.last_seen.elapsed() < METRIC_IDLE_RETENTION
            });
            m.model_labels = m.series.keys().map(|k| k.2.clone()).collect();
        }
    }

    pub fn inc_owu_sync(&self, ok: bool) {
        if ok {
            self.owu_sync_ok.fetch_add(1, Ordering::Relaxed);
        } else {
            self.owu_sync_err.fetch_add(1, Ordering::Relaxed);
        }
    }


    pub fn render_prometheus(&self) -> String {
        let Ok(m) = self.metrics.lock() else {
            return String::new();
        };
        let mut out = String::with_capacity(4096);

        out.push_str("# HELP uem_requests_total Total inference requests handled by UEM\n");
        out.push_str("# TYPE uem_requests_total counter\n");
        let mut prompt_tot: HashMap<(&str, &str, &str), u64> = HashMap::new();
        let mut completion_tot: HashMap<(&str, &str, &str), u64> = HashMap::new();
        let mut dur_sum_tot: HashMap<(&str, &str, &str), u64> = HashMap::new();
        let mut dur_n_tot: HashMap<(&str, &str, &str), u64> = HashMap::new();
        let mut ttft_sum_tot: HashMap<(&str, &str, &str), u64> = HashMap::new();
        let mut ttft_n_tot: HashMap<(&str, &str, &str), u64> = HashMap::new();
        for ((client, backend, model, endpoint, status), s) in &m.series {
            out.push_str(&format!(
                "uem_requests_total{{client=\"{}\",backend=\"{}\",model=\"{}\",endpoint=\"{}\",status=\"{}\"}} {}\n",
                esc(client), esc(backend), esc(model), esc(endpoint), status, s.requests
            ));
            let k = (client.as_str(), backend.as_str(), model.as_str());
            *prompt_tot.entry(k).or_insert(0) += s.prompt;
            *completion_tot.entry(k).or_insert(0) += s.completion;
            *dur_sum_tot.entry(k).or_insert(0) += s.dur_sum;
            *dur_n_tot.entry(k).or_insert(0) += s.dur_n;
            *ttft_sum_tot.entry(k).or_insert(0) += s.ttft_sum;
            *ttft_n_tot.entry(k).or_insert(0) += s.ttft_n;
        }

        out.push_str("# HELP uem_tokens_total Total tokens processed\n");
        out.push_str("# TYPE uem_tokens_total counter\n");
        for ((client, backend, model), val) in &prompt_tot {
            if *val == 0 {
                continue;
            }
            out.push_str(&format!(
                "uem_tokens_total{{client=\"{}\",backend=\"{}\",model=\"{}\",type=\"prompt\"}} {}\n",
                esc(client), esc(backend), esc(model), val
            ));
        }
        for ((client, backend, model), val) in &completion_tot {
            if *val == 0 {
                continue;
            }
            out.push_str(&format!(
                "uem_tokens_total{{client=\"{}\",backend=\"{}\",model=\"{}\",type=\"completion\"}} {}\n",
                esc(client), esc(backend), esc(model), val
            ));
        }

        out.push_str("# HELP uem_request_duration_ms_sum Sum of request durations in ms\n");
        out.push_str("# TYPE uem_request_duration_ms_sum counter\n");
        for ((client, backend, model), val) in &dur_sum_tot {
            out.push_str(&format!(
                "uem_request_duration_ms_sum{{client=\"{}\",backend=\"{}\",model=\"{}\"}} {}\n",
                esc(client), esc(backend), esc(model), val
            ));
        }
        out.push_str("# HELP uem_request_duration_ms_count Count of timed requests\n");
        out.push_str("# TYPE uem_request_duration_ms_count counter\n");
        for ((client, backend, model), val) in &dur_n_tot {
            out.push_str(&format!(
                "uem_request_duration_ms_count{{client=\"{}\",backend=\"{}\",model=\"{}\"}} {}\n",
                esc(client), esc(backend), esc(model), val
            ));
        }

        out.push_str("# HELP uem_ttft_ms_sum Sum of TTFT in ms (streaming responses only)\n");
        out.push_str("# TYPE uem_ttft_ms_sum counter\n");
        for (k @ (client, backend, model), val) in &ttft_sum_tot {
            if ttft_n_tot.get(k).copied().unwrap_or(0) == 0 {
                continue;
            }
            out.push_str(&format!(
                "uem_ttft_ms_sum{{client=\"{}\",backend=\"{}\",model=\"{}\"}} {}\n",
                esc(client), esc(backend), esc(model), val
            ));
        }
        out.push_str("# HELP uem_ttft_ms_count Count of TTFT observations (streaming only)\n");
        out.push_str("# TYPE uem_ttft_ms_count counter\n");
        for ((client, backend, model), val) in &ttft_n_tot {
            if *val == 0 {
                continue;
            }
            out.push_str(&format!(
                "uem_ttft_ms_count{{client=\"{}\",backend=\"{}\",model=\"{}\"}} {}\n",
                esc(client), esc(backend), esc(model), val
            ));
        }

        out.push_str("# HELP uem_backend_up Backend reachability (1=up, 0=down)\n");
        out.push_str("# TYPE uem_backend_up gauge\n");
        for ((backend, kind), val) in &m.backend_up {
            out.push_str(&format!(
                "uem_backend_up{{backend=\"{}\",kind=\"{}\"}} {}\n",
                esc(backend), esc(kind), val
            ));
        }

        out.push_str("# HELP uem_model_context_tokens Detected context window per model\n");
        out.push_str("# TYPE uem_model_context_tokens gauge\n");
        for ((backend, model), val) in &m.model_context {
            out.push_str(&format!(
                "uem_model_context_tokens{{backend=\"{}\",model=\"{}\"}} {}\n",
                esc(backend), esc(model), val
            ));
        }

        out.push_str("# HELP uem_owu_sync_total Open WebUI sync outcomes\n");
        out.push_str("# TYPE uem_owu_sync_total counter\n");
        out.push_str(&format!(
            "uem_owu_sync_total{{status=\"ok\"}} {}\n",
            self.owu_sync_ok.load(Ordering::Relaxed)
        ));
        out.push_str(&format!(
            "uem_owu_sync_total{{status=\"error\"}} {}\n",
            self.owu_sync_err.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP uem_scratch_flush_last_timestamp_seconds Unix timestamp of last scratch flush\n");
        out.push_str("# TYPE uem_scratch_flush_last_timestamp_seconds gauge\n");
        out.push_str(&format!(
            "uem_scratch_flush_last_timestamp_seconds {}\n",
            self.last_flush_unix.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP uem_telemetry_dropped_writes_total Dropped async scratch writes when queue is full\n");
        out.push_str("# TYPE uem_telemetry_dropped_writes_total counter\n");
        out.push_str(&format!(
            "uem_telemetry_dropped_writes_total {}\n",
            self.dropped_writes.load(Ordering::Relaxed)
        ));
        out.push_str("# HELP uem_telemetry_failed_writes_total Scratch SQLite writes rejected after queueing\n");
        out.push_str("# TYPE uem_telemetry_failed_writes_total counter\n");
        out.push_str(&format!(
            "uem_telemetry_failed_writes_total {}\n",
            self.failed_writes.load(Ordering::Relaxed)
        ));
        out.push_str("# HELP uem_scratch_body_bytes Bytes of captured bodies held in scratch SQLite\n");
        out.push_str("# TYPE uem_scratch_body_bytes gauge\n");
        out.push_str(&format!(
            "uem_scratch_body_bytes {}\n",
            self.body_bytes.load(Ordering::Relaxed)
        ));

        out
    }
}


fn esc(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

