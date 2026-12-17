use crate::testutil::*;
use axum::http::StatusCode;
use serde_json::json;

#[tokio::test]
async fn models_fail_closed_and_a_client_key_sees_its_exposure() {
    let env = TestEnv::new().await;
    let (status, _) = status_of(env.state.clone(), get_req("/v1/models", None)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, text) = status_of(
        env.state.clone(),
        get_req("/v1/models", Some(&env.client_key)),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(text.contains("\"object\":\"list\""), "{text}");
    assert!(text.contains("alpha"), "{text}");
}

/// `GET /v1/models` and the router must resolve a duplicate upstream id to the same backend.
#[tokio::test]
async fn listing_and_routing_pick_the_same_backend() {
    let env = TestEnv::new().await;
    // Second backend for the same upstream id. Its discovery row is written first, so a
    // first-match list scan would pick it even though it is unhealthy.
    let second = env
        .db
        .upsert_backend(
            None,
            "mock-b".to_string(),
            "llamacpp".to_string(),
            env.mock.base_url.clone(),
            None,
            false,
            true,
            vec![],
        )
        .unwrap();
    env.db
        .update_backend_health_no_reload(&second.id, false, Some("down"));
    env.db
        .update_backend_health_no_reload(&env.backend_id, true, None);
    let row = |backend_id: &str| crate::db::DiscoveredModel {
        backend_id: backend_id.to_string(),
        upstream_id: "alpha".to_string(),
        modality: "text".to_string(),
        context_length: Some(4096),
        max_output_tokens: None,
        raw_meta: json!({}),
        updated_at: String::new(),
    };
    env.db
        .replace_discovered_models_no_reload(&second.id, &[row(&second.id)]);
    env.db
        .replace_discovered_models_no_reload(&env.backend_id, &[row(&env.backend_id)]);
    env.db.reload_snapshot().unwrap();

    let open = env.add_client("listing", false);
    env.add_exposure(&open.id, "alpha", None, None);
    let key = env.new_client_key("listing-key", &open.id);

    let (status, text) = status_of(env.state.clone(), get_req("/v1/models", Some(&key))).await;
    assert_eq!(status, StatusCode::OK, "{text}");
    let listed: serde_json::Value = serde_json::from_str(&text).unwrap();
    let entry = listed["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["id"] == "alpha")
        .expect("alpha is listed");
    assert_eq!(entry["owned_by"], "mock-a", "{text}");

    let snap = env.db.snapshot();
    let (routed, _) =
        crate::proxy::find_discovered_for_upstream(&snap, "alpha").expect("alpha routes");
    assert_eq!(routed.name, entry["owned_by"].as_str().unwrap());

    let body = json!({"model": "alpha", "messages": [{"role": "user", "content": "hi"}]});
    let (status, _) = status_of(
        env.state.clone(),
        post_json("/v1/chat/completions", Some(&key), body),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(env.mock.last_body_json()["model"], "alpha");
}

#[tokio::test]
async fn chat_completion_proxies_to_the_backend_and_records_one_row() {
    let env = TestEnv::new().await;
    let body = json!({"model": "alpha", "messages": [{"role": "user", "content": "hi"}]});
    let (status, text) = status_of(
        env.state.clone(),
        post_json("/v1/chat/completions", Some(&env.client_key), body),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(text.contains("cmpl-test"), "{text}");
    assert_eq!(env.mock.last_path(), "/v1/chat/completions");
    assert_eq!(env.mock.last_body_json()["model"], "alpha");

    let rows = env.recorded_requests(10);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, 200);
    assert_eq!(rows[0].endpoint, "/v1/chat/completions");
}

#[tokio::test]
async fn unknown_model_is_rejected_for_a_restricted_client() {
    let env = TestEnv::new().await;
    let body = json!({"model": "beta", "messages": [{"role": "user", "content": "hi"}]});
    let (status, text) = status_of(
        env.state.clone(),
        post_json("/v1/chat/completions", Some(&env.client_key), body),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{text}");
}

#[tokio::test]
async fn non_stream_row_stores_backend_uuid_and_no_ttft() {
    let env = TestEnv::new().await;
    let body = json!({"model": "alpha", "messages": [{"role": "user", "content": "hi"}]});
    let (status, _) = status_of(
        env.state.clone(),
        post_json("/v1/chat/completions", Some(&env.client_key), body),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let rows = env.recorded_requests(10);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].backend_id, env.backend_id);
    assert_eq!(rows[0].backend_name, "mock-a");
    assert_eq!(rows[0].ttft_ms, None);
    assert!(!rows[0].stream);
}

#[tokio::test]
async fn rejected_calls_still_write_one_telemetry_row() {
    let env = TestEnv::new().await;

    let (status, _) = status_of(
        env.state.clone(),
        post_json(
            "/v1/chat/completions",
            Some(&env.client_key),
            json!({"messages": []}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, _) = status_of(
        env.state.clone(),
        get_req("/v1/videos/generations/bad..id", Some(&env.client_key)),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let rows = env.recorded_requests(10);
    assert_eq!(rows.len(), 2, "both rejects must be recorded");
    assert!(rows.iter().all(|r| r.status == 400));
    assert!(rows
        .iter()
        .any(|r| r.requested_model == "<missing_model>"));
    assert!(rows.iter().all(|r| r.backend_id == "unrouted"));
}

/// A known job on a disabled backend answers 503. An unknown id answers 404. A malformed id
/// answers 400. Each reject writes exactly one telemetry row.
#[tokio::test]
async fn video_job_status_maps_errors() {
    let env = TestEnv::new().await;
    env.db
        .record_video_job("vid-down", &env.backend_id, &env.client_id)
        .unwrap();
    env.db
        .upsert_backend(
            Some(env.backend_id.clone()),
            "mock-a".to_string(),
            "llamacpp".to_string(),
            env.mock.base_url.clone(),
            None,
            false,
            false,
            vec![],
        )
        .unwrap();

    let (status, _) = status_of(
        env.state.clone(),
        get_req("/v1/videos/generations/vid-down", Some(&env.client_key)),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);

    let (status, _) = status_of(
        env.state.clone(),
        get_req("/v1/videos/generations/vid-never", Some(&env.client_key)),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, _) = status_of(
        env.state.clone(),
        // Percent-decodes to "a\u{E}b"; the control byte makes it malformed.
        get_req("/v1/videos/generations/a%0Eb", Some(&env.client_key)),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let rows = env.recorded_requests(10);
    let vid_rows: Vec<_> = rows
        .iter()
        .filter(|r| r.endpoint == "/v1/videos/generations/{id}")
        .collect();
    assert_eq!(vid_rows.len(), 3, "each reject writes one row");
    assert!(vid_rows.iter().any(|r| r.status == 503));
    assert!(vid_rows.iter().any(|r| r.status == 404));
    assert!(vid_rows.iter().any(|r| r.status == 400));
}

/// `pre_forward` runs after routing and the parameter merge, and the payload it returns is
/// forwarded unchanged.
#[tokio::test]
async fn pre_forward_sees_final_params_and_wins() {
    struct SpyInterceptor {
        seen: std::sync::Mutex<Option<serde_json::Value>>,
    }
    #[async_trait::async_trait]
    impl crate::traits::TrafficInterceptor for SpyInterceptor {
        fn needs_body(&self) -> bool {
            true
        }
        async fn pre_forward(
            &self,
            _ctx: &crate::traits::RouteRequestContext,
            _decision: &crate::traits::RouteDecision,
            body: Option<&serde_json::Value>,
        ) -> crate::traits::InterceptAction {
            *self.seen.lock().unwrap() = body.cloned();
            let mut modified = body.cloned().unwrap_or_else(|| json!({}));
            modified["temperature"] = json!(0.11);
            crate::traits::InterceptAction::Allow(Some(modified))
        }
    }

    let env = TestEnv::new().await;
    let owner = env.add_client("merged", false);
    env.db
        .upsert_client_exposure(crate::db::ClientModelExposure {
            id: String::new(),
            client_id: owner.id.clone(),
            model_name: "alpha".to_string(),
            backend_id: Some(env.backend_id.clone()),
            upstream_model: Some("alpha".to_string()),
            input_modalities: vec!["text".to_string()],
            output_modalities: vec!["text".to_string()],
            supported_parameters: vec![],
            context_override: Some(4096),
            param_overrides: json!({"max_tokens": 77}),
            enabled: true,
        })
        .unwrap();
    let key = env.new_client_key("merged-key", &owner.id);

    let spy = std::sync::Arc::new(SpyInterceptor {
        seen: std::sync::Mutex::new(None),
    });
    let state = env.state_with_interceptor(spy.clone());

    let body = json!({"model": "alpha", "messages": [{"role": "user", "content": "hi"}]});
    let (status, _) =
        status_of(state, post_json("/v1/chat/completions", Some(&key), body)).await;
    assert_eq!(status, StatusCode::OK);

    let seen = spy.seen.lock().unwrap().clone().expect("payload seen");
    assert_eq!(seen["model"], "alpha", "sees the routed model");
    assert_eq!(seen["max_tokens"], 77, "sees the merged defaults");

    let sent = env.mock.last_body_json();
    assert_eq!(sent["temperature"], 0.11, "the returned payload wins");
    assert_eq!(sent["max_tokens"], 77);
}

#[tokio::test]
async fn metrics_render_the_backend_name_and_carry_no_secrets() {
    let mut env = TestEnv::new().await;
    env.set_metrics_token(Some("prom-secret".to_string()));
    let body = json!({"model": "alpha", "messages": [{"role": "user", "content": "hi"}]});
    status_of(
        env.state.clone(),
        post_json("/v1/chat/completions", Some(&env.client_key), body),
    )
    .await;

    let (status, text) = status_of(env.state.clone(), get_req("/metrics", Some("prom-secret")))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert!(text.contains("uem_requests_total{client=\"restricted\",backend=\"mock-a\",model=\"alpha\""));
    assert!(text.contains("uem_request_duration_ms_count{client=\"restricted\",backend=\"mock-a\",model=\"alpha\"}"));
    assert!(!text.contains("uem_ttft_ms_count{"));
    assert!(!text.contains(&env.client_key));
}

/// `GET /v1/audio/voices` shows only voices the caller can use on `/v1/audio/speech`.
#[tokio::test]
async fn voice_listing_shows_only_voices_the_caller_can_use() {
    let env = TestEnv::new().await;
    let tts = env
        .db
        .upsert_backend(
            None,
            "tts-a".to_string(),
            "tts".to_string(),
            "http://127.0.0.1:9".to_string(),
            None,
            false,
            true,
            vec![],
        )
        .unwrap();
    env.add_voice_alias("narrator", &tts.id, Some("kokoro-v1"), "af_heart");
    env.add_voice_alias("choir", &tts.id, Some("kokoro-v2"), "bf_mid");

    // The admin profile reaches every voice on an enabled TTS backend.
    let (status, text) = status_of(
        env.state.clone(),
        get_req("/v1/audio/voices", Some(&env.admin_key)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(text.contains("narrator"), "{text}");

    // The restricted client has no exposure on that backend, so it sees neither alias.
    let (status, text) = status_of(
        env.state.clone(),
        get_req("/v1/audio/voices", Some(&env.client_key)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(!text.contains("narrator"), "{text}");
    assert!(!text.contains("choir"), "{text}");

    // One exposure that reaches the backend and the pinned model shows that voice only.
    env.add_exposure(&env.client_id, "tts-a", Some(&tts.id), Some("kokoro-v1"));
    let (status, text) = status_of(
        env.state.clone(),
        get_req("/v1/audio/voices", Some(&env.client_key)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(text.contains("narrator"), "{text}");
    assert!(!text.contains("choir"), "{text}");
}

/// The shutdown drain returns as soon as the last stream ends, and reports a timeout while a
/// stream is still open.
#[tokio::test]
async fn drain_reports_active_streams() {
    let env = TestEnv::new().await;
    let budget = std::time::Duration::from_millis(50);
    let open = || env.state.inflight_streams.load(std::sync::atomic::Ordering::Acquire);

    assert!(crate::wait_for_streams(&env.state, budget).await);

    let guard = crate::proxy::StreamGuard::new(&env.state);
    assert_eq!(open(), 1);
    assert!(
        !crate::wait_for_streams(&env.state, budget).await,
        "drain finished while a stream was still open"
    );

    drop(guard);
    assert_eq!(open(), 0);
    assert!(crate::wait_for_streams(&env.state, budget).await);
}

/// A client that hangs up stops the upstream read and records 499, not a clean result row.
#[tokio::test]
async fn client_disconnect_cancels_the_pump_and_records_499() {
    let env = TestEnv::new().await;
    env.mock.set_body(MockBody::Quiet);
    let body = json!({
        "model": "alpha",
        "stream": true,
        "messages": [{"role": "user", "content": "hi"}]
    });
    let res = send(
        env.state.clone(),
        post_json("/v1/chat/completions", Some(&env.client_key), body),
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    drop(res);

    let seen = wait_until(
        || {
            env.recorded_requests(10).iter().any(|r| {
                r.status == 499 && r.error.as_deref() == Some("client_disconnected")
            })
        },
        3_000,
    )
    .await;
    assert!(seen, "no 499 client_disconnected row recorded");
    assert!(env.mock.was_cancelled(), "the upstream read kept running");
}

/// A client key is a valid credential, but not an admin credential.
#[tokio::test]
async fn client_keys_cannot_use_admin_routes() {
    let env = TestEnv::new().await;
    let (status, _) = status_of(
        env.state.clone(),
        get_req("/api/admin/status", Some(&env.client_key)),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, _) =
        status_of(env.state.clone(), get_req("/api/admin/status", Some(&env.admin_key))).await;
    assert_eq!(status, StatusCode::OK);

    let (status, _) = status_of(
        env.state.clone(),
        get_req("/api/admin/status", Some("not-a-real-key")),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

/// The 128 MiB body limit covers only the two file-upload routes. Every other inference
/// route keeps 16 MiB and the console keeps 4 MiB.
#[tokio::test]
async fn body_limits_are_scoped() {
    let env = TestEnv::new().await;
    let big = vec![b'x'; 17 * 1024 * 1024];

    let (status, _) = status_of(
        env.state.clone(),
        post_bytes(
            "/v1/chat/completions",
            Some(&env.client_key),
            "application/json",
            big.clone(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);

    let (status, _) = status_of(
        env.state.clone(),
        post_bytes(
            "/api/admin/settings",
            Some(&env.admin_key),
            "application/json",
            big.clone(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);

    // The same body passes the 128 MiB upload limit. It is not a multipart form, so the
    // handler answers 400 only after the limit check let the body through.
    let (status, text) = status_of(
        env.state.clone(),
        post_bytes(
            "/v1/audio/transcriptions",
            Some(&env.client_key),
            "multipart/form-data; boundary=x",
            big,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");
}

/// `/metrics` answers 404 while `UEM_METRICS_TOKEN` is unset. With a token set, an
/// unauthenticated caller answers 401.
#[tokio::test]
async fn metrics_requires_token() {
    let env = TestEnv::new().await;
    for token in [None, Some("anything")] {
        let (status, _) = status_of(env.state.clone(), get_req("/metrics", token)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    let mut env = TestEnv::new().await;
    env.set_metrics_token(Some("prom-secret".to_string()));
    let (status, _) = status_of(env.state.clone(), get_req("/metrics", None)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = status_of(env.state.clone(), get_req("/metrics", Some("wrong"))).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, text) =
        status_of(env.state.clone(), get_req("/metrics", Some("prom-secret"))).await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(text.contains("uem_"), "{text}");
}

/// Login accepts three attempts per address and username in one window, then answers 429.
/// A second username keeps its own window.
#[tokio::test]
async fn login_rate_limit_blocks_the_next_attempt() {
    let env = TestEnv::new().await;
    let attempt = |username: &'static str| {
        post_json(
            "/api/auth/login",
            None,
            json!({"username": username, "password": "wrong-password"}),
        )
    };

    for i in 1..=3 {
        let (status, _) = status_of(env.state.clone(), attempt("admin")).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "attempt {i}");
    }
    let res = send(env.state.clone(), attempt("admin")).await;
    assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
    let wait = header_value(&res, "retry-after").expect("retry-after header");
    let secs: u64 = wait.parse().expect("retry-after must be a number");
    assert!((1..=60).contains(&secs), "retry-after = {wait}");

    let (status, _) = status_of(env.state.clone(), attempt("other")).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

/// Video status polls stream through `spawn_stream_pump` for zero-copy forwarding, but must
/// not record `ttft_ms` or mark `stream = true`.
#[tokio::test]
async fn video_status_poll_records_no_ttft_and_stream_false() {
    let env = TestEnv::new().await;
    env.db
        .record_video_job("job-ttft-check", &env.backend_id, &env.client_id)
        .unwrap();
    env.mock
        .set_body(MockBody::Json(json!({"id": "job-ttft-check", "status": "completed"}).to_string()));

    let (status, text) = status_of(
        env.state.clone(),
        get_req("/v1/videos/generations/job-ttft-check", Some(&env.client_key)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");

    assert!(crate::wait_for_streams(&env.state, std::time::Duration::from_secs(2)).await);
    let rows = env.recorded_requests(10);
    let row = rows
        .iter()
        .find(|r| r.endpoint == "/v1/videos/generations/{id}")
        .expect("video status telemetry row");
    assert!(!row.stream, "video status poll should log stream=false");
    assert_eq!(row.ttft_ms, None, "video status poll should not record ttft_ms");
}

#[tokio::test]
async fn change_password_rejects_unauthenticated_before_json_parse() {
    let env = TestEnv::new().await;
    let req = axum::http::Request::builder()
        .method(axum::http::Method::POST)
        .uri("/api/auth/password")
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from("{invalid-json"))
        .unwrap();
    let (status, _) = status_of(env.state.clone(), req).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}
