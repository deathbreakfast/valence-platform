//! Who can read and manage deletion runs and their steps (SQLite): the requester reads its
//! own, a platform admin reads and manages all, another member sees nothing, and the
//! deletion jobs keep working without switching anyone to System mid-request.

#![allow(missing_docs, clippy::expect_used, clippy::unwrap_used)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use serde_json::{json, Value};
use valence::evaluator::DEFAULT_IN_MEMORY;
use valence::privacy_policies::common::PUBLIC_READ;
use valence::schema::{SchemaMetadata, SchemaMetadataInit};
use valence::schema_api::{
    Schema, SchemaMeta, SchemaPolicies, SchemaPolicyRule, SchemaPolicyRules, SchemaPrivacy,
};
use valence::storage_layout::{sync_typed_table_for, StorageLayout};
use valence::{
    register_backend_logical_names, router_key, Actor, DatabaseBackend, DatabaseEvaluator,
    DatabaseRouter, Error, Model, RegisterBackendLogicalNamesOptions, SqliteBackend, Valence,
    SQLITE_ENGINE_ID,
};
use valence_platform::access::{PlatformAdminCheck, PlatformAdminCheckPort};
use valence_platform::deletion::orchestrator::run_valence_deletion_orchestrator_inline_steps;
use valence_platform::deletion::run_service::DeletionService;
use valence_platform::{ValenceDeletionStep, ValenceDeletionStepAction, ValenceDeletionStepStatus};

const NOTE: &str = "rap_note";

/// `ops-lead` is the only platform admin; counts how often it was asked.
#[derive(Debug, Default)]
struct OpsLead {
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl PlatformAdminCheck for OpsLead {
    async fn is_platform_admin(&self, v: &Valence) -> valence::Result<bool> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(v.actor().user_id() == Some("ops-lead"))
    }
}

fn note_schema() -> &'static SchemaMetadata {
    let public = Some(SchemaPolicyRules {
        allow: vec![SchemaPolicyRule {
            name: "PUBLIC".into(),
            description: None,
            evaluator: Some(&PUBLIC_READ),
        }],
        ..SchemaPolicyRules::default()
    });
    let schema: &'static Schema = Box::leak(Box::new(Schema {
        name: NOTE.to_string(),
        version: "0.1.0".into(),
        databases: vec![DEFAULT_IN_MEMORY.name().to_string()],
        database_evaluator: &DEFAULT_IN_MEMORY,
        privacy: SchemaPrivacy {
            read: "t".into(),
            write: "t".into(),
        },
        policies: Some(SchemaPolicies {
            read: public.clone(),
            delete: public.clone(),
            update: public,
            ..SchemaPolicies::default()
        }),
        fields: vec![],
        edges: Vec::new(),
        connections: Vec::new(),
        side_effects: Vec::new(),
        iters: Vec::new(),
        indexes: Vec::new(),
        composite_key: Vec::new(),
        retired_fields: Vec::new(),
        partition_export: None,
        traits: Vec::new(),
        ttl: None,
        ownership: None,
        meta: SchemaMeta {
            retention: "1d".into(),
            row_count: 0,
            owner: "t".into(),
            description: None,
            repository: "https://github.com/unified-field-dev/valence-platform".to_string(),
        },
    }));
    Box::leak(Box::new(SchemaMetadata::from_schema(schema)))
}

valence::inventory::submit! {
    SchemaMetadataInit(note_schema)
}

struct Fixture {
    boot: Valence,
    backend: Arc<dyn DatabaseBackend>,
    admin_check: Arc<OpsLead>,
}

impl Fixture {
    async fn new() -> Self {
        Self::with_backend(Arc::new(
            SqliteBackend::connect_memory().await.expect("sqlite"),
        ))
    }

    fn with_backend(backend: Arc<dyn DatabaseBackend>) -> Self {
        if std::env::var_os("VALENCE_OWNERSHIP_UNIFIED_FETCH").is_none() {
            std::env::set_var("VALENCE_OWNERSHIP_UNIFIED_FETCH", "0");
        }
        if std::env::var_os("VALENCE_OWNERSHIP_COLOCATE").is_none() {
            std::env::set_var("VALENCE_OWNERSHIP_COLOCATE", "0");
        }
        let mut router = DatabaseRouter::new();
        register_backend_logical_names(
            &mut router,
            Arc::clone(&backend),
            &["default"],
            RegisterBackendLogicalNamesOptions::default(),
        );
        let admin_check = Arc::new(OpsLead::default());
        let port: Arc<dyn PlatformAdminCheck> = admin_check.clone();
        let boot = Valence::builder()
            .database_router(Arc::new(router))
            .default_backend_key(router_key("default", SQLITE_ENGINE_ID))
            .extension(Arc::new(PlatformAdminCheckPort::new(port)))
            .with_actor(Actor::System {
                operation: "run_access_policy".into(),
            })
            .build()
            .expect("valence");
        Self {
            boot,
            backend,
            admin_check,
        }
    }

    fn as_user(&self, id: &str) -> Valence {
        // Tests start from a System boot handle and narrow it to one member, the way a host
        // builds a session handle; nothing here widens access.
        self.boot.with_actor(user(id))
    }

    async fn note(&self, id: &str) {
        self.backend
            .create_record(NOTE, json!({ "id": id, "title": "draft" }))
            .await
            .expect("seed note");
    }

    async fn run_for(&self, who: &str, note: &str) -> String {
        DeletionService::create_run(NOTE, note, actor_json(who), &self.as_user(who))
            .await
            .expect("requester creates its own run")
    }

    async fn step(&self, run_id: &str, requested_by: Option<String>) -> String {
        let step_id = uuid::Uuid::new_v4().to_string();
        let row = ValenceDeletionStep::new(
            run_id.to_string(),
            NOTE.to_string(),
            "n-step".to_string(),
            ValenceDeletionStepAction::CascadeDelete,
            None,
            None,
            ValenceDeletionStepStatus::Failed,
            0,
            "root".to_string(),
            NOTE.to_string(),
            Some("boom".to_string()),
            None,
            None,
            None,
            requested_by,
        )
        .expect("step row");
        ValenceDeletionStep::upsert(
            &step_id,
            row,
            &self.boot,
            valence::use_!(r"**Test:** Seeds a **deletion step** for the run-access suite so it can check who may see the steps of a run. CI and developers running the suite only."),
        )
        .await
        .expect("seed step");
        step_id
    }

    async fn sees_step(&self, v: &Valence, step_id: &str) -> bool {
        ValenceDeletionStep::get(
            step_id,
            v,
            valence::use_!(r"**Test:** Opens a **deletion step** as the actor under test to see whether the step follows its run's read access. CI and developers running the suite only."),
        )
        .await
        .expect("get step")
        .is_some()
    }
}

fn user(id: &str) -> Actor {
    Actor::User {
        user_id: id.to_string(),
    }
}

fn actor_json(id: &str) -> Value {
    serde_json::to_value(user(id)).expect("actor json")
}

fn ids(rows: &[Value]) -> Vec<String> {
    let mut ids: Vec<String> = rows
        .iter()
        // Query rows carry `id` as a string or, on SQL backends, as `{ "id": .., "table": .. }`.
        .filter_map(|r| {
            let id = r.get("id")?;
            id.as_str().or_else(|| id.get("id").and_then(Value::as_str))
        })
        .map(|id| {
            id.strip_prefix("valence_deletion_run:")
                .unwrap_or(id)
                .to_string()
        })
        .collect();
    ids.sort();
    ids
}

#[tokio::test]
async fn requester_admin_and_other_member_see_the_right_runs() {
    let fx = Fixture::new().await;
    let alices = fx.run_for("alice", "n1").await;
    let bobs = fx.run_for("bob", "n2").await;

    let alice = fx.as_user("alice");
    assert!(DeletionService::get_run_json(&alices, &alice)
        .await
        .unwrap()
        .is_some());
    assert!(DeletionService::get_run_json(&bobs, &alice)
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        ids(&DeletionService::list_runs_recent(50, &alice).await.unwrap()),
        vec![alices.clone()]
    );

    let mut both = vec![alices.clone(), bobs.clone()];
    both.sort();
    let admin = fx.as_user("ops-lead");
    assert_eq!(
        ids(&DeletionService::list_runs_recent(50, &admin).await.unwrap()),
        both
    );

    let anon = fx.boot.with_actor(Actor::Anonymous);
    assert_eq!(
        DeletionService::list_runs_recent(50, &anon).await.unwrap(),
        Vec::<Value>::new()
    );
}

#[tokio::test]
async fn steps_follow_run_requester_happy_and_hidden_from_other_member_sad() {
    let fx = Fixture::new().await;
    let run_id = fx.run_for("alice", "n1").await;
    let step_id = fx
        .step(&run_id, Some(actor_json("alice").to_string()))
        .await;

    assert!(fx.sees_step(&fx.as_user("alice"), &step_id).await);
    assert!(fx.sees_step(&fx.as_user("ops-lead"), &step_id).await);
    assert!(!fx.sees_step(&fx.as_user("bob"), &step_id).await);

    let bob_summary = DeletionService::deletion_run_summary(&run_id, &fx.as_user("bob"))
        .await
        .unwrap();
    assert!(
        bob_summary.is_empty(),
        "bob must not see alice's steps: {bob_summary:?}"
    );
    let alice_summary = DeletionService::deletion_run_summary(&run_id, &fx.as_user("alice"))
        .await
        .unwrap();
    assert_eq!(alice_summary.len(), 1);
    assert_eq!(alice_summary[0].failed, 1);
}

#[tokio::test]
async fn legacy_step_without_requested_by_admin_only() {
    let fx = Fixture::new().await;
    let run_id = fx.run_for("alice", "n1").await;
    let step_id = fx.step(&run_id, None).await;
    assert!(!fx.sees_step(&fx.as_user("alice"), &step_id).await);
    assert!(fx.sees_step(&fx.as_user("ops-lead"), &step_id).await);
}

#[tokio::test]
async fn cancel_run_admin_happy_requester_denied_outsider_not_found() {
    let fx = Fixture::new().await;
    let run_id = fx.run_for("alice", "n1").await;

    let err = DeletionService::cancel_run(&run_id, actor_json("alice"), None, &fx.as_user("alice"))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Privacy(_)), "requester: {err:?}");
    let err = DeletionService::cancel_run(&run_id, actor_json("bob"), None, &fx.as_user("bob"))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::NotFound(_)), "outsider: {err:?}");
    let unchanged = DeletionService::get_run_json(&run_id, &fx.boot)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unchanged["status"], "queued");

    let outcome = DeletionService::cancel_run(
        &run_id,
        actor_json("ops-lead"),
        Some("duplicate request".into()),
        &fx.as_user("ops-lead"),
    )
    .await
    .expect("admin cancels");
    assert_eq!(outcome.completed_steps, 0);
    let after = DeletionService::get_run_json(&run_id, &fx.boot)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after["status"], "cancelled");
    assert_eq!(after["cancel_reason"], "duplicate request");
    assert_eq!(after["cancelled_by"], actor_json("ops-lead").to_string());
}

#[tokio::test]
async fn retry_failed_steps_non_admin_denied_sad() {
    let fx = Fixture::new().await;
    let run_id = fx.run_for("alice", "n1").await;
    fx.step(&run_id, Some(actor_json("alice").to_string()))
        .await;
    DeletionService::merge_run(
        &run_id,
        json!({ "status": "failed", "failed_steps": 1 }),
        &fx.boot,
    )
    .await
    .unwrap();

    let err =
        DeletionService::retry_failed_steps(&run_id, actor_json("alice"), &fx.as_user("alice"))
            .await
            .unwrap_err();
    assert!(matches!(err, Error::Privacy(_)), "got {err:?}");
    let run = DeletionService::get_run_json(&run_id, &fx.boot)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run["status"], "failed");
    assert_eq!(run["failed_steps"], 1);
}

#[tokio::test]
async fn member_cascade_runs_as_jobs_without_switching_actors() {
    let fx = Fixture::new().await;
    fx.note("mine").await;
    valence::deletion::register_noop_deletion_dispatcher_for_tests();
    let alice = fx.as_user("alice");
    let run_id =
        valence::admin_entity_delete::queue_delete_entity_returning_run_id(NOTE, "mine", &alice)
            .await
            .expect("queue")
            .expect("run id");

    let stored = DeletionService::get_run_json(&run_id, &alice)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored["requested_by"], actor_json("alice").to_string());

    // The Chronon job starts as System; the step worker deletes the note as alice.
    run_valence_deletion_orchestrator_inline_steps(fx.boot.clone(), run_id.clone())
        .await
        .expect("orchestrator");
    let done = DeletionService::get_run_json(&run_id, &alice)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(done["status"], "completed");
    assert_eq!(done["completed_steps"], 1);
    assert!(fx.backend.get_record(NOTE, "mine").await.unwrap().is_none());
    assert!(DeletionService::get_run_json(&run_id, &fx.as_user("bob"))
        .await
        .unwrap()
        .is_none());

    let summary = DeletionService::deletion_run_summary(&run_id, &alice)
        .await
        .unwrap();
    assert_eq!(summary.len(), 1, "alice sees her run's steps: {summary:?}");
}

#[tokio::test]
async fn list_runs_recent_admin_calls_check_once_per_row() {
    let fx = Fixture::new().await;
    for i in 0..5 {
        fx.run_for("alice", &format!("n{i}")).await;
    }
    let before = fx.admin_check.calls.load(Ordering::Relaxed);
    let rows = DeletionService::list_runs_recent(50, &fx.as_user("ops-lead"))
        .await
        .unwrap();
    assert_eq!(rows.len(), 5);
    let calls = fx.admin_check.calls.load(Ordering::Relaxed) - before;
    // One host check per row the requester rule didn't already admit.
    assert_eq!(calls, 5);
}

#[tokio::test]
async fn existing_untyped_runs_survive_schema_registration() {
    let path = std::env::temp_dir().join(format!("vp-legacy-{}.db", uuid::Uuid::new_v4()));
    let sqlite = SqliteBackend::connect(path.to_str().expect("utf-8 path"))
        .await
        .expect("sqlite file");
    // The table as earlier releases left it: columns inferred from the first write, with
    // RFC 3339 timestamps and no schema version stamp. The row goes in with raw SQL because
    // the backend refuses writes to a registered table whose columns are missing.
    let legacy = json!({
        "id": "legacy-run",
        "root_table": NOTE,
        "root_record_id": "old-note",
        "status": "completed",
        "total_steps": 2,
        "completed_steps": 2,
        "failed_steps": 0,
        "requested_by": actor_json("alice").to_string(),
        "requested_at": "2026-11-01T10:00:00.000000Z",
        "completed_at": "2026-11-01T10:00:05.000000Z",
    });
    sqlite
        .ensure_typed_table(
            &StorageLayout::from_content_keys("valence_deletion_run", &legacy).unwrap(),
        )
        .await
        .expect("legacy table");
    sqlx::query(
        "INSERT INTO valence_deletion_run (id, root_table, root_record_id, status, total_steps, \
         completed_steps, failed_steps, requested_by, requested_at, completed_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind("legacy-run")
    .bind(NOTE)
    .bind("old-note")
    .bind("completed")
    .bind(2_i64)
    .bind(2_i64)
    .bind(0_i64)
    .bind(actor_json("alice").to_string())
    .bind("2026-11-01T10:00:00.000000Z")
    .bind("2026-11-01T10:00:05.000000Z")
    .execute(sqlite.pool())
    .await
    .expect("legacy row");
    let backend: Arc<dyn DatabaseBackend> = Arc::new(sqlite);

    let fx = Fixture::with_backend(Arc::clone(&backend));
    sync_typed_table_for(&fx.boot, "valence_deletion_run")
        .await
        .expect("boot sync keeps the legacy table");

    let run = DeletionService::get_run_json("legacy-run", &fx.boot)
        .await
        .unwrap()
        .expect("legacy run still readable");
    assert_eq!(run["root_record_id"], "old-note");
    assert_eq!(run["completed_steps"], 2);
    assert_eq!(run["requested_at"], "2026-11-01T10:00:00.000000Z");
    assert!(
        DeletionService::get_run_json("legacy-run", &fx.as_user("alice"))
            .await
            .unwrap()
            .is_some()
    );

    DeletionService::merge_run("legacy-run", json!({ "reason": "audit" }), &fx.boot)
        .await
        .expect("legacy run still writable");
    let after = DeletionService::get_run_json("legacy-run", &fx.boot)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after["reason"], "audit");
    let _ = std::fs::remove_file(&path);
}

#[test]
fn no_mid_request_system_switch() {
    let sources = [
        (
            "deletion/run_service.rs",
            include_str!("../src/deletion/run_service.rs"),
        ),
        (
            "deletion/orchestrator.rs",
            include_str!("../src/deletion/orchestrator.rs"),
        ),
        (
            "deletion/step_worker.rs",
            include_str!("../src/deletion/step_worker.rs"),
        ),
        (
            "deletion/sweep.rs",
            include_str!("../src/deletion/sweep.rs"),
        ),
        (
            "deletion/dispatch.rs",
            include_str!("../src/deletion/dispatch.rs"),
        ),
        (
            "iter/run_service.rs",
            include_str!("../src/iter/run_service.rs"),
        ),
        (
            "iter/orchestrator.rs",
            include_str!("../src/iter/orchestrator.rs"),
        ),
        (
            "iter/row_worker.rs",
            include_str!("../src/iter/row_worker.rs"),
        ),
        (
            "access/admin_check.rs",
            include_str!("../src/access/admin_check.rs"),
        ),
    ];
    for (path, src) in sources {
        let compact: String = src.split_whitespace().collect();
        assert!(
            !compact.contains("with_actor(Actor::System")
                && !compact.contains("with_actor(valence::Actor::System"),
            "{path} switches to System mid-request; jobs must start as System instead"
        );
    }
}
