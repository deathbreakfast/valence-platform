//! Iter control rows: the initiator and platform admins read them; only System and platform
//! admins write them.

#![allow(missing_docs, clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;

use chrono::Utc;
use valence::{
    register_backend_logical_names, router_key, Actor, DatabaseBackend, DatabaseRouter, Model,
    RegisterBackendLogicalNamesOptions, SqliteBackend, Valence, SQLITE_ENGINE_ID,
};
use valence_platform::access::{PlatformAdminCheck, PlatformAdminCheckPort};
use valence_platform::iter::run_service::{IterRunOptions, IterService};
use valence_platform::{
    ValenceIterBatch, ValenceIterBatchStatus, ValenceIterRowError, ValenceIterRowErrorErrorKind,
    ValenceIterRun, ValenceIterRunStatus,
};

const RUN_ID: &str = "read-policy-run";
const BATCH_ID: &str = "read-policy-batch";
const ROW_ERROR_ID: &str = "read-policy-row-error";
const ALICE: &str = r#"{"User":{"user_id":"alice"}}"#;

/// `ops-lead` is the only platform admin.
#[derive(Debug)]
struct OpsLead;

#[async_trait::async_trait]
impl PlatformAdminCheck for OpsLead {
    async fn is_platform_admin(&self, v: &Valence) -> valence::Result<bool> {
        Ok(v.actor().user_id() == Some("ops-lead"))
    }
}

fn user(id: &str) -> Actor {
    Actor::User { user_id: id.into() }
}

async fn system_valence() -> Valence {
    let backend: Arc<dyn DatabaseBackend> = Arc::new(
        SqliteBackend::connect_memory()
            .await
            .expect("SqliteBackend::connect_memory"),
    );
    let mut router = DatabaseRouter::new();
    register_backend_logical_names(
        &mut router,
        backend,
        &["default"],
        RegisterBackendLogicalNamesOptions::default(),
    );
    Valence::builder()
        .database_router(Arc::new(router))
        .default_backend_key(router_key("default", SQLITE_ENGINE_ID))
        .extension(Arc::new(PlatformAdminCheckPort::new(Arc::new(OpsLead))))
        .with_actor(Actor::System {
            operation: "iter_read_policy_seed".into(),
        })
        .build()
        .expect("Valence::builder sqlite")
}

fn pending_run() -> ValenceIterRun {
    ValenceIterRun::new(
        "ReadPolicyIter".into(),
        "widget".into(),
        ValenceIterRunStatus::Pending,
        0,
        0,
        0,
        0,
        0,
        None,
        None,
        None,
        Utc::now(),
        ALICE.into(),
        None,
        None,
        None,
    )
    .expect("run row")
}

async fn seed_iter_rows(system: &Valence) {
    ValenceIterRun::upsert(
        RUN_ID,
        pending_run(),
        system,
        valence::use_!(r"**Test:** Seeds a fixture **iter run** so the read-policy suite can check which actors may open it. CI and developers running the suite only."),
    )
    .await
    .expect("seed run");
    let batch = ValenceIterBatch::new(
        RUN_ID.into(),
        0,
        ValenceIterBatchStatus::Enqueuing,
        1,
        0,
        0,
        0,
        0,
        None,
        Utc::now(),
        None,
        Some(ALICE.into()),
    )
    .expect("batch row");
    ValenceIterBatch::upsert(
        BATCH_ID,
        batch,
        system,
        valence::use_!(r"**Test:** Seeds a fixture **iter batch** so the read-policy suite can check which actors may open it. CI and developers running the suite only."),
    )
    .await
    .expect("seed batch");
    let row_error = ValenceIterRowError::new(
        RUN_ID.into(),
        Some(BATCH_ID.into()),
        "w1".into(),
        "fixture failure".into(),
        ValenceIterRowErrorErrorKind::ExecuteError,
        None,
        Some("execute:internal".into()),
        Utc::now(),
        Some(ALICE.into()),
    )
    .expect("row error row");
    ValenceIterRowError::upsert(
        ROW_ERROR_ID,
        row_error,
        system,
        valence::use_!(r"**Test:** Seeds a fixture **iter row error** so the read-policy suite can check which actors may open it. CI and developers running the suite only."),
    )
    .await
    .expect("seed row error");
}

async fn visible_rows(v: &Valence) -> (bool, bool, bool) {
    let run = ValenceIterRun::get(
        RUN_ID,
        v,
        valence::use_!(r"**Test:** Opens the fixture **iter run** as the actor under test to see whether the read policy lets it through. CI and developers running the suite only."),
    )
    .await
    .expect("get run");
    let batch = ValenceIterBatch::get(
        BATCH_ID,
        v,
        valence::use_!(r"**Test:** Opens the fixture **iter batch** as the actor under test to see whether the read policy lets it through. CI and developers running the suite only."),
    )
    .await
    .expect("get batch");
    let row_error = ValenceIterRowError::get(
        ROW_ERROR_ID,
        v,
        valence::use_!(r"**Test:** Opens the fixture **iter row error** as the actor under test to see whether the read policy lets it through. CI and developers running the suite only."),
    )
    .await
    .expect("get row error");
    (run.is_some(), batch.is_some(), row_error.is_some())
}

#[tokio::test]
async fn initiator_reads_own_iter_rows_happy() {
    let system = system_valence().await;
    seed_iter_rows(&system).await;
    let alice = system.with_actor(user("alice"));
    assert_eq!(visible_rows(&alice).await, (true, true, true));
}

#[tokio::test]
async fn other_member_cannot_read_iter_rows_sad() {
    let system = system_valence().await;
    seed_iter_rows(&system).await;
    let bob = system.with_actor(user("bob"));
    assert_eq!(visible_rows(&bob).await, (false, false, false));
}

#[tokio::test]
async fn platform_admin_reads_iter_rows_happy() {
    let system = system_valence().await;
    seed_iter_rows(&system).await;
    let admin = system.with_actor(user("ops-lead"));
    assert_eq!(visible_rows(&admin).await, (true, true, true));
}

#[tokio::test]
async fn anonymous_cannot_read_iter_rows_sad() {
    let system = system_valence().await;
    seed_iter_rows(&system).await;
    let anonymous = system.with_actor(Actor::Anonymous);
    assert_eq!(visible_rows(&anonymous).await, (false, false, false));
}

#[tokio::test]
async fn signed_in_operator_cannot_write_iter_runs_sad() {
    let system = system_valence().await;
    let operator = system.with_actor(user("operator-1"));
    let err = ValenceIterRun::upsert(
        "operator-written-run",
        pending_run(),
        &operator,
        valence::use_!(r"**Test:** Tries to save an **iter run** as a signed-in operator to prove only platform workers can write run rows. CI and developers running the suite only."),
    )
    .await
    .expect_err("operators must not write iter runs");
    assert!(
        err.to_string().to_lowercase().contains("privacy")
            || err.to_string().to_lowercase().contains("denied"),
        "expected a privacy denial, got: {err}"
    );
}

#[tokio::test]
async fn admin_creates_and_cancels_iter_run_happy() {
    let system = system_valence().await;
    let admin = system.with_actor(user("ops-lead"));
    let run_id = IterService::create_run(
        &admin,
        "ReadPolicyIter",
        "widget",
        IterRunOptions::default(),
    )
    .await
    .expect("a platform admin creates iter runs");
    let run = ValenceIterRun::get(
        &run_id,
        &admin,
        valence::use_!(r"**Test:** Opens the **iter run** a platform admin just started to check who it records as the initiator. CI and developers running the suite only."),
    )
    .await
    .expect("get run")
    .expect("admin reads its run");
    assert_eq!(run.initiated_by(), r#"{"User":{"user_id":"ops-lead"}}"#);

    run.get_mutable(
        &admin,
        valence::use_!(r"**Test:** Loads the admin's **iter run** for editing so the suite can cancel it the way the admin console does. CI and developers running the suite only."),
    )
    .set_status(ValenceIterRunStatus::Cancelled)
    .expect("set status")
    .commit()
    .await
    .expect("a platform admin cancels iter runs");
    let after = ValenceIterRun::get(
        &run_id,
        &system,
        valence::use_!(r"**Test:** Reloads the **iter run** after the admin cancelled it to confirm the new status was saved. CI and developers running the suite only."),
    )
    .await
    .expect("get run")
    .expect("run still there");
    assert_eq!(*after.status(), ValenceIterRunStatus::Cancelled);
}

#[tokio::test]
async fn member_cannot_create_iter_run_sad() {
    let system = system_valence().await;
    let bob = system.with_actor(user("bob"));
    let err = IterService::create_run(&bob, "ReadPolicyIter", "widget", IterRunOptions::default())
        .await
        .expect_err("members must not start iter runs");
    assert!(matches!(err, valence::Error::Privacy(_)), "got {err:?}");
}

#[tokio::test]
async fn legacy_batch_without_initiator_is_admin_only() {
    let system = system_valence().await;
    seed_iter_rows(&system).await;
    let legacy = ValenceIterBatch::new(
        RUN_ID.into(),
        1,
        ValenceIterBatchStatus::Enqueuing,
        1,
        0,
        0,
        0,
        0,
        None,
        Utc::now(),
        None,
        None,
    )
    .expect("batch row");
    ValenceIterBatch::upsert(
        "legacy-batch",
        legacy,
        &system,
        valence::use_!(r"**Test:** Seeds an **iter batch** written before batches carried their initiator, to check only admins can open it. CI and developers running the suite only."),
    )
    .await
    .expect("seed legacy batch");
    let open = |v: Valence| async move {
        ValenceIterBatch::get(
            "legacy-batch",
            &v,
            valence::use_!(r"**Test:** Opens the legacy **iter batch** as the actor under test to see whether the read policy lets it through. CI and developers running the suite only."),
        )
        .await
        .expect("get batch")
        .is_some()
    };
    assert!(!open(system.with_actor(user("alice"))).await);
    assert!(open(system.with_actor(user("ops-lead"))).await);
}

#[tokio::test]
async fn platform_admin_cancels_run_and_cancelled_by_is_recorded_happy() {
    let system = system_valence().await;
    seed_iter_rows(&system).await;
    let admin = system.with_actor(user("ops-lead"));
    let by = serde_json::to_value(user("ops-lead")).expect("actor json");
    let outcome = IterService::cancel_run(RUN_ID, by.clone(), &admin)
        .await
        .expect("cancel");
    assert_eq!(outcome.remaining_rows, 0);
    let run = ValenceIterRun::get(
        RUN_ID,
        &system,
        valence::use_!(r"**Test:** Reloads the fixture **iter run** to check what a cancel recorded. CI and developers running the suite only."),
    )
    .await
    .expect("get")
    .expect("run");
    assert_eq!(*run.status(), ValenceIterRunStatus::Cancelled);
    assert_eq!(run.cancelled_by(), Some(&by.to_string()));
    assert!(run.cancelled_at().is_some());
}

#[tokio::test]
async fn cancelling_a_finished_run_is_refused_sad() {
    let system = system_valence().await;
    seed_iter_rows(&system).await;
    let admin = system.with_actor(user("ops-lead"));
    let by = serde_json::to_value(user("ops-lead")).expect("actor json");
    IterService::cancel_run(RUN_ID, by.clone(), &admin)
        .await
        .expect("first cancel");
    let err = IterService::cancel_run(RUN_ID, by, &admin)
        .await
        .expect_err("second cancel");
    assert!(matches!(err, valence::Error::Validation(_)), "{err}");
}

#[tokio::test]
async fn cancelling_an_unknown_run_is_not_found_sad() {
    let system = system_valence().await;
    let admin = system.with_actor(user("ops-lead"));
    let err = IterService::cancel_run("nope", serde_json::json!("x"), &admin)
        .await
        .expect_err("cancel");
    assert!(matches!(err, valence::Error::NotFound(_)), "{err}");
}

#[tokio::test]
async fn initiator_who_is_not_an_admin_cannot_cancel_sad() {
    let system = system_valence().await;
    seed_iter_rows(&system).await;
    let alice = system.with_actor(user("alice"));
    let err = IterService::cancel_run(RUN_ID, serde_json::json!("alice"), &alice)
        .await
        .expect_err("cancel");
    assert!(matches!(err, valence::Error::Privacy(_)), "{err}");
}
