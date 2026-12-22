//! Boson worker: performs one [`ValenceDeletionStep`] (physical delete / SetNull / RemoveEdge).

// `#[boson_macros::task]` expands the task params into a `*Params` struct without doc hooks on the
// struct or its fields; every hand-written item in this module already carries its own doc comment.
#![allow(missing_docs)]

use super::run_service::DeletionService;
use crate::{
    ValenceDeletionError, ValenceDeletionStep, ValenceDeletionStepAction,
    ValenceDeletionStepFailureKind, ValenceDeletionStepMutable, ValenceDeletionStepStatus,
};
use anyhow::{anyhow, Context};
use chrono::Utc;
use valence::deletion::apply_deletion_node;
use valence::deletion::dag::{DeletionAction, DeletionNode};
use valence::Model;

async fn bump_run_counter(
    run_id: &str,
    field: &str,
    delta: i64,
    valence: &valence::Valence,
) -> anyhow::Result<()> {
    let j = DeletionService::get_run_json(run_id, valence)
        .await
        .map_err(|e| anyhow!("{}", e))?
        .context("deletion run missing")?;
    let cur = match field {
        "completed_steps" => j
            .get("completed_steps")
            .and_then(|v| v.as_i64())
            .unwrap_or(0),
        "failed_steps" => j.get("failed_steps").and_then(|v| v.as_i64()).unwrap_or(0),
        _ => return Err(anyhow!("unknown run counter {}", field)),
    };
    DeletionService::merge_run(run_id, serde_json::json!({ field: cur + delta }), valence)
        .await
        .map_err(|e| anyhow!("{}", e))
}

fn step_to_node(step: &ValenceDeletionStep) -> anyhow::Result<DeletionNode> {
    let action = match step.action() {
        ValenceDeletionStepAction::CascadeDelete => DeletionAction::CascadeDelete,
        ValenceDeletionStepAction::SetNull => {
            let field = step
                .set_null_field()
                .cloned()
                .ok_or_else(|| anyhow!("set_null step missing set_null_field"))?;
            DeletionAction::SetNull { field }
        }
        ValenceDeletionStepAction::RemoveEdge => {
            let edge_table = step
                .edge_table()
                .cloned()
                .ok_or_else(|| anyhow!("remove_edge step missing edge_table"))?;
            DeletionAction::RemoveEdge { edge_table }
        }
    };
    Ok(DeletionNode {
        table: step.record_table().clone(),
        record_id: step.record_id().clone(),
        action,
        depth: *step.depth() as u32,
        connection_name: step.connection_name().clone(),
        from_table: step.from_table().clone(),
    })
}

/// Execute one deletion step (same body as the Boson task).
pub async fn run_valence_deletion_step_worker(
    boot_valence: valence::Valence,
    run_id: String,
    step_id: String,
) -> anyhow::Result<()> {
    let requester = DeletionService::requester_valence_from_run(&run_id, &boot_valence)
        .await
        .map_err(|e| anyhow!("requester actor restore failed: {e}"))?;
    // Step, error and run rows are written on the worker's own handle: System when the
    // orchestrator enqueued it, or the platform admin driving an inline run. Only the physical
    // delete below runs as the requester.
    let sys = boot_valence;

    let run_j = match DeletionService::get_run_json(&run_id, &sys).await? {
        Some(j) => j,
        None => return Ok(()),
    };
    let requested_by = run_j
        .get("requested_by")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    if run_j.get("status").and_then(|s| s.as_str()) == Some("cancelled") {
        let skip = ValenceDeletionStepMutable::get(
            &step_id,
            &sys,
            valence::use_!(r"In **Valence platform iter and deletion**, we **load the deletion step as a mutable builder** so it can be marked skipped after its run was cancelled. The same actors who can run **Valence platform iter and deletion** use the updated values."),
        )
        .await
        .and_then(|b| b.set_status(ValenceDeletionStepStatus::Skipped))
        .and_then(|b| b.set_completed_at(Utc::now()));
        if let Ok(mutable) = skip {
            let _ = mutable.commit().await;
        }
        return Ok(());
    }

    let step = match ValenceDeletionStep::get(&step_id, &sys, valence::use_!(r"In **Valence platform iter and deletion**, we **load Valence Deletion Step** so the application can decide what to do next in this workflow. The result is used by **Valence platform iter and deletion** logic—not necessarily displayed on a page unless that feature’s UI shows it.")).await? {
        Some(s) => s,
        None => return Ok(()),
    };

    step.get_mutable(
        &sys,
        valence::use_!(r"In **Valence platform iter and deletion**, we **load the deletion step as a mutable builder** so it can be marked in progress. The same actors who can run **Valence platform iter and deletion** use the updated values."),
    )
    .set_status(ValenceDeletionStepStatus::InProgress)
    .and_then(|b| b.set_started_at(Utc::now()))
    .map_err(|e| anyhow!("{}", e))?
    .commit()
    .await
    .map_err(|e| anyhow!("{}", e))?;

    let tbl = step.record_table().as_str();
    let rid = step.record_id().as_str();
    let node = match step_to_node(&step) {
        Ok(n) => n,
        Err(e) => {
            let msg = e.to_string();
            let err = ValenceDeletionError::new(
                run_id.clone(),
                step_id.clone(),
                tbl.to_string(),
                rid.to_string(),
                msg.clone(),
                Utc::now(),
                requested_by.clone(),
            )
            .map_err(|e2| anyhow!("{}", e2))?;
            ValenceDeletionError::create(err, &sys, valence::use_!(r"When **Valence platform iter and deletion** needs to persist work, we **save Valence Deletion Error** so the next step in that feature can continue with the latest values. People and services allowed for **Valence platform iter and deletion** use this data for that workflow—not as a general export of unrelated personal fields."))
                .await
                .map_err(|e2| anyhow!("{}", e2))?;
            step.get_mutable(
                &sys,
                valence::use_!(r"In **Valence platform iter and deletion**, we **load the deletion step as a mutable builder** so it can be marked failed. The same actors who can run **Valence platform iter and deletion** use the updated values."),
            )
            .set_status(ValenceDeletionStepStatus::Failed)
            .and_then(|b| b.set_error_message(msg))
            .and_then(|b| b.set_failure_kind(ValenceDeletionStepFailureKind::BackendError))
            .and_then(|b| b.set_completed_at(Utc::now()))
            .map_err(|e2| anyhow!("{}", e2))?
            .commit()
            .await
            .map_err(|e2| anyhow!("{}", e2))?;
            bump_run_counter(&run_id, "failed_steps", 1, &sys).await?;
            return Ok(());
        }
    };

    // Physical apply under the deleting user (Delete privacy / deletion-scoped clears).
    if let Err(e) = apply_deletion_node(&node, &requester).await {
        let failure_kind = match e {
            valence::Error::Privacy(_) => ValenceDeletionStepFailureKind::PrivacyDeny,
            _ => ValenceDeletionStepFailureKind::BackendError,
        };
        let msg = e.to_string();
        let err = ValenceDeletionError::new(
            run_id.clone(),
            step_id.clone(),
            tbl.to_string(),
            rid.to_string(),
            msg.clone(),
            Utc::now(),
            requested_by.clone(),
        )
        .map_err(|e2| anyhow!("{}", e2))?;
        ValenceDeletionError::create(err, &sys, valence::use_!(r"When **Valence platform iter and deletion** needs to persist work, we **save Valence Deletion Error** so the next step in that feature can continue with the latest values. People and services allowed for **Valence platform iter and deletion** use this data for that workflow—not as a general export of unrelated personal fields."))
            .await
            .map_err(|e2| anyhow!("{}", e2))?;
        step.get_mutable(
            &sys,
            valence::use_!(r"In **Valence platform iter and deletion**, we **load the deletion step as a mutable builder** so it can be marked failed. The same actors who can run **Valence platform iter and deletion** use the updated values."),
        )
        .set_status(ValenceDeletionStepStatus::Failed)
        .and_then(|b| b.set_error_message(msg))
        .and_then(|b| b.set_failure_kind(failure_kind))
        .and_then(|b| b.set_completed_at(Utc::now()))
        .map_err(|e2| anyhow!("{}", e2))?
        .commit()
        .await
        .map_err(|e2| anyhow!("{}", e2))?;
        bump_run_counter(&run_id, "failed_steps", 1, &sys).await?;
        return Ok(());
    }

    step.get_mutable(
        &sys,
        valence::use_!(r"In **Valence platform iter and deletion**, we **load the deletion step as a mutable builder** so it can be marked completed. The same actors who can run **Valence platform iter and deletion** use the updated values."),
    )
    .set_status(ValenceDeletionStepStatus::Completed)
    .and_then(|b| b.set_completed_at(Utc::now()))
    .map_err(|e| anyhow!("{}", e))?
    .commit()
    .await
    .map_err(|e| anyhow!("{}", e))?;
    bump_run_counter(&run_id, "completed_steps", 1, &sys).await?;
    Ok(())
}

#[boson_macros::task(
    name = "valence_deletion_step_worker",
    priority = 50,
    pool = "valence_deletion",
    max_in_flight = 2000,
    max_enqueue_per_second = 200,
    max_attempts = 3,
    base_delay_ms = 1000,
    backoff_multiplier = 2.0,
    max_delay_ms = 30_000
)]
/// Boson task entry: forwards to [`run_valence_deletion_step_worker`].
pub async fn valence_deletion_step_worker(
    ctx: Box<dyn boson_core::ExecutionContext>,
    run_id: String,
    step_id: String,
) -> anyhow::Result<()> {
    let valence = boson_valence_identity::valence_from_context(ctx.as_ref())?;
    run_valence_deletion_step_worker(valence, run_id, step_id).await
}
