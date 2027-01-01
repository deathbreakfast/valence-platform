//! Create and drive [`crate::ValenceIterRun`] rows without hand-building model constructors.
//!
//! Hosts call [`IterService::start`] after [`super::dispatch::register_iter_dispatch`] (Chronon
//! `run_now`).

use chrono::Utc;
use uuid::Uuid;

use crate::{ValenceIterRun, ValenceIterRunMutable, ValenceIterRunStatus};
use serde_json::Value;
use valence::{Error, Model, Result, Valence};

use super::dispatch::run_iter_orchestrator_now_for_registered_backend;
use super::orchestrator::run_valence_iter_orchestrator_for_tests;

/// `ValenceIterRun.initiated_by` for the caller: its actor as an externally tagged JSON string,
/// the same shape as a deletion run's `requested_by`.
fn default_initiated_by(v: &Valence) -> Result<String> {
    serde_json::to_string(v.actor()).map_err(|e| Error::Internal(format!("actor to JSON: {e}")))
}

/// Optional fields for [`IterService::create_run`] / [`IterService::start`].
#[derive(Debug, Clone, Default)]
pub struct IterRunOptions {
    target_row_id: Option<String>,
    run_id: Option<String>,
}

impl IterRunOptions {
    /// When set, the orchestrator scans this row only.
    #[must_use]
    pub fn target_row_id(mut self, value: impl Into<String>) -> Self {
        self.target_row_id = Some(value.into());
        self
    }

    /// Caller-chosen run id; otherwise a new UUID.
    #[must_use]
    pub fn run_id(mut self, value: impl Into<String>) -> Self {
        self.run_id = Some(value.into());
        self
    }
}

/// Run statuses [`IterService::cancel_run`] may stop.
const CANCELLABLE_STATUSES: [ValenceIterRunStatus; 3] = [
    ValenceIterRunStatus::Pending,
    ValenceIterRunStatus::Scanning,
    ValenceIterRunStatus::Processing,
];

/// What [`IterService::cancel_run`] stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IterCancelOutcome {
    /// Rows already processed, skipped or failed when the run was cancelled. Those changes stay.
    pub done_rows: i64,
    /// Rows that had not been handled yet; they are left alone.
    pub remaining_rows: i64,
}

/// Helpers for starting Valence Iter runs.
pub struct IterService;

impl IterService {
    /// Insert a `pending` iter run as the caller and return its id. Does not start the
    /// orchestrator. `initiated_by` records the caller's actor; only System and platform admins
    /// may create runs ([`crate::access`]).
    ///
    /// Prefer [`Self::start`] when Chronon is registered. Use this when you need the row before
    /// `run_now`.
    ///
    /// # Errors
    ///
    /// Empty `iter_name` / `target_table`, [`Error::Privacy`] when the caller isn't System or a
    /// platform admin, or Valence persist errors.
    pub async fn create_run(
        v: &Valence,
        iter_name: &str,
        target_table: &str,
        opts: IterRunOptions,
    ) -> Result<String> {
        if iter_name.is_empty() {
            return Err(Error::Validation("iter_name must be non-empty".into()));
        }
        if target_table.is_empty() {
            return Err(Error::Validation("target_table must be non-empty".into()));
        }

        let run_id = opts.run_id.unwrap_or_else(|| Uuid::new_v4().to_string());
        let initiated_by = default_initiated_by(v)?;

        let run = ValenceIterRun::new(
            iter_name.to_string(),
            target_table.to_string(),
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
            initiated_by,
            opts.target_row_id,
            None,
            None,
        )?;
        ValenceIterRun::upsert(&run_id, run, v, valence::use_!(r"When **Valence platform iter and deletion** needs to persist work, we **save Valence Iter Run** so the next step in that feature can continue with the latest values. People and services allowed for **Valence platform iter and deletion** use this data for that workflow—not as a general export of unrelated personal fields.")).await?;
        Ok(run_id)
    }

    /// Create a pending run and Chronon `run_now` `valence-iter-orchestrator`.
    ///
    /// Requires [`super::dispatch::register_iter_dispatch`] at host boot. Returns the `run_id`
    /// after Chronon accepts the job; does not wait for Boson row work to finish.
    ///
    /// # Errors
    ///
    /// Create validation / persist errors, or Chronon not registered / `run_now` failure.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// use std::sync::Arc;
    /// use valence_platform::iter::dispatch::register_iter_dispatch;
    /// use valence_platform::iter::run_service::{IterRunOptions, IterService};
    ///
    /// register_iter_dispatch(Arc::clone(&chronon_backend));
    ///
    /// let run_id = IterService::start(
    ///     &valence,
    ///     "MarkProcessedIter",
    ///     "demo_note",
    ///     IterRunOptions::default(),
    /// )
    /// .await?;
    /// ```
    pub async fn start(
        v: &Valence,
        iter_name: &str,
        target_table: &str,
        opts: IterRunOptions,
    ) -> Result<String> {
        let run_id = Self::create_run(v, iter_name, target_table, opts).await?;
        run_iter_orchestrator_now_for_registered_backend(&run_id).await?;
        Ok(run_id)
    }

    /// Drive an existing pending run with the inline row worker (test harness; no Chronon/Boson).
    ///
    /// # Errors
    ///
    /// Propagates orchestrator failures (including missing run).
    #[doc(hidden)]
    pub async fn start_for_tests(v: &Valence, run_id: &str) -> Result<()> {
        run_valence_iter_orchestrator_for_tests(v.clone(), run_id.to_string())
            .await
            .map_err(|e| Error::Internal(e.to_string()))
    }

    /// Create a pending run, drive it inline, and return the terminal [`ValenceIterRun`].
    ///
    /// For tests and examples without Chronon. Hosts should use [`Self::start`].
    ///
    /// # Errors
    ///
    /// Create validation / persist errors, orchestrator failures, or missing run after drive.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// use valence_platform::iter::run_service::{IterRunOptions, IterService};
    ///
    /// let run = IterService::run_for_tests(
    ///     &valence,
    ///     "MarkProcessedIter",
    ///     "demo_note",
    ///     IterRunOptions::default(),
    /// )
    /// .await?;
    /// ```
    #[doc(hidden)]
    pub async fn run_for_tests(
        v: &Valence,
        iter_name: &str,
        target_table: &str,
        opts: IterRunOptions,
    ) -> Result<ValenceIterRun> {
        let run_id = Self::create_run(v, iter_name, target_table, opts).await?;
        Self::start_for_tests(v, &run_id).await?;
        ValenceIterRun::get(&run_id, v, valence::use_!(r"In **Valence platform iter and deletion**, we **load Valence Iter Run** so the application can decide what to do next in this workflow. The result is used by **Valence platform iter and deletion** logic—not necessarily displayed on a page unless that feature’s UI shows it."))
            .await?
            .ok_or_else(|| Error::NotFound(format!("iter run {run_id} disappeared")))
    }

    /// Cancel a run that hasn't finished, recording who stopped it and when.
    ///
    /// Sets `status = cancelled`, `cancelled_by` (`by` as an actor JSON string, the same shape
    /// as `initiated_by`) and `cancelled_at`. Rows already handled stay as they are; the
    /// orchestrator and row workers skip the rest. The write runs as the caller, so only System
    /// and platform admins may cancel ([`crate::access`]).
    ///
    /// # Errors
    ///
    /// [`Error::NotFound`] for an unknown run or one the caller can't read, [`Error::Privacy`]
    /// when the caller may read but not cancel it, [`Error::Validation`] when the run has already
    /// finished (only `pending`, `scanning` and `processing` runs can be cancelled), and backend
    /// errors.
    pub async fn cancel_run(run_id: &str, by: Value, v: &Valence) -> Result<IterCancelOutcome> {
        let run = ValenceIterRun::get(run_id, v, valence::use_!(r"In **Valence platform iter and deletion**, we **load Valence Iter Run** so the application can decide what to do next in this workflow. The result is used by **Valence platform iter and deletion** logic—not necessarily displayed on a page unless that feature’s UI shows it."))
            .await?
            .ok_or_else(|| Error::NotFound(format!("iter run {run_id} not found")))?;
        if !CANCELLABLE_STATUSES.contains(run.status()) {
            return Err(Error::Validation(format!(
                "iter run {run_id} is {}; only pending, scanning or processing runs can be cancelled",
                run.status()
            )));
        }
        let done_rows = *run.processed_rows() + *run.skipped_rows() + *run.failed_rows();
        let remaining_rows = (*run.total_rows() - done_rows).max(0);
        ValenceIterRunMutable::get(
            run_id,
            v,
            valence::use_!(r"In **Valence platform iter and deletion**, we **load the iter run as a mutable builder** so it can be marked cancelled with who stopped it. Callers allowed for **Valence platform iter and deletion** use the updated data."),
        )
        .await?
        .set_status(ValenceIterRunStatus::Cancelled)?
        .set_cancelled_by(by.to_string())?
        .set_cancelled_at(Utc::now())?
        .commit()
        .await?;
        Ok(IterCancelOutcome {
            done_rows,
            remaining_rows,
        })
    }
}
