//! Who can read and manage deletion and iter runs.
//!
//! Deletion runs, their steps and errors, and iter runs with their batches and row errors
//! record who asked for the work, which records it touches and why. Their Valence policies
//! keep that between three kinds of actor:
//!
//! - **The requester** reads the runs it asked for, with their steps and errors
//!   ([`REQUESTED_BY_VIEWER`], [`INITIATED_BY_VIEWER`]). It may create a deletion run that
//!   names itself, which is what `Model::delete` does.
//! - **Platform admins** read every run and may cancel, retry and annotate them, and start or
//!   cancel iter runs ([`PLATFORM_ADMIN`]). The host decides who that is.
//! - **System** jobs (the Chronon orchestrators and sweeps, and the Boson workers they
//!   enqueue) read and write everything, because they start as System.
//!
//! Anyone else gets nothing: reads skip the rows, and writes fail with
//! [`valence::Error::Privacy`].
//!
//! # Register the admin check
//!
//! Platform admins are whoever your host says they are. Implement [`PlatformAdminCheck`] on
//! your permission system and register it at boot, next to
//! [`crate::deletion::dispatch::register_deletion_dispatch`]. Do this in every process that
//! serves admin pages or runs deletion and iter workers.
//!
//! **Prerequisites:** a permission lookup that doesn't go through typed Model reads (see the
//! [`PlatformAdminCheck`] contract).
//!
//! ```rust,no_run
//! use std::sync::Arc;
//! use async_trait::async_trait;
//! use valence::Valence;
//! use valence_platform::access::{register_platform_admin_check, PlatformAdminCheck};
//!
//! #[derive(Debug)]
//! struct OpsTeamOnly;
//!
//! #[async_trait]
//! impl PlatformAdminCheck for OpsTeamOnly {
//!     async fn is_platform_admin(&self, v: &Valence) -> valence::Result<bool> {
//!         Ok(v.actor().user_id() == Some("ops-lead"))
//!     }
//! }
//!
//! fn wire(chronon: Arc<dyn chronon_coordinator::ChrononCoordinatorBackend>) {
//!     register_platform_admin_check(Arc::new(OpsTeamOnly));
//!     valence_platform::deletion::dispatch::register_deletion_dispatch(chronon);
//! }
//! ```
//!
//! **Outcome:** `ops-lead` sees every run on the admin pages and can cancel or retry them.
//!
//! **Failure:** with no check registered, [`PLATFORM_ADMIN`] denies everyone but System and
//! logs one warning, so admins see only their own runs. A check that returns `Err` refuses the
//! access with [`valence::Error::Privacy`]. A second registration is ignored with a warning.
//! Tests and hosts with several runtimes can bind a check to one runtime with
//! [`PlatformAdminCheckPort`] instead; it wins over the global registration.
//!
//! **Next:** [See who can read a run](#see-who-can-read-a-run).
//!
//! # See who can read a run
//!
//! A deletion run belongs to the actor that asked for it. Read runs with that actor's own
//! Valence handle, the same session handle a request uses, and the policies do the rest.
//!
//! **Prerequisites:** a registered admin check ([Register the admin check](#register-the-admin-check))
//! for the admin case.
//!
//! ```rust,ignore
//! use valence_platform::deletion::run_service::DeletionService;
//!
//! let run_id = valence::admin_entity_delete::queue_delete_entity_returning_run_id(
//!     "demo_note", &note_id, &alice,
//! )
//! .await?
//! .expect("queued");
//! assert!(DeletionService::get_run_json(&run_id, &alice).await?.is_some()); // requester
//! assert!(DeletionService::get_run_json(&run_id, &bob).await?.is_none()); // another member
//! assert!(DeletionService::get_run_json(&run_id, &ops_lead).await?.is_some()); // admin
//! ```
//!
//! **Outcome:** lists such as `DeletionService::list_runs_recent` return only the rows the
//! viewer may read, and a run the viewer can't read looks the same as a missing one.
//!
//! **Failure:** cancelling or retrying as the requester fails with
//! [`valence::Error::Privacy`]; only platform admins and System manage runs. Steps, errors,
//! batches and row errors written before these policies have no requester copy, so only System
//! and admins see them.
//!
//! **Next:** [cancel and retry runs](crate::deletion::run_service::DeletionService::cancel_run)
//! as an admin.

mod admin_check;
mod rules;

pub use admin_check::{
    register_platform_admin_check, PlatformAdminCheck, PlatformAdminCheckPort, PlatformAdminGate,
    PLATFORM_ADMIN,
};
pub use rules::{actor_matches_field, INITIATED_BY_VIEWER, REQUESTED_BY_VIEWER};
