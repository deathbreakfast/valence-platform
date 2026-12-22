//! The host-provided platform admin check and the [`PLATFORM_ADMIN`] policy that calls it.

use std::any::Any;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use valence::{Actor, ActorContext, Error, PolicyEvaluator, PrivacyOperation, Valence};

/// Decides whether the actor on a Valence handle is a platform admin, who may read and manage
/// every deletion and iter run.
///
/// Hosts implement this on top of their own permission system and register it once at boot
/// with [`register_platform_admin_check`].
///
/// # Contract
///
/// [`PLATFORM_ADMIN`] calls this while Valence evaluates a privacy policy, once per row it
/// checks. Read permission data with raw backend APIs (for example Gauge's `actor_can_raw`),
/// never typed Model APIs: a Model read evaluates privacy again and can recurse into this
/// check. Return `Ok(false)` for actors that aren't admins; reserve `Err` for a check that
/// couldn't run.
#[async_trait]
pub trait PlatformAdminCheck: Send + Sync + std::fmt::Debug + 'static {
    /// `Ok(true)` when `v.actor()` is a platform admin.
    ///
    /// # Errors
    ///
    /// The host's permission lookup failed. [`PLATFORM_ADMIN`] turns it into
    /// [`valence::Error::Privacy`], so the access is refused.
    async fn is_platform_admin(&self, v: &Valence) -> valence::Result<bool>;
}

static GLOBAL_CHECK: OnceLock<Arc<dyn PlatformAdminCheck>> = OnceLock::new();
static WARNED_MISSING: AtomicBool = AtomicBool::new(false);

/// Register the process-wide platform admin check. Call once at boot, before serving requests
/// or starting deletion and iter workers.
///
/// Until a check is registered, nobody but System passes [`PLATFORM_ADMIN`], so admins see
/// only the runs they started themselves. A second call is ignored with a warning.
///
/// # Examples
///
/// ```rust,no_run
/// use std::sync::Arc;
/// use async_trait::async_trait;
/// use valence::Valence;
/// use valence_platform::access::{register_platform_admin_check, PlatformAdminCheck};
///
/// #[derive(Debug)]
/// struct OpsTeamOnly;
///
/// #[async_trait]
/// impl PlatformAdminCheck for OpsTeamOnly {
///     async fn is_platform_admin(&self, v: &Valence) -> valence::Result<bool> {
///         Ok(v.actor().user_id() == Some("ops-lead"))
///     }
/// }
///
/// register_platform_admin_check(Arc::new(OpsTeamOnly));
/// ```
pub fn register_platform_admin_check(check: Arc<dyn PlatformAdminCheck>) {
    if GLOBAL_CHECK.set(check).is_err() {
        log::warn!(
            target: "valence_platform::access",
            "register_platform_admin_check: a check is already registered, ignoring"
        );
    }
}

/// A platform admin check bound to one Valence runtime through
/// [`valence::ValenceBuilder::extension`]. It wins over the process-wide registration, which
/// suits tests and hosts that build runtimes with different admin rules.
///
/// # Examples
///
/// ```rust,no_run
/// use std::sync::Arc;
/// # use async_trait::async_trait;
/// use valence::Valence;
/// use valence_platform::access::{PlatformAdminCheck, PlatformAdminCheckPort};
/// # #[derive(Debug)]
/// # struct OpsTeamOnly;
/// # #[async_trait]
/// # impl PlatformAdminCheck for OpsTeamOnly {
/// #     async fn is_platform_admin(&self, v: &Valence) -> valence::Result<bool> {
/// #         Ok(v.actor().user_id() == Some("ops-lead"))
/// #     }
/// # }
///
/// let port = Arc::new(PlatformAdminCheckPort::new(Arc::new(OpsTeamOnly)));
/// let v = Valence::builder().extension(port).build()?;
/// # Ok::<(), valence::Error>(())
/// ```
#[derive(Debug, Clone)]
pub struct PlatformAdminCheckPort(Arc<dyn PlatformAdminCheck>);

impl PlatformAdminCheckPort {
    /// Wrap `check` for [`valence::ValenceBuilder::extension`].
    #[must_use]
    pub fn new(check: Arc<dyn PlatformAdminCheck>) -> Self {
        Self(check)
    }
}

/// Policy rule that admits System and platform admins. See [`PlatformAdminGate`].
pub const PLATFORM_ADMIN: PlatformAdminGate = PlatformAdminGate;

/// Admits System, then asks the platform admin check: the runtime's
/// [`PlatformAdminCheckPort`] if it has one, else the check passed to
/// [`register_platform_admin_check`]. Denies when neither exists.
#[derive(Debug, Clone, Copy)]
pub struct PlatformAdminGate;

#[async_trait]
impl PolicyEvaluator for PlatformAdminGate {
    fn name(&self) -> &'static str {
        "platform_admin"
    }

    fn description(&self) -> Option<&'static str> {
        Some("Allow System and platform admins (host-registered check)")
    }

    async fn evaluate(
        &self,
        op: PrivacyOperation,
        _record: &serde_json::Value,
        actor: &dyn ActorContext,
        v: &Valence,
    ) -> valence::Result<bool> {
        let viewer: Actor = serde_json::from_value(actor.actor_json().clone())
            .map_err(|e| Error::Internal(format!("invalid actor context: {e}")))?;
        if viewer.is_system() {
            return Ok(true);
        }
        if viewer.is_anonymous() {
            return Ok(false);
        }
        let check = match v.extension::<PlatformAdminCheckPort>() {
            Some(port) => Arc::clone(&port.0),
            None => match GLOBAL_CHECK.get() {
                Some(check) => Arc::clone(check),
                None => {
                    if !WARNED_MISSING.swap(true, Ordering::Relaxed) {
                        log::warn!(
                            target: "valence_platform::access",
                            "no platform admin check registered; denying platform_admin ({op:?})"
                        );
                    }
                    return Ok(false);
                }
            },
        };
        let viewer_handle = v.with_actor(viewer);
        check.is_platform_admin(&viewer_handle).await.map_err(|e| {
            log::warn!(
                target: "valence_platform::access",
                "platform admin check failed: {}",
                error_class(&e)
            );
            Error::Privacy(format!("PLATFORM_ADMIN check failed: {}", error_class(&e)))
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// The error's variant name, so logs and messages never carry actor or record details.
fn error_class(e: &Error) -> String {
    let text = format!("{e:?}");
    text.split(['(', ' ', '{'])
        .next()
        .unwrap_or("Error")
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_class_is_the_variant_name() {
        assert_eq!(error_class(&Error::Internal("alice@x".into())), "Internal");
        assert_eq!(error_class(&Error::NotFound("u-9".into())), "NotFound");
    }
}
