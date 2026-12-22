//! Sync privacy rules that match a stored actor JSON field against the viewer.

use serde_json::Value;
use valence::privacy::PrivacyRule;
use valence::Actor;

/// Allows the actor named in the row's `requested_by` field (deletion runs, steps, errors).
pub const REQUESTED_BY_VIEWER: PrivacyRule = PrivacyRule {
    name: "requested_by_viewer",
    description: Some("Allow the actor who asked for this deletion"),
    check: |record, viewer| actor_matches_field(record, "requested_by", viewer),
};

/// Allows the actor named in the row's `initiated_by` field (iter runs, batches, row errors).
pub const INITIATED_BY_VIEWER: PrivacyRule = PrivacyRule {
    name: "initiated_by_viewer",
    description: Some("Allow the actor who started this iter run"),
    check: |record, viewer| actor_matches_field(record, "initiated_by", viewer),
};

/// True when `record[field]` holds an actor (a JSON string or object in Valence's externally
/// tagged `Actor` form) that is the same signed-in user or service user as `viewer`.
///
/// Anonymous and System never match, and neither does a value that doesn't parse (legacy bare
/// ids, `"null"`), so such rows stay visible to System and platform admins only.
#[must_use]
pub fn actor_matches_field(record: &Value, field: &str, viewer: &Actor) -> bool {
    let Some(stored) = record.get(field) else {
        return false;
    };
    let parsed = match stored {
        Value::String(text) => serde_json::from_str::<Actor>(text).ok(),
        Value::Object(_) => serde_json::from_value::<Actor>(stored.clone()).ok(),
        _ => None,
    };
    let Some(owner) = parsed else {
        return false;
    };
    match (&owner, viewer) {
        (Actor::User { user_id: a }, Actor::User { user_id: b }) => a == b,
        _ => match (owner.service_name(), viewer.service_name()) {
            (Some(a), Some(b)) => a == b,
            _ => false,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn user(id: &str) -> Actor {
        Actor::User {
            user_id: id.to_string(),
        }
    }

    #[test]
    fn requested_by_viewer_matches_user_and_service_user() {
        let row = json!({ "requested_by": r#"{"User":{"user_id":"alice"}}"# });
        assert!((REQUESTED_BY_VIEWER.check)(&row, &user("alice")));

        let bot = |name: &str| Actor::ServiceUser {
            service_name: name.to_string(),
        };
        let row = json!({ "requested_by": r#"{"ServiceUser":{"service_name":"ops-bot"}}"# });
        assert!((REQUESTED_BY_VIEWER.check)(&row, &bot("ops-bot")));
        assert!(!(REQUESTED_BY_VIEWER.check)(&row, &bot("other-bot")));
        assert!(!(REQUESTED_BY_VIEWER.check)(&row, &user("ops-bot")));
    }

    #[test]
    fn requested_by_viewer_rejects_anonymous_null_and_other_user() {
        let row = json!({ "requested_by": r#"{"User":{"user_id":"alice"}}"# });
        assert!(!(REQUESTED_BY_VIEWER.check)(&row, &user("bob")));
        assert!(!(REQUESTED_BY_VIEWER.check)(&row, &Actor::Anonymous));
        let system = Actor::System {
            operation: "job".into(),
        };
        assert!(!(REQUESTED_BY_VIEWER.check)(&row, &system));

        for stored in [json!("null"), Value::Null, json!("alice"), json!(7)] {
            let row = json!({ "requested_by": stored });
            assert!(!(REQUESTED_BY_VIEWER.check)(&row, &user("alice")), "{row}");
        }
        assert!(!(REQUESTED_BY_VIEWER.check)(&json!({}), &user("alice")));
    }

    #[test]
    fn accepts_object_and_string_forms() {
        let as_object = json!({ "initiated_by": { "User": { "user_id": "alice" } } });
        let as_string = json!({ "initiated_by": r#"{"User":{"user_id":"alice"}}"# });
        assert!((INITIATED_BY_VIEWER.check)(&as_object, &user("alice")));
        assert!((INITIATED_BY_VIEWER.check)(&as_string, &user("alice")));
        assert!(!(INITIATED_BY_VIEWER.check)(&as_string, &user("bob")));
    }
}
