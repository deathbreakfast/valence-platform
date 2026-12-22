// ValenceDeletionRun — one deletion request and its progress (see the `valence-platform` crate docs).
//
// Valence's `DeletionService` writes these rows through the raw backend, so every field but `id`
// is optional (rows written before this schema existed may lack any of them) and timestamps
// stay RFC 3339 strings, the form they have always been stored in.

use ::valence::prelude::*;
use ::valence::privacy_policies::common::SYSTEM_ONLY;


valence_schema! {
    ValenceDeletionRun {
        repository: "https://github.com/unified-field-dev/valence-platform",
        table: "valence_deletion_run",
        version: "0.1.0",
        database: crate::DEFAULT_PLATFORM_STORAGE,
        description: "One deletion request: the root record, who asked, and its progress",

        privacy: {
            gdpr_compliant: false,
        },

        policies: {
            read: {
                always_allow: [],
                allow: [SYSTEM_ONLY, crate::access::REQUESTED_BY_VIEWER, crate::access::PLATFORM_ADMIN],
                block: [],
                always_block: [],
            },
            create: {
                always_allow: [],
                allow: [SYSTEM_ONLY, crate::access::REQUESTED_BY_VIEWER, crate::access::PLATFORM_ADMIN],
                block: [],
                always_block: [],
            },
            update: {
                always_allow: [],
                allow: [SYSTEM_ONLY, crate::access::PLATFORM_ADMIN],
                block: [],
                always_block: [],
            },
            delete: {
                always_allow: [],
                allow: [SYSTEM_ONLY],
                block: [],
                always_block: [],
            },
        },

        fields: [
            id: {
                r#type: FieldType::String,
                primary_key: true,
                required: true,
            },
            root_table: {
                r#type: FieldType::String,
                required: false,
            },
            root_record_id: {
                r#type: FieldType::String,
                required: false,
            },
            status: {
                r#type: FieldType::String,
                required: false,
            },
            total_steps: {
                r#type: FieldType::Integer,
                required: false,
            },
            completed_steps: {
                r#type: FieldType::Integer,
                required: false,
            },
            failed_steps: {
                r#type: FieldType::Integer,
                required: false,
            },
            requested_by: {
                r#type: FieldType::String,
                required: false,
            },
            requested_at: {
                r#type: FieldType::String,
                required: false,
            },
            started_at: {
                r#type: FieldType::String,
                required: false,
            },
            completed_at: {
                r#type: FieldType::String,
                required: false,
            },
            error_message: {
                r#type: FieldType::String,
                required: false,
            },
            failure_kind: {
                r#type: FieldType::String,
                required: false,
            },
            failure_table: {
                r#type: FieldType::String,
                required: false,
            },
            failure_message: {
                r#type: FieldType::String,
                required: false,
            },
            cancelled_by: {
                r#type: FieldType::String,
                required: false,
            },
            cancelled_at: {
                r#type: FieldType::String,
                required: false,
            },
            cancel_reason: {
                r#type: FieldType::String,
                required: false,
            },
            retried_by: {
                r#type: FieldType::String,
                required: false,
            },
            retried_at: {
                r#type: FieldType::String,
                required: false,
            },
            reason: {
                r#type: FieldType::String,
                required: false,
            },
            ticket: {
                r#type: FieldType::String,
                required: false,
            },
            due_at: {
                r#type: FieldType::String,
                required: false,
            },
        ]
    }
}
