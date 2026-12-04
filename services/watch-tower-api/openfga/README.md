# OpenFGA model for Super Planet

Import `model.fga` into OpenFGA and set `OPENFGA_STORE_ID` and
`OPENFGA_AUTHORIZATION_MODEL_ID` to the store and model IDs.

Every domain uses `domain_resource:<domain>.<base64url(subject_id)>` for
record access. The gateway derives the OpenFGA user key as
`user:oidc_<base64url-sha256(issuer + NUL + sub)>`.

Use `grant-role` and `revoke-role` to manage `reader` and `writer`
relationships. Both commands require the target domain and resolve the user
through an active identity link. The gateway checks the relationship and
active per-client consent for each operation. A writer can also read with
read consent.

Register a follow-up role with `watch-tower-api register-followup-role`
using `{"domain":"library","role":"catalog_reviewer","actor_identity":"operator","recipient_binding_types":["library.mailbox"]}`
as input. Use `grant-followup-role` and `revoke-followup-role` to manage
assignments for that domain and role. The gateway uses `assignee` on
`review_role:<domain>.<role>.<base64url(subject_id)>` to resolve recipients at
delivery time. Each recipient must have an active account link of one of the
configured binding types. When an identity has several configured types, the
first type in the list takes priority. Assign record access separately when a
reviewer needs it.

The operator CLI audits access and follow-up assignment changes in
`watch_tower.mcp_audit`.
