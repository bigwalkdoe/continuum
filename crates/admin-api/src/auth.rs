//! Authentication and tenant scopes for the admin API.
//!
//! Operators configure bearer tokens, each allowed to access a set of
//! organizations and/or workspaces. The middleware validates the `Authorization`
//! header and attaches a [`Principal`]; handlers and (in a later layer) the
//! store enforce that scope. Tokens are runtime configuration and are never
//! committed.

use std::collections::{HashMap, HashSet};
use std::sync::RwLock;

use continuum_core::{OrganizationId, WorkspaceId};
use serde::Deserialize;
use uuid::Uuid;

use axum::{
    body::Body,
    extract::State,
    http::{header, Method, Request, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::json;

use crate::store::WorkspaceRow;
use crate::AppState;

/// A configured bearer token and the tenants it may access.
#[derive(Debug, Clone)]
struct AuthToken {
    token: String,
    organization_ids: HashSet<OrganizationId>,
    workspace_ids: HashSet<WorkspaceId>,
    all_organizations: bool,
    all_workspaces: bool,
    manage_orgs: bool,
    capabilities: HashSet<Capability>,
}

/// Organizations and workspaces granted to a token at runtime (for example,
/// the tenant it just created).
#[derive(Debug, Default)]
struct TenantGrants {
    organizations: HashSet<OrganizationId>,
    workspaces: HashSet<WorkspaceId>,
}

/// The parsed token configuration.
#[derive(Debug)]
pub struct AuthConfig {
    tokens: Vec<AuthToken>,
    /// Runtime grants for each token, so bootstrap does not require a restart.
    grants: RwLock<HashMap<usize, TenantGrants>>,
}

#[derive(Deserialize)]
struct RawToken {
    token: String,
    #[serde(default)]
    organization_ids: Vec<String>,
    #[serde(default)]
    workspace_ids: Vec<String>,
    #[serde(default)]
    manage_orgs: bool,
    /// Optional capability set; when absent/empty the token holds every
    /// capability (full) for backward compatibility. A read-only agent sets
    /// `["read"]`.
    #[serde(default)]
    capabilities: Vec<String>,
}

impl AuthConfig {
    /// Loads the configuration from `CONTINUUM_API_TOKENS`.
    ///
    /// The server fails closed when this errors: without a non-empty
    /// configuration no request can authenticate.
    pub fn from_env() -> Result<Self, String> {
        let raw = std::env::var("CONTINUUM_API_TOKENS").map_err(|_| {
            "CONTINUUM_API_TOKENS is required; provide a JSON array of tokens and scopes"
                .to_string()
        })?;
        Self::parse_str(&raw)
    }

    /// Parses a JSON array of token/scope entries.
    ///
    /// Each entry is `{"token": "...", "organization_ids": ["uuid|*"],
    /// "workspace_ids": ["uuid|*"], "manage_orgs": bool}`. An empty list,
    /// duplicate tokens, and malformed IDs are errors.
    pub fn parse_str(raw: &str) -> Result<Self, String> {
        let raw_tokens: Vec<RawToken> = serde_json::from_str(raw)
            .map_err(|e| format!("invalid token configuration JSON: {e}"))?;
        if raw_tokens.is_empty() {
            return Err("token configuration must contain at least one token".to_string());
        }

        let mut tokens = Vec::with_capacity(raw_tokens.len());
        let mut seen = HashSet::new();
        for (index, raw) in raw_tokens.into_iter().enumerate() {
            if raw.token.is_empty() {
                return Err(format!("token {index} has an empty token"));
            }
            if !seen.insert(raw.token.clone()) {
                return Err("token configuration contains a duplicate token".to_string());
            }
            let (organization_ids, all_organizations) =
                parse_scope(&raw.organization_ids).map_err(|e| format!("token {index}: {e}"))?;
            let (workspace_ids, all_workspaces) =
                parse_scope(&raw.workspace_ids).map_err(|e| format!("token {index}: {e}"))?;
            let capabilities = if raw.capabilities.is_empty() {
                Capability::all()
            } else {
                let mut set = HashSet::new();
                for name in &raw.capabilities {
                    match Capability::parse(name) {
                        Some(c) => {
                            set.insert(c);
                        }
                        None => {
                            return Err(format!(
                                "token {index}: unknown capability '{name}' (expected read/write/verify/promote/sync_admin)"
                            ))
                        }
                    }
                }
                set
            };
            tokens.push(AuthToken {
                token: raw.token,
                organization_ids,
                workspace_ids,
                all_organizations,
                all_workspaces,
                manage_orgs: raw.manage_orgs,
                capabilities,
            });
        }

        Ok(Self {
            tokens,
            grants: RwLock::new(HashMap::new()),
        })
    }

    /// An empty configuration: no token authenticates (deny all).
    pub fn empty() -> Self {
        Self {
            tokens: Vec::new(),
            grants: RwLock::new(HashMap::new()),
        }
    }

    /// Looks up the principal for a bearer token (without the scheme).
    pub fn principal(&self, bearer: &str) -> Option<Principal> {
        let index = self
            .tokens
            .iter()
            .position(|token| constant_time_eq(token.token.as_bytes(), bearer.as_bytes()))?;
        let token = &self.tokens[index];

        let mut organization_ids = token.organization_ids.clone();
        let mut workspace_ids = token.workspace_ids.clone();
        if let Ok(grants) = self.grants.read() {
            if let Some(granted) = grants.get(&index) {
                organization_ids.extend(granted.organizations.iter().copied());
                workspace_ids.extend(granted.workspaces.iter().copied());
            }
        }

        Some(Principal {
            organization_ids,
            workspace_ids,
            all_organizations: token.all_organizations,
            all_workspaces: token.all_workspaces,
            manage_orgs: token.manage_orgs,
            capabilities: token.capabilities.clone(),
            token_index: index,
            credential_id: None,
        })
    }

    /// Grants an organization to the token that created it, so bootstrap does
    /// not require editing the configuration and restarting.
    pub fn grant_org(&self, token_index: usize, organization: OrganizationId) {
        let mut grants = self
            .grants
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        grants
            .entry(token_index)
            .or_default()
            .organizations
            .insert(organization);
    }

    /// Grants a workspace to the token that created it, including personal
    /// workspaces that have no organization to inherit access through.
    pub fn grant_workspace(&self, token_index: usize, workspace: WorkspaceId) {
        let mut grants = self
            .grants
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        grants
            .entry(token_index)
            .or_default()
            .workspaces
            .insert(workspace);
    }
}

fn parse_scope(raw: &[String]) -> Result<(HashSet<OrganizationId>, bool), String> {
    let mut ids = HashSet::new();
    let mut all = false;
    for value in raw {
        if value == "*" {
            all = true;
            continue;
        }
        let parsed = uuid::Uuid::parse_str(value)
            .map_err(|e| format!("invalid tenant id {value:?}: {e}"))?;
        ids.insert(parsed);
    }
    Ok((ids, all))
}

/// A delegated capability a token may hold. Tenant scopes (org/workspace)
/// say WHAT a principal can reach; capabilities say WHAT it may DO.
/// This is the first-class principal/capability model: a read-only agent holds
/// only [`Capability::Read`] and cannot write, verify, promote, or administer
/// sync, even within its own workspaces.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Capability {
    Read,
    Write,
    Verify,
    Promote,
    SyncAdmin,
}

impl Capability {
    /// Every capability (the default for a token that doesn't specify).
    pub fn all() -> HashSet<Capability> {
        [
            Capability::Read,
            Capability::Write,
            Capability::Verify,
            Capability::Promote,
            Capability::SyncAdmin,
        ]
        .into_iter()
        .collect()
    }

    /// Parses a capability name from config (`"read"`, `"write"`, ...).
    pub fn parse(name: &str) -> Option<Capability> {
        Some(match name {
            "read" => Capability::Read,
            "write" => Capability::Write,
            "verify" => Capability::Verify,
            "promote" => Capability::Promote,
            "sync_admin" | "sync-admin" => Capability::SyncAdmin,
            _ => return None,
        })
    }
}

/// A caller authenticated by a configured token, with its tenant scope and capabilities.
#[derive(Clone, Debug)]
pub struct Principal {
    organization_ids: HashSet<OrganizationId>,
    workspace_ids: HashSet<WorkspaceId>,
    all_organizations: bool,
    all_workspaces: bool,
    manage_orgs: bool,
    capabilities: HashSet<Capability>,
    token_index: usize,
    /// Set when this principal came from a DB-backed agent credential (#41);
    /// `None` for static configured tokens.
    credential_id: Option<Uuid>,
}

impl Principal {
    pub fn allows_org(&self, organization: OrganizationId) -> bool {
        self.all_organizations || self.organization_ids.contains(&organization)
    }

    pub fn allows_workspace(&self, workspace: WorkspaceId) -> bool {
        self.all_workspaces || self.workspace_ids.contains(&workspace)
    }

    pub fn can_manage_orgs(&self) -> bool {
        self.manage_orgs
    }

    pub fn can_manage_critical_memories(&self) -> bool {
        // #40's boolean slice is folded into #38's full capability model:
        // managing critical memories requires the `promote` capability.
        self.can(Capability::Promote)
    }

    pub fn token_index(&self) -> usize {
        self.token_index
    }

    /// Stable audit/actor label: `credential:{id}` for a DB-backed agent
    /// credential (#41) or `token:{index}` for a static configured token.
    pub fn actor_id_string(&self) -> String {
        match self.credential_id {
            Some(id) => format!("credential:{id}"),
            None => format!("token:{}", self.token_index),
        }
    }

    /// True when this principal came from a DB-backed agent credential (#41).
    pub(crate) fn is_credential(&self) -> bool {
        self.credential_id.is_some()
    }

    /// Builds a principal scoped to a single agent-credential's workspace (and
    /// optional organization) with an explicit capability set (#41).
    pub fn from_agent_credential(
        credential_id: Uuid,
        workspace_id: WorkspaceId,
        organization_id: Option<OrganizationId>,
        capabilities: Vec<Capability>,
    ) -> Self {
        let mut organization_ids = HashSet::new();
        if let Some(org) = organization_id {
            organization_ids.insert(org);
        }
        let mut workspace_ids = HashSet::new();
        workspace_ids.insert(workspace_id);
        Self {
            organization_ids,
            workspace_ids,
            all_organizations: false,
            all_workspaces: false,
            manage_orgs: false,
            capabilities: capabilities.into_iter().collect(),
            token_index: 0,
            credential_id: Some(credential_id),
        }
    }

    /// True when the principal holds `cap`.
    pub fn can(&self, cap: Capability) -> bool {
        self.capabilities.contains(&cap)
    }

    /// Ensures the principal holds `cap`, else a forbidden error.
    pub fn require(&self, cap: Capability) -> Result<(), crate::store::StoreError> {
        if self.can(cap) {
            Ok(())
        } else {
            Err(crate::store::StoreError::Forbidden(match cap {
                Capability::Read => "read",
                Capability::Write => "write",
                Capability::Verify => "verify",
                Capability::Promote => "promote",
                Capability::SyncAdmin => "sync_admin",
            }))
        }
    }

    /// Returns a principal with wildcard access to all tenants, for use by the
    /// sync consumer (which ships every workspace the node can see) and tests.
    pub fn wildcard_principal() -> Self {
        Self {
            organization_ids: HashSet::new(),
            workspace_ids: HashSet::new(),
            all_organizations: true,
            all_workspaces: true,
            manage_orgs: false,
            capabilities: Capability::all(),
            token_index: 0,
            credential_id: None,
        }
    }

    /// A principal representing the retention background task (a system actor,
    /// not a configured API token). Uses a sentinel token index so audit
    /// records attribute erasures to the retention task rather than to the
    /// first configured API token.
    pub fn retention_system_principal() -> Self {
        let mut p = Self::wildcard_principal();
        p.token_index = usize::MAX;
        p
    }

    /// Returns a wildcard principal with the critical-memory capability for tests.
    #[cfg(test)]
    pub(crate) fn critical_principal() -> Self {
        let mut principal = Self::wildcard_principal();
        principal.capabilities.insert(Capability::Promote);
        principal
    }

    /// An otherwise-privileged principal WITHOUT `promote`, for tests that need
    /// a full-capability caller that must not manage critical memories (#40's
    /// boolean slice assumed wildcard lacked the flag; under #38's model we
    /// model that explicitly).
    #[allow(dead_code)]
    pub(crate) fn full_without_promote() -> Self {
        let mut principal = Self::wildcard_principal();
        principal.capabilities.remove(&Capability::Promote);
        principal
    }

    /// A principal with organization-wide (all organizations) access but NO
    /// workspace access, for tests that exercise organization-scoped grants
    /// (e.g. agent credentials across an organization's workspaces).
    #[allow(dead_code)]
    pub(crate) fn all_organizations_no_workspaces(capabilities: Vec<Capability>) -> Self {
        Self {
            organization_ids: HashSet::new(),
            workspace_ids: HashSet::new(),
            all_organizations: true,
            all_workspaces: false,
            manage_orgs: false,
            capabilities: capabilities.into_iter().collect(),
            token_index: 0,
            credential_id: None,
        }
    }

    /// Returns a scoped principal for tests.
    #[allow(dead_code)]
    pub(crate) fn scoped(
        organization_ids: HashSet<OrganizationId>,
        workspace_ids: HashSet<WorkspaceId>,
    ) -> Self {
        Self {
            organization_ids,
            workspace_ids,
            all_organizations: false,
            all_workspaces: false,
            manage_orgs: false,
            capabilities: Capability::all(),
            token_index: 0,
            credential_id: None,
        }
    }

    /// Returns a scoped principal holding explicit capabilities, for tests
    /// and for delegating least-privilege agents. Embedders building custom
    /// auth front-ends can use it directly; otherwise it is exercised by the
    /// in-crate test suite.
    #[allow(dead_code)]
    pub(crate) fn scoped_with_capabilities(
        organization_ids: HashSet<OrganizationId>,
        workspace_ids: HashSet<WorkspaceId>,
        capabilities: Vec<Capability>,
    ) -> Self {
        Self {
            organization_ids,
            workspace_ids,
            all_organizations: false,
            all_workspaces: false,
            manage_orgs: false,
            capabilities: capabilities.into_iter().collect(),
            token_index: 0,
            credential_id: None,
        }
    }

    /// Tenant scope components exposed for PostgreSQL GUC configuration.
    pub fn organization_ids(&self) -> &HashSet<OrganizationId> {
        &self.organization_ids
    }

    pub fn workspace_ids(&self) -> &HashSet<WorkspaceId> {
        &self.workspace_ids
    }

    pub fn all_organizations(&self) -> bool {
        self.all_organizations
    }

    pub fn all_workspaces(&self) -> bool {
        self.all_workspaces
    }
}

/// A workspace is accessible when its ID or its organization is allowed.
pub fn workspace_accessible(principal: &Principal, workspace: &WorkspaceRow) -> bool {
    principal.allows_workspace(workspace.id)
        || workspace
            .organization_id
            .is_some_and(|organization| principal.allows_org(organization))
}

/// The IDs of every workspace the principal can access.
pub fn accessible_workspace_ids(
    principal: &Principal,
    workspaces: &[WorkspaceRow],
) -> HashSet<WorkspaceId> {
    workspaces
        .iter()
        .filter(|workspace| workspace_accessible(principal, workspace))
        .map(|workspace| workspace.id)
        .collect()
}

/// Compares two slices in constant time with respect to their contents.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut difference = 0u8;
    for (x, y) in a.iter().zip(b) {
        difference |= x ^ y;
    }
    difference == 0
}

/// Rejects requests without a valid bearer token; exempts `GET /health`.
///
/// Resolution order: static configured tokens (fast, in-memory) first, then
/// DB-backed agent credentials (#41). Credential revocation/expiry are enforced
/// immediately against the store on every request (no cache), so a revoked
/// credential fails its very next request. The principal is inserted into
/// request extensions for handlers to scope their work with.
pub async fn auth_middleware(
    State(app): State<AppState>,
    mut request: Request<Body>,
    next: Next,
) -> Response {
    if request.method() == Method::GET && request.uri().path() == "/health" {
        return next.run(request).await;
    }

    let bearer = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .filter(|token| !token.is_empty());

    let Some(bearer) = bearer else {
        return unauthorized();
    };

    // Fast path: static bootstrap tokens (in-memory, no I/O).
    if let Some(principal) = app.auth.principal(bearer) {
        request.extensions_mut().insert(principal);
        return next.run(request).await;
    }

    // Slow path: DB-backed agent credential. Revocation/expiry are enforced
    // immediately (no cache), so a revoked credential is rejected on the next
    // request; unknown/expired tokens are denied.
    match app.store.validate_credential(bearer).await {
        Ok(Some(principal)) => {
            request.extensions_mut().insert(principal);
            next.run(request).await
        }
        Ok(None) => unauthorized(),
        Err(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "credential validation unavailable" })),
        )
            .into_response(),
    }
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({ "error": "unauthorized" })),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOKEN_A: &str = "token-a";
    const TOKEN_B: &str = "token-b";
    const ORG_1: &str = "11111111-1111-4111-8111-111111111111";
    const ORG_2: &str = "22222222-2222-4222-8222-222222222222";
    const WS_1: &str = "33333333-3333-4333-8333-333333333333";
    const WS_2: &str = "44444444-4444-4444-8444-444444444444";

    fn config() -> AuthConfig {
        let raw = format!(
            r#"[
                {{"token":"{TOKEN_A}","organization_ids":["{ORG_1}"],"workspace_ids":[],"manage_orgs":false}},
                {{"token":"{TOKEN_B}","organization_ids":[],"workspace_ids":["*"],"manage_orgs":true}}
            ]"#
        );
        AuthConfig::parse_str(&raw).unwrap()
    }

    #[test]
    fn auth_config_parses_tokens() {
        let config = config();
        assert!(config.principal(TOKEN_A).is_some());
        assert!(config.principal(TOKEN_B).is_some());
        assert!(config.principal("unknown").is_none());
    }

    #[test]
    fn auth_config_rejects_invalid_json() {
        assert!(AuthConfig::parse_str("{not json").is_err());
        assert!(AuthConfig::parse_str("[]").is_err());
    }

    #[test]
    fn auth_config_rejects_duplicate_tokens() {
        let raw = r#"[{"token":"same","organization_ids":[],"workspace_ids":[]},
              {"token":"same","organization_ids":[],"workspace_ids":[]}]"#;
        assert!(AuthConfig::parse_str(raw).is_err());
    }

    #[test]
    fn auth_config_rejects_bad_ids() {
        let raw = r#"[{"token":"t","organization_ids":["not-a-uuid"],"workspace_ids":[]}]"#;
        assert!(AuthConfig::parse_str(raw).is_err());
    }

    #[test]
    fn principal_lookup_and_scopes() {
        let config = config();
        let a = config.principal(TOKEN_A).unwrap();
        assert!(a.allows_org(ORG_1.parse().unwrap()));
        assert!(!a.allows_org(ORG_2.parse().unwrap()));
        assert!(!a.can_manage_orgs());

        let b = config.principal(TOKEN_B).unwrap();
        assert!(b.allows_workspace(WS_1.parse().unwrap()));
        assert!(b.allows_workspace(WS_2.parse().unwrap()));
        assert!(b.can_manage_orgs());
    }

    #[test]
    fn granted_organization_is_visible_on_next_lookup() {
        let config = config();
        let mut principal = config.principal(TOKEN_A).unwrap();
        assert!(!principal.allows_org(ORG_2.parse().unwrap()));

        config.grant_org(principal.token_index(), ORG_2.parse().unwrap());
        principal = config.principal(TOKEN_A).unwrap();
        assert!(principal.allows_org(ORG_2.parse().unwrap()));
    }

    #[test]
    fn workspace_accessibility_via_organization() {
        let config = config();
        let principal = config.principal(TOKEN_A).unwrap();
        let workspace = WorkspaceRow {
            id: WS_1.parse().unwrap(),
            name: "ws".into(),
            organization_id: Some(ORG_1.parse().unwrap()),
            scope: "personal".into(),
            created_at: chrono::Utc::now(),
        };
        assert!(workspace_accessible(&principal, &workspace));

        let foreign = WorkspaceRow {
            organization_id: Some(ORG_2.parse().unwrap()),
            ..workspace
        };
        assert!(!workspace_accessible(&principal, &foreign));
    }

    #[test]
    fn critical_memory_capability_is_separate_from_manage_orgs() {
        let raw = r#"[
            {"token":"orgs","organization_ids":[],"workspace_ids":["*"],"manage_orgs":true,"capabilities":["read","write","verify","sync_admin"]},
            {"token":"critical","organization_ids":[],"workspace_ids":["*"],"capabilities":["promote"]}
        ]"#;
        let config = AuthConfig::parse_str(raw).unwrap();
        let orgs = config.principal("orgs").unwrap();
        assert!(orgs.can_manage_orgs());
        assert!(!orgs.can_manage_critical_memories());
        let critical = config.principal("critical").unwrap();
        assert!(critical.can_manage_critical_memories());
        assert!(!critical.can_manage_orgs());
    }

    #[test]
    fn constant_time_eq_basic() {
        assert!(constant_time_eq(b"same", b"same"));
        assert!(!constant_time_eq(b"same", b"differ"));
        assert!(!constant_time_eq(b"short", b"longer"));
    }
}
