//! Enterprise Multi-Tenant RBAC & ABAC Engine with Row/Column-Level Security
//!
//! Production-grade security authorization subsystem designed for high-throughput
//! streaming query engines, distributed stream processors, and multi-tenant event brokers.
//!
//! # Architecture & Governance Features
//! - **Hierarchical Role-Based Access Control (RBAC)**: Role inheritance and standard action models.
//! - **Attribute-Based Access Control (ABAC)**: Contextual dynamic conditions (TimeWindow, IP subnets, MFA, Data Classification, Tenant ownership).
//! - **Fine-Grained Row & Column-Level Security (RLS / CLS)**: Multi-tenant predicate rewriting and column masking transforms (Redact, Nullify, PartialHash).
//! - **Delegation & Ephemeral Grants**: Cryptographic / TTL-backed temporary privileges with auto-revocation.
//! - **Policy Shadow & Conflict Analyzer**: Static graph analysis to detect shadowed, contradictory, and duplicate rules.
//! - **High-Performance Audit Trail**: Append-only deterministic authorization decision logging.

#![allow(dead_code)]

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

// ============================================================================
// Core RBAC / ABAC Types & Enums
// ============================================================================

/// Primary administrative roles recognized across the distributed streaming engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Role {
    /// Full platform cluster administration, security override, and policy modification.
    Admin,
    /// Pipeline operational duties: deploy, checkpoint, pause, resume, and inspect.
    Operator,
    /// Streaming query and application development: read streams, deploy queries, inspect schemas.
    Developer,
    /// Read-only consumer: stream consumption and non-sensitive analytical queries.
    Reader,
    /// Compliance and security auditing: read access to audit logs and security decisions.
    Auditor,
}

impl std::fmt::Display for Role {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self)
    }
}

/// Explicit executable actions that can be requested on streaming resources.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Action {
    /// Consume records from a topic, query a table, or read catalog metadata.
    Read,
    /// Ingest records into a topic or write sink tables.
    Write,
    /// Register or launch new streaming queries, jobs, and topologies.
    Deploy,
    /// Trigger manual checkpoints, savepoints, or state rollbacks.
    Checkpoint,
    /// Manage cluster configuration, dynamic topic alterations, or user grants.
    Administer,
    /// Drop topics, terminate jobs, or purge historical state.
    Delete,
}

impl std::fmt::Display for Action {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self)
    }
}

/// Evaluation outcome directive for an Access Control List rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Effect {
    /// Explicit permission grant when all conditions match.
    Allow,
    /// Explicit prohibition. Preempts Allow rules in Deny-first evaluation.
    Deny,
}

/// Sensitivity categorization of streaming data sources, topics, and table columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum DataClassification {
    /// Publicly accessible data; zero confidentiality restrictions.
    Public = 0,
    /// Internal business operational data; accessible to company staff.
    Internal = 1,
    /// Sensitive business, financial, or PII data; requires elevated verification.
    Confidential = 2,
    /// Highly sensitive data (credentials, secret keys, protected health info); strict isolation.
    Restricted = 3,
}

impl std::fmt::Display for DataClassification {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self)
    }
}

/// Permitted UTC operational window (inclusive start, exclusive end).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimeWindowUtc {
    /// Start hour in UTC (0..=23).
    pub start_hour_utc: u8,
    /// End hour in UTC (0..=24).
    pub end_hour_utc: u8,
}

impl TimeWindowUtc {
    /// Construct a new valid UTC window.
    pub fn new(start: u8, end: u8) -> Self {
        Self {
            start_hour_utc: start.min(23),
            end_hour_utc: end.min(24),
        }
    }

    /// Evaluates if a given UTC hour falls within the allowed operational window.
    pub fn is_active(&self, hour: u8) -> bool {
        if self.start_hour_utc <= self.end_hour_utc {
            hour >= self.start_hour_utc && hour < self.end_hour_utc
        } else {
            // Over-midnight span (e.g., 22:00 to 06:00 UTC)
            hour >= self.start_hour_utc || hour < self.end_hour_utc
        }
    }
}

/// Contextual conditions evaluated dynamically by the ABAC engine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AbacCondition {
    /// Request timestamp must fall within an operational time boundary.
    TimeWindowUtc(TimeWindowUtc),
    /// Client IP address must match an authorized CIDR prefix or subnet.
    AllowedIpPrefix(String),
    /// Authentication session must have successfully cleared Multi-Factor Authentication.
    MfaVerifiedRequired(bool),
    /// Maximum permitted data classification level for the subject.
    MaxDataClassification(DataClassification),
    /// User tenant must match the target resource's declared tenant ID.
    RequireTenantMatch,
}

/// Environmental metadata and contextual attributes accompanying an authorization request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestContext {
    /// Current evaluated hour in UTC (0..=23).
    pub current_hour_utc: u8,
    /// IP address of the originating client.
    pub client_ip: String,
    /// Whether the user session has been validated via MFA.
    pub mfa_verified: bool,
    /// Sensitivity tier of the target data stream or record batch.
    pub data_classification: DataClassification,
    /// Tenant identifier associated with the requesting principal.
    pub user_tenant_id: String,
    /// Optional tenant identifier owning the target resource.
    pub resource_tenant_id: Option<String>,
    /// Request timestamp in epoch seconds.
    pub timestamp_epoch_secs: u64,
}

impl RequestContext {
    /// Creates a standard default context for testing or simple evaluations.
    pub fn standard(user_tenant_id: impl Into<String>) -> Self {
        Self {
            current_hour_utc: 12,
            client_ip: "127.0.0.1".to_string(),
            mfa_verified: true,
            data_classification: DataClassification::Internal,
            user_tenant_id: user_tenant_id.into(),
            resource_tenant_id: None,
            timestamp_epoch_secs: 1700000000,
        }
    }

    /// Sets client IP address.
    pub fn with_client_ip(mut self, ip: impl Into<String>) -> Self {
        self.client_ip = ip.into();
        self
    }

    /// Sets MFA verification status.
    pub fn with_mfa(mut self, mfa: bool) -> Self {
        self.mfa_verified = mfa;
        self
    }

    /// Sets resource data classification.
    pub fn with_data_classification(mut self, classification: DataClassification) -> Self {
        self.data_classification = classification;
        self
    }

    /// Sets resource tenant ID.
    pub fn with_resource_tenant_id(mut self, tenant_id: impl Into<String>) -> Self {
        self.resource_tenant_id = Some(tenant_id.into());
        self
    }

    /// Sets current hour UTC.
    pub fn with_hour_utc(mut self, hour: u8) -> Self {
        self.current_hour_utc = hour % 24;
        self
    }

    /// Sets explicit timestamp.
    pub fn with_timestamp_epoch_secs(mut self, ts: u64) -> Self {
        self.timestamp_epoch_secs = ts;
        self
    }
}

// ============================================================================
// ACL Rule & Decision Models
// ============================================================================

/// Fine-grained Access Control List rule combining RBAC subjects and ABAC conditions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AclRule {
    /// Unique rule identifier for tracking and auditing.
    pub id: String,
    /// Target role if this rule targets a role group.
    pub role: Option<Role>,
    /// Specific user principal if this rule targets a single identity.
    pub user: Option<String>,
    /// Resource pattern (exact match or prefix with wildcard `*`).
    pub resource_pattern: String,
    /// Action being governed.
    pub action: Action,
    /// Allow or Deny directive.
    pub effect: Effect,
    /// Numerical priority (higher value takes precedence).
    pub priority: i32,
    /// ABAC conditional constraints that must all evaluate to true.
    pub conditions: Vec<AbacCondition>,
}

impl AclRule {
    /// Constructs a basic ACL rule without conditions.
    pub fn new(
        id: impl Into<String>,
        resource_pattern: impl Into<String>,
        action: Action,
        effect: Effect,
    ) -> Self {
        Self {
            id: id.into(),
            role: None,
            user: None,
            resource_pattern: resource_pattern.into(),
            action,
            effect,
            priority: 0,
            conditions: Vec::new(),
        }
    }

    /// Binds rule to a specific user principal.
    pub fn with_user(mut self, user: impl Into<String>) -> Self {
        self.user = Some(user.into());
        self
    }

    /// Binds rule to a specific role.
    pub fn with_role(mut self, role: Role) -> Self {
        self.role = Some(role);
        self
    }

    /// Sets rule priority.
    pub fn with_priority(mut self, priority: i32) -> Self {
        self.priority = priority;
        self
    }

    /// Appends an ABAC condition to the rule.
    pub fn with_condition(mut self, condition: AbacCondition) -> Self {
        self.conditions.push(condition);
        self
    }

    /// Checks if this rule's subject and resource match the target request.
    pub fn matches_request(
        &self,
        user: &str,
        user_roles: &HashSet<Role>,
        resource: &str,
        action: Action,
    ) -> bool {
        if self.action != action {
            return false;
        }

        // Subject check
        let subject_matched = match (&self.user, &self.role) {
            (Some(u), Some(r)) => u == user && user_roles.contains(r),
            (Some(u), None) => u == user,
            (None, Some(r)) => user_roles.contains(r),
            (None, None) => true, // Wildcard subject
        };

        if !subject_matched {
            return false;
        }

        // Resource pattern check
        pattern_matches(&self.resource_pattern, resource)
    }

    /// Evaluates whether all ABAC conditions in this rule are satisfied.
    pub fn evaluate_conditions(&self, context: &RequestContext) -> bool {
        for condition in &self.conditions {
            match condition {
                AbacCondition::TimeWindowUtc(window) => {
                    if !window.is_active(context.current_hour_utc) {
                        return false;
                    }
                }
                AbacCondition::AllowedIpPrefix(prefix) => {
                    if !context.client_ip.starts_with(prefix) {
                        return false;
                    }
                }
                AbacCondition::MfaVerifiedRequired(required) => {
                    if *required && !context.mfa_verified {
                        return false;
                    }
                }
                AbacCondition::MaxDataClassification(max_level) => {
                    if context.data_classification > *max_level {
                        return false;
                    }
                }
                AbacCondition::RequireTenantMatch => {
                    if let Some(ref res_tenant) = context.resource_tenant_id {
                        if res_tenant != &context.user_tenant_id {
                            return false;
                        }
                    } else {
                        // If resource has no tenant assigned, allow or reject depending on strictness
                        return false;
                    }
                }
            }
        }
        true
    }
}

/// Final evaluation output logged for audit compliance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccessDecision {
    /// True if permission is granted, false if rejected.
    pub allowed: bool,
    /// ID of the governing rule that settled the decision, if any.
    pub matched_rule_id: Option<String>,
    /// Human and machine-readable explanation of the authorization outcome.
    pub reason: String,
    /// Timestamp when decision was rendered.
    pub timestamp_epoch_secs: u64,
}

impl AccessDecision {
    /// Factory for an affirmative access grant.
    pub fn allow(rule_id: Option<String>, reason: impl Into<String>, timestamp: u64) -> Self {
        Self {
            allowed: true,
            matched_rule_id: rule_id,
            reason: reason.into(),
            timestamp_epoch_secs: timestamp,
        }
    }

    /// Factory for a rejected access attempt.
    pub fn deny(rule_id: Option<String>, reason: impl Into<String>, timestamp: u64) -> Self {
        Self {
            allowed: false,
            matched_rule_id: rule_id,
            reason: reason.into(),
            timestamp_epoch_secs: timestamp,
        }
    }
}

// ============================================================================
// Ephemeral Grants & Delegation
// ============================================================================

/// Temporary elevated privilege granted to a user for a bounded duration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TemporaryGrant {
    /// Unique grant voucher ID.
    pub grant_id: String,
    /// Recipient user principal.
    pub user: String,
    /// Delegated role.
    pub role: Role,
    /// Optional restricted resource scope pattern.
    pub resource_pattern: Option<String>,
    /// Expiration deadline in epoch seconds.
    pub expires_at_epoch_secs: u64,
}

impl TemporaryGrant {
    /// Evaluates if the temporary delegation is still active at the target timestamp.
    pub fn is_valid(&self, current_time_epoch_secs: u64) -> bool {
        current_time_epoch_secs < self.expires_at_epoch_secs
    }
}

// ============================================================================
// Row & Column-Level Security (RLS / CLS)
// ============================================================================

/// Policy governing row-level partition filtering in streaming SQL queries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowLevelSecurityPolicy {
    /// Target streaming table or topic view.
    pub table_name: String,
    /// Column name containing the tenant partition key (e.g. `tenant_id` or `org_id`).
    pub tenant_column: String,
    /// Roles that are exempt from row filtering (e.g., Admin, Auditor).
    pub allowed_roles_bypass: HashSet<Role>,
}

impl RowLevelSecurityPolicy {
    /// Creates a new row-level isolation policy.
    pub fn new(table_name: impl Into<String>, tenant_column: impl Into<String>) -> Self {
        Self {
            table_name: table_name.into(),
            tenant_column: tenant_column.into(),
            allowed_roles_bypass: HashSet::new(),
        }
    }

    /// Adds a role permitted to bypass tenant isolation filters.
    pub fn with_bypass_role(mut self, role: Role) -> Self {
        self.allowed_roles_bypass.insert(role);
        self
    }

    /// Generates the SQL WHERE predicate required to enforce tenant row boundaries.
    pub fn generate_sql_predicate(
        &self,
        effective_roles: &HashSet<Role>,
        tenant_id: &str,
    ) -> String {
        for role in effective_roles {
            if self.allowed_roles_bypass.contains(role) {
                return "1=1".to_string(); // Bypass: full table scan permitted
            }
        }
        format!("{} = '{}'", self.tenant_column, tenant_id)
    }
}

/// Column data masking strategy for unauthorized roles.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MaskingStrategy {
    /// Return the raw column data unperturbed.
    None,
    /// Replace value with fixed redacted literal: `'***REDACTED***'`.
    Redact,
    /// Replace value with SQL `NULL`.
    Nullify,
    /// Transform value via non-reversible cryptographic digest: `SHA256(col)`.
    PartialHash,
}

/// Column masking grant defining obfuscation rules for sensitive table attributes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnMaskingGrant {
    /// Governed table name.
    pub table_name: String,
    /// Governed column name.
    pub column_name: String,
    /// Masking strategy applied if role is not explicitly unmasked.
    pub strategy: MaskingStrategy,
    /// Roles permitted to view unmasked raw data.
    pub unmasked_roles: HashSet<Role>,
}

impl ColumnMaskingGrant {
    /// Creates a new column masking rule.
    pub fn new(
        table_name: impl Into<String>,
        column_name: impl Into<String>,
        strategy: MaskingStrategy,
    ) -> Self {
        Self {
            table_name: table_name.into(),
            column_name: column_name.into(),
            strategy,
            unmasked_roles: HashSet::new(),
        }
    }

    /// Registers a role permitted to inspect raw column contents.
    pub fn with_unmasked_role(mut self, role: Role) -> Self {
        self.unmasked_roles.insert(role);
        self
    }

    /// Applies masking projection rewrite given the active user's roles.
    pub fn apply_projection(&self, effective_roles: &HashSet<Role>) -> String {
        let is_unmasked = effective_roles
            .iter()
            .any(|r| self.unmasked_roles.contains(r));
        if is_unmasked {
            self.column_name.clone()
        } else {
            match self.strategy {
                MaskingStrategy::None => self.column_name.clone(),
                MaskingStrategy::Redact => format!("'***REDACTED***' AS {}", self.column_name),
                MaskingStrategy::Nullify => format!("NULL AS {}", self.column_name),
                MaskingStrategy::PartialHash => {
                    format!("SHA256({}) AS {}", self.column_name, self.column_name)
                }
            }
        }
    }
}

// ============================================================================
// Policy Shadow & Conflict Analyzer
// ============================================================================

/// Categorization of governance defects detected in the active ACL rulebase.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PolicyIssueKind {
    /// Two rules have identical subjects, patterns, actions, priority, and conditions.
    ExactDuplicate,
    /// An Allow rule is completely shadowed by an equal or higher priority Deny rule.
    ShadowedByDeny,
    /// Two rules targeting identical patterns with same priority declare contradictory effects.
    ContradictoryEffect,
    /// A lower priority Allow rule is rendered completely redundant by a broader Allow rule.
    RedundantAllow,
}

/// Specific security policy defect report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyIssue {
    /// Nature of the defect.
    pub issue_kind: PolicyIssueKind,
    /// Identifier of the primary or suppressing rule.
    pub primary_rule_id: String,
    /// Identifier of the shadowed or conflicting rule.
    pub secondary_rule_id: String,
    /// Diagnostic description.
    pub description: String,
}

/// Static analysis utility for policy graph verification.
pub struct PolicyShadowAnalyzer;

impl PolicyShadowAnalyzer {
    /// Scans a collection of ACL rules to uncover redundancies, shadowing, and logical contradictions.
    pub fn detect_shadowed_or_conflicting_rules(rules: &[AclRule]) -> Vec<PolicyIssue> {
        let mut issues = Vec::new();
        let total = rules.len();

        for i in 0..total {
            for j in (i + 1)..total {
                let r1 = &rules[i];
                let r2 = &rules[j];

                if r1.action != r2.action {
                    continue;
                }

                // Match subject equivalence or overlap
                let subjects_overlap = match (&r1.user, &r2.user, &r1.role, &r2.role) {
                    (Some(u1), Some(u2), _, _) => u1 == u2,
                    (_, _, Some(ro1), Some(ro2)) => ro1 == ro2,
                    (None, None, None, None) => true,
                    _ => false,
                };

                if !subjects_overlap {
                    continue;
                }

                // 1. Exact Duplicate
                if r1.resource_pattern == r2.resource_pattern
                    && r1.effect == r2.effect
                    && r1.priority == r2.priority
                    && r1.conditions == r2.conditions
                {
                    issues.push(PolicyIssue {
                        issue_kind: PolicyIssueKind::ExactDuplicate,
                        primary_rule_id: r1.id.clone(),
                        secondary_rule_id: r2.id.clone(),
                        description: format!(
                            "Rule '{}' and rule '{}' are exact duplicates for pattern '{}'.",
                            r1.id, r2.id, r1.resource_pattern
                        ),
                    });
                    continue;
                }

                // 2. Contradictory Effect on same pattern with same priority
                if r1.resource_pattern == r2.resource_pattern
                    && r1.effect != r2.effect
                    && r1.priority == r2.priority
                {
                    issues.push(PolicyIssue {
                        issue_kind: PolicyIssueKind::ContradictoryEffect,
                        primary_rule_id: r1.id.clone(),
                        secondary_rule_id: r2.id.clone(),
                        description: format!(
                            "Rule '{}' ({:?}) directly contradicts rule '{}' ({:?}) on pattern '{}' at identical priority {}.",
                            r1.id, r1.effect, r2.id, r2.effect, r1.resource_pattern, r1.priority
                        ),
                    });
                    continue;
                }

                // 3. Shadowed by Deny (Deny with >= priority covering Allow pattern)
                if r1.effect == Effect::Deny
                    && r2.effect == Effect::Allow
                    && r1.priority >= r2.priority
                    && pattern_covers(&r1.resource_pattern, &r2.resource_pattern)
                {
                    issues.push(PolicyIssue {
                        issue_kind: PolicyIssueKind::ShadowedByDeny,
                        primary_rule_id: r1.id.clone(),
                        secondary_rule_id: r2.id.clone(),
                        description: format!(
                            "Allow rule '{}' on '{}' is rendered dead code by Deny rule '{}' on broader pattern '{}'.",
                            r2.id, r2.resource_pattern, r1.id, r1.resource_pattern
                        ),
                    });
                    continue;
                }

                if r2.effect == Effect::Deny
                    && r1.effect == Effect::Allow
                    && r2.priority >= r1.priority
                    && pattern_covers(&r2.resource_pattern, &r1.resource_pattern)
                {
                    issues.push(PolicyIssue {
                        issue_kind: PolicyIssueKind::ShadowedByDeny,
                        primary_rule_id: r2.id.clone(),
                        secondary_rule_id: r1.id.clone(),
                        description: format!(
                            "Allow rule '{}' on '{}' is rendered dead code by Deny rule '{}' on broader pattern '{}'.",
                            r1.id, r1.resource_pattern, r2.id, r2.resource_pattern
                        ),
                    });
                    continue;
                }

                // 4. Redundant Allow (Broader Allow with higher priority rendered sub-allow superfluous)
                if r1.effect == Effect::Allow
                    && r2.effect == Effect::Allow
                    && r1.priority > r2.priority
                    && pattern_covers(&r1.resource_pattern, &r2.resource_pattern)
                    && r1.conditions.is_empty()
                {
                    issues.push(PolicyIssue {
                        issue_kind: PolicyIssueKind::RedundantAllow,
                        primary_rule_id: r1.id.clone(),
                        secondary_rule_id: r2.id.clone(),
                        description: format!(
                            "Allow rule '{}' on '{}' is redundant due to higher priority unconditioned Allow rule '{}' on '{}'.",
                            r2.id, r2.resource_pattern, r1.id, r1.resource_pattern
                        ),
                    });
                }
            }
        }

        issues
    }
}

// ============================================================================
// Pattern Matching Helpers
// ============================================================================

/// Evaluates if a target resource path matches a wildcard pattern.
pub fn pattern_matches(pattern: &str, target: &str) -> bool {
    if pattern == "*" || pattern == target {
        return true;
    }
    if let Some(prefix) = pattern.strip_suffix('*') {
        return target.starts_with(prefix);
    }
    if let Some(suffix) = pattern.strip_prefix('*') {
        return target.ends_with(suffix);
    }
    false
}

/// Evaluates if pattern `broad` covers the entire scope of pattern `narrow`.
fn pattern_covers(broad: &str, narrow: &str) -> bool {
    if broad == "*" || broad == narrow {
        return true;
    }
    if let Some(prefix) = broad.strip_suffix('*') {
        return narrow.starts_with(prefix);
    }
    false
}

// ============================================================================
// Core RBAC / ACL Authorization Engine
// ============================================================================

/// Central security engine orchestrating RBAC roles, ACL rules, ABAC context,
/// temporary delegations, row-level filters, and column masks.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RbacAclEngine {
    /// Persistent role assignments keyed by user identifier.
    user_roles: HashMap<String, HashSet<Role>>,
    /// Active ACL rulebase.
    acl_rules: Vec<AclRule>,
    /// Ephemeral delegation grants with expiration timestamps.
    temporary_grants: Vec<TemporaryGrant>,
    /// Row-level security policies keyed by table name.
    rls_policies: HashMap<String, RowLevelSecurityPolicy>,
    /// Column-level masking grants keyed by table name.
    column_grants: HashMap<String, Vec<ColumnMaskingGrant>>,
    /// Append-only audit decision trail.
    decision_log: Vec<AccessDecision>,
}

impl Default for RbacAclEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl RbacAclEngine {
    /// Initializes a fresh authorization engine with empty registries.
    pub fn new() -> Self {
        Self {
            user_roles: HashMap::new(),
            acl_rules: Vec::new(),
            temporary_grants: Vec::new(),
            rls_policies: HashMap::new(),
            column_grants: HashMap::new(),
            decision_log: Vec::new(),
        }
    }

    /// Assigns an administrative role to a user.
    pub fn assign_role(&mut self, user: impl Into<String>, role: Role) {
        self.user_roles.entry(user.into()).or_default().insert(role);
    }

    /// Removes a previously assigned role from a user.
    pub fn revoke_role(&mut self, user: &str, role: Role) -> bool {
        if let Some(roles) = self.user_roles.get_mut(user) {
            roles.remove(&role)
        } else {
            false
        }
    }

    /// Registers a new fine-grained ACL rule.
    pub fn add_acl_rule(&mut self, rule: AclRule) {
        self.acl_rules.push(rule);
    }

    /// Issues a temporary elevated role grant backed by a TTL.
    pub fn grant_with_ttl(
        &mut self,
        user: impl Into<String>,
        role: Role,
        resource_pattern: Option<String>,
        ttl_seconds: u64,
        current_time_epoch_secs: u64,
    ) -> String {
        let user_str = user.into();
        let grant_id = format!("grant-{}-{}-{}", user_str, role, current_time_epoch_secs);
        let grant = TemporaryGrant {
            grant_id: grant_id.clone(),
            user: user_str,
            role,
            resource_pattern,
            expires_at_epoch_secs: current_time_epoch_secs.saturating_add(ttl_seconds),
        };
        self.temporary_grants.push(grant);
        grant_id
    }

    /// Purges all expired temporary grants from memory.
    pub fn revoke_expired_grants(&mut self, current_time_epoch_secs: u64) -> usize {
        let before = self.temporary_grants.len();
        self.temporary_grants
            .retain(|grant| grant.is_valid(current_time_epoch_secs));
        before - self.temporary_grants.len()
    }

    /// Registers a row-level security policy for multi-tenant streaming tables.
    pub fn add_rls_policy(&mut self, policy: RowLevelSecurityPolicy) {
        self.rls_policies.insert(policy.table_name.clone(), policy);
    }

    /// Registers a column-level masking specification.
    pub fn add_column_masking_grant(&mut self, grant: ColumnMaskingGrant) {
        self.column_grants
            .entry(grant.table_name.clone())
            .or_default()
            .push(grant);
    }

    /// Computes SQL projection rewrites for requested table columns according to masking policies.
    pub fn filter_authorized_columns(
        &self,
        user: &str,
        table: &str,
        requested_columns: &[&str],
        current_time_epoch_secs: u64,
    ) -> Vec<String> {
        let effective_roles = self.get_effective_roles_for_user(user, current_time_epoch_secs);
        let table_grants = self.column_grants.get(table);

        requested_columns
            .iter()
            .map(|&col| {
                if let Some(grants) = table_grants {
                    if let Some(grant) = grants.iter().find(|g| g.column_name == col) {
                        return grant.apply_projection(&effective_roles);
                    }
                }
                col.to_string()
            })
            .collect()
    }

    /// Evaluates RLS predicate for a user executing a streaming SQL query on a table.
    pub fn generate_row_level_predicate(
        &self,
        user: &str,
        table: &str,
        tenant_id: &str,
        current_time_epoch_secs: u64,
    ) -> Option<String> {
        let effective_roles = self.get_effective_roles_for_user(user, current_time_epoch_secs);
        self.rls_policies
            .get(table)
            .map(|policy| policy.generate_sql_predicate(&effective_roles, tenant_id))
    }

    /// Performs static policy analysis to detect defects and contradictions.
    pub fn analyze_policies(&self) -> Vec<PolicyIssue> {
        PolicyShadowAnalyzer::detect_shadowed_or_conflicting_rules(&self.acl_rules)
    }

    /// Standard authorization entrypoint preserving legacy interface (no contextual ABAC).
    pub fn authorize(&mut self, user: &str, resource: &str, action: Action) -> AccessDecision {
        self.authorize_with_context(user, resource, action, None)
    }

    /// High-depth authorization engine evaluating RBAC, ABAC context, TTL grants, and Deny-first precedence.
    pub fn authorize_with_context(
        &mut self,
        user: &str,
        resource: &str,
        action: Action,
        context: Option<&RequestContext>,
    ) -> AccessDecision {
        let now = context.map_or(0, |ctx| ctx.timestamp_epoch_secs);
        let effective_roles = self.get_effective_roles_for_resource(user, resource, now);

        // 1. Gather all matching ACL rules
        let mut matching_rules: Vec<&AclRule> = self
            .acl_rules
            .iter()
            .filter(|rule| rule.matches_request(user, &effective_roles, resource, action))
            .filter(|rule| {
                if let Some(ctx) = context {
                    rule.evaluate_conditions(ctx)
                } else {
                    // If no context provided, rule passes only if it has zero ABAC conditions
                    rule.conditions.is_empty()
                }
            })
            .collect();

        // Sort descending by priority
        matching_rules.sort_by_key(|a| std::cmp::Reverse(a.priority));

        // 2. Strict Precedence: Deny overrides everything
        for rule in &matching_rules {
            if rule.effect == Effect::Deny {
                let decision = AccessDecision::deny(
                    Some(rule.id.clone()),
                    format!(
                        "Explicit DENY rule '{}' triggered on resource '{}' for action '{:?}'.",
                        rule.id, resource, action
                    ),
                    now,
                );
                self.decision_log.push(decision.clone());
                return decision;
            }
        }

        // 3. Explicit Allow Rules
        for rule in &matching_rules {
            if rule.effect == Effect::Allow {
                let decision = AccessDecision::allow(
                    Some(rule.id.clone()),
                    format!(
                        "Explicit ALLOW rule '{}' matched on resource '{}' for action '{:?}'.",
                        rule.id, resource, action
                    ),
                    now,
                );
                self.decision_log.push(decision.clone());
                return decision;
            }
        }

        // 3b. An ALLOW rule that targets this subject/resource/action but whose ABAC conditions
        // are not met acts as a guard: intrinsic role capabilities must not bypass it
        // (e.g. a deploy rule requiring MFA must not be sidestepped by the Operator role).
        let guarded_by_failed_conditions = self.acl_rules.iter().any(|rule| {
            rule.effect == Effect::Allow
                && !rule.conditions.is_empty()
                && rule.matches_request(user, &effective_roles, resource, action)
        });
        if guarded_by_failed_conditions {
            let decision = AccessDecision::deny(
                None,
                format!(
                    "ABAC conditions not satisfied for user '{}' on '{}' for action '{:?}'.",
                    user, resource, action
                ),
                now,
            );
            self.decision_log.push(decision.clone());
            return decision;
        }

        // 4. Default RBAC Role Hierarchy Capabilities
        for &role in &effective_roles {
            if Self::default_role_allows(role, action) {
                let decision = AccessDecision::allow(
                    None,
                    format!(
                        "Action '{:?}' permitted by intrinsic role '{:?}' capability on resource '{}'.",
                        action, role, resource
                    ),
                    now,
                );
                self.decision_log.push(decision.clone());
                return decision;
            }
        }

        // 5. Default-Deny Security Baseline
        let decision = AccessDecision::deny(
            None,
            format!(
                "Default-Deny: No matching ALLOW rule or intrinsic role permission for user '{}' on '{}'.",
                user, resource
            ),
            now,
        );
        self.decision_log.push(decision.clone());
        decision
    }

    /// Returns read-only slice of all recorded audit decisions.
    pub fn decision_log(&self) -> &[AccessDecision] {
        &self.decision_log
    }

    /// Clears decision audit log.
    pub fn clear_decision_log(&mut self) {
        self.decision_log.clear();
    }

    /// Internal helper calculating effective roles including active temporary grants.
    fn get_effective_roles_for_user(
        &self,
        user: &str,
        current_time_epoch_secs: u64,
    ) -> HashSet<Role> {
        let mut roles = self.user_roles.get(user).cloned().unwrap_or_default();
        for grant in &self.temporary_grants {
            if grant.user == user && grant.is_valid(current_time_epoch_secs) {
                roles.insert(grant.role);
            }
        }
        roles
    }

    /// Internal helper calculating effective roles for a specific resource path.
    fn get_effective_roles_for_resource(
        &self,
        user: &str,
        resource: &str,
        current_time_epoch_secs: u64,
    ) -> HashSet<Role> {
        let mut roles = self.user_roles.get(user).cloned().unwrap_or_default();
        for grant in &self.temporary_grants {
            if grant.user == user && grant.is_valid(current_time_epoch_secs) {
                if let Some(ref pattern) = grant.resource_pattern {
                    if pattern_matches(pattern, resource) {
                        roles.insert(grant.role);
                    }
                } else {
                    roles.insert(grant.role);
                }
            }
        }
        roles
    }

    /// Intrinsic action capabilities granted by standard roles out-of-the-box.
    fn default_role_allows(role: Role, action: Action) -> bool {
        match role {
            Role::Admin => true,
            Role::Operator => matches!(
                action,
                Action::Read | Action::Write | Action::Deploy | Action::Checkpoint
            ),
            Role::Developer => matches!(action, Action::Read | Action::Write | Action::Deploy),
            Role::Reader => matches!(action, Action::Read),
            Role::Auditor => matches!(action, Action::Read | Action::Checkpoint),
        }
    }
}

// ============================================================================
// Comprehensive Unit Tests (14 Tests)
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_01_default_deny_unassigned_user() {
        let mut engine = RbacAclEngine::new();
        let decision = engine.authorize("anonymous", "topics/telemetry", Action::Read);
        assert!(!decision.allowed);
        assert!(decision.matched_rule_id.is_none());
        assert!(decision.reason.contains("Default-Deny"));
    }

    #[test]
    fn test_02_role_hierarchy_permissions() {
        let mut engine = RbacAclEngine::new();
        engine.assign_role("alice", Role::Reader);
        engine.assign_role("bob", Role::Operator);
        engine.assign_role("charlie", Role::Admin);

        // Reader can read but not write
        assert!(
            engine
                .authorize("alice", "topics/data", Action::Read)
                .allowed
        );
        assert!(
            !engine
                .authorize("alice", "topics/data", Action::Write)
                .allowed
        );

        // Operator can deploy & checkpoint, but not delete cluster or administer
        assert!(
            engine
                .authorize("bob", "jobs/pipeline1", Action::Deploy)
                .allowed
        );
        assert!(
            engine
                .authorize("bob", "jobs/pipeline1", Action::Checkpoint)
                .allowed
        );
        assert!(
            !engine
                .authorize("bob", "jobs/pipeline1", Action::Administer)
                .allowed
        );

        // Admin has full omnipotent authorization
        assert!(
            engine
                .authorize("charlie", "cluster/config", Action::Administer)
                .allowed
        );
        assert!(
            engine
                .authorize("charlie", "topics/data", Action::Delete)
                .allowed
        );
    }

    #[test]
    fn test_03_explicit_allow_acl_rule() {
        let mut engine = RbacAclEngine::new();
        engine.assign_role("david", Role::Reader);

        // Default reader cannot write
        assert!(
            !engine
                .authorize("david", "topics/metrics", Action::Write)
                .allowed
        );

        // Add explicit allow rule for david on topics/metrics
        let rule = AclRule::new(
            "rule-allow-metrics-write",
            "topics/metrics",
            Action::Write,
            Effect::Allow,
        )
        .with_user("david")
        .with_priority(10);
        engine.add_acl_rule(rule);

        let decision = engine.authorize("david", "topics/metrics", Action::Write);
        assert!(decision.allowed);
        assert_eq!(
            decision.matched_rule_id.as_deref(),
            Some("rule-allow-metrics-write")
        );
    }

    #[test]
    fn test_04_deny_takes_precedence_over_allow() {
        let mut engine = RbacAclEngine::new();
        engine.assign_role("elena", Role::Operator);

        // Elena as operator can normally write to topics
        assert!(
            engine
                .authorize("elena", "finance/payroll", Action::Write)
                .allowed
        );

        // Add strict DENY rule on finance/*
        let deny_rule = AclRule::new(
            "deny-finance-write",
            "finance/*",
            Action::Write,
            Effect::Deny,
        )
        .with_priority(100);
        engine.add_acl_rule(deny_rule);

        // Add conflicting ALLOW rule with lower or equal priority
        let allow_rule = AclRule::new(
            "allow-finance-write",
            "finance/payroll",
            Action::Write,
            Effect::Allow,
        )
        .with_priority(50);
        engine.add_acl_rule(allow_rule);

        let decision = engine.authorize("elena", "finance/payroll", Action::Write);
        assert!(!decision.allowed);
        assert_eq!(
            decision.matched_rule_id.as_deref(),
            Some("deny-finance-write")
        );
    }

    #[test]
    fn test_05_abac_mfa_verification_condition() {
        let mut engine = RbacAclEngine::new();
        let rule = AclRule::new(
            "require-mfa-deploy",
            "production/*",
            Action::Deploy,
            Effect::Allow,
        )
        .with_role(Role::Operator)
        .with_condition(AbacCondition::MfaVerifiedRequired(true));
        engine.add_acl_rule(rule);
        engine.assign_role("frank", Role::Operator);

        let mut ctx = RequestContext::standard("tenant-core");

        // Without MFA: rejected
        ctx.mfa_verified = false;
        let d1 =
            engine.authorize_with_context("frank", "production/job", Action::Deploy, Some(&ctx));
        assert!(!d1.allowed);

        // With MFA: approved
        ctx.mfa_verified = true;
        let d2 =
            engine.authorize_with_context("frank", "production/job", Action::Deploy, Some(&ctx));
        assert!(d2.allowed);
        assert_eq!(d2.matched_rule_id.as_deref(), Some("require-mfa-deploy"));
    }

    #[test]
    fn test_06_abac_ip_prefix_condition() {
        let mut engine = RbacAclEngine::new();
        let rule = AclRule::new(
            "ip-subnet-whitelist",
            "admin/*",
            Action::Administer,
            Effect::Allow,
        )
        .with_user("grace")
        .with_condition(AbacCondition::AllowedIpPrefix("10.200.".to_string()));
        engine.add_acl_rule(rule);

        let mut ctx = RequestContext::standard("tenant-sec");

        // Disallowed external IP
        ctx.client_ip = "192.168.1.50".to_string();
        let d1 =
            engine.authorize_with_context("grace", "admin/vault", Action::Administer, Some(&ctx));
        assert!(!d1.allowed);

        // Authorized internal subnet IP
        ctx.client_ip = "10.200.4.15".to_string();
        let d2 =
            engine.authorize_with_context("grace", "admin/vault", Action::Administer, Some(&ctx));
        assert!(d2.allowed);
    }

    #[test]
    fn test_07_abac_time_window_condition() {
        let mut engine = RbacAclEngine::new();
        let rule = AclRule::new(
            "biz-hours-only",
            "finance/batches",
            Action::Write,
            Effect::Allow,
        )
        .with_user("heidi")
        .with_condition(AbacCondition::TimeWindowUtc(TimeWindowUtc::new(9, 17)));
        engine.add_acl_rule(rule);

        let mut ctx = RequestContext::standard("tenant-fin");

        // Off-hours at 22:00 UTC
        ctx.current_hour_utc = 22;
        let d1 =
            engine.authorize_with_context("heidi", "finance/batches", Action::Write, Some(&ctx));
        assert!(!d1.allowed);

        // Business hours at 14:00 UTC
        ctx.current_hour_utc = 14;
        let d2 =
            engine.authorize_with_context("heidi", "finance/batches", Action::Write, Some(&ctx));
        assert!(d2.allowed);
    }

    #[test]
    fn test_08_abac_data_classification_boundary() {
        let mut engine = RbacAclEngine::new();
        let rule = AclRule::new(
            "max-internal-data",
            "streams/lake",
            Action::Read,
            Effect::Allow,
        )
        .with_role(Role::Reader)
        .with_condition(AbacCondition::MaxDataClassification(
            DataClassification::Internal,
        ));
        engine.add_acl_rule(rule);
        engine.assign_role("ivan", Role::Reader);

        let mut ctx = RequestContext::standard("tenant-a");

        // Public data: approved
        ctx.data_classification = DataClassification::Public;
        assert!(
            engine
                .authorize_with_context("ivan", "streams/lake", Action::Read, Some(&ctx))
                .allowed
        );

        // Internal data: approved
        ctx.data_classification = DataClassification::Internal;
        assert!(
            engine
                .authorize_with_context("ivan", "streams/lake", Action::Read, Some(&ctx))
                .allowed
        );

        // Confidential & Restricted data: rejected
        ctx.data_classification = DataClassification::Confidential;
        assert!(
            !engine
                .authorize_with_context("ivan", "streams/lake", Action::Read, Some(&ctx))
                .allowed
        );

        ctx.data_classification = DataClassification::Restricted;
        assert!(
            !engine
                .authorize_with_context("ivan", "streams/lake", Action::Read, Some(&ctx))
                .allowed
        );
    }

    #[test]
    fn test_09_abac_tenant_isolation_boundary() {
        let mut engine = RbacAclEngine::new();
        let rule = AclRule::new(
            "tenant-match-rule",
            "multi-tenant/*",
            Action::Read,
            Effect::Allow,
        )
        .with_role(Role::Reader)
        .with_condition(AbacCondition::RequireTenantMatch);
        engine.add_acl_rule(rule);
        engine.assign_role("judy", Role::Reader);

        let mut ctx = RequestContext::standard("tenant-alpha");

        // Matching tenant
        ctx.resource_tenant_id = Some("tenant-alpha".to_string());
        assert!(
            engine
                .authorize_with_context("judy", "multi-tenant/orders", Action::Read, Some(&ctx))
                .allowed
        );

        // Cross-tenant breach attempt
        ctx.resource_tenant_id = Some("tenant-beta".to_string());
        assert!(
            !engine
                .authorize_with_context("judy", "multi-tenant/orders", Action::Read, Some(&ctx))
                .allowed
        );
    }

    #[test]
    fn test_10_temporary_grant_with_ttl() {
        let mut engine = RbacAclEngine::new();
        // Kevin starts with zero privileges
        assert!(
            !engine
                .authorize("kevin", "ops/engine", Action::Deploy)
                .allowed
        );

        let now = 1000;
        let ttl = 300; // 5 minutes
        engine.grant_with_ttl("kevin", Role::Operator, Some("ops/*".to_string()), ttl, now);

        let mut ctx = RequestContext::standard("tenant-ops").with_timestamp_epoch_secs(1150);

        // Within TTL: permitted
        let d1 = engine.authorize_with_context("kevin", "ops/engine", Action::Deploy, Some(&ctx));
        assert!(d1.allowed);

        // Beyond TTL (now = 1400): expired and rejected
        ctx.timestamp_epoch_secs = 1350;
        let d2 = engine.authorize_with_context("kevin", "ops/engine", Action::Deploy, Some(&ctx));
        assert!(!d2.allowed);
    }

    #[test]
    fn test_11_revoke_expired_grants_cleanup() {
        let mut engine = RbacAclEngine::new();
        engine.grant_with_ttl("u1", Role::Reader, None, 100, 1000); // expires at 1100
        engine.grant_with_ttl("u2", Role::Operator, None, 500, 1000); // expires at 1500

        assert_eq!(engine.temporary_grants.len(), 2);

        // Clean at t = 1200: first grant should be revoked, second remains
        let revoked = engine.revoke_expired_grants(1200);
        assert_eq!(revoked, 1);
        assert_eq!(engine.temporary_grants.len(), 1);
        assert_eq!(engine.temporary_grants[0].user, "u2");
    }

    #[test]
    fn test_12_row_level_security_predicate_generation() {
        let mut engine = RbacAclEngine::new();
        let rls = RowLevelSecurityPolicy::new("customer_events", "organization_id")
            .with_bypass_role(Role::Admin)
            .with_bypass_role(Role::Auditor);
        engine.add_rls_policy(rls);

        engine.assign_role("reader_user", Role::Reader);
        engine.assign_role("admin_user", Role::Admin);

        let pred_reader = engine
            .generate_row_level_predicate("reader_user", "customer_events", "org_999", 1000)
            .expect("policy must exist");
        assert_eq!(pred_reader, "organization_id = 'org_999'");

        let pred_admin = engine
            .generate_row_level_predicate("admin_user", "customer_events", "org_999", 1000)
            .expect("policy must exist");
        assert_eq!(pred_admin, "1=1");
    }

    #[test]
    fn test_13_column_level_security_masking() {
        let mut engine = RbacAclEngine::new();
        let grant_ssn = ColumnMaskingGrant::new("users", "ssn", MaskingStrategy::Redact)
            .with_unmasked_role(Role::Admin);
        let grant_salary = ColumnMaskingGrant::new("users", "salary", MaskingStrategy::Nullify)
            .with_unmasked_role(Role::Admin);
        let grant_email = ColumnMaskingGrant::new("users", "email", MaskingStrategy::PartialHash)
            .with_unmasked_role(Role::Admin);

        engine.add_column_masking_grant(grant_ssn);
        engine.add_column_masking_grant(grant_salary);
        engine.add_column_masking_grant(grant_email);

        engine.assign_role("analyst", Role::Reader);
        engine.assign_role("superadmin", Role::Admin);

        let req_cols = ["id", "ssn", "salary", "email"];

        // Analyst receives masked / redacted projections
        let analyst_cols = engine.filter_authorized_columns("analyst", "users", &req_cols, 1000);
        assert_eq!(
            analyst_cols,
            vec![
                "id".to_string(),
                "'***REDACTED***' AS ssn".to_string(),
                "NULL AS salary".to_string(),
                "SHA256(email) AS email".to_string()
            ]
        );

        // Superadmin receives raw column names
        let admin_cols = engine.filter_authorized_columns("superadmin", "users", &req_cols, 1000);
        assert_eq!(
            admin_cols,
            vec![
                "id".to_string(),
                "ssn".to_string(),
                "salary".to_string(),
                "email".to_string()
            ]
        );
    }

    #[test]
    fn test_14_policy_shadow_and_conflict_detection() {
        let r1 = AclRule::new("r1", "topics/*", Action::Read, Effect::Deny)
            .with_user("user_x")
            .with_priority(10);
        let r2 = AclRule::new("r2", "topics/telemetry", Action::Read, Effect::Allow)
            .with_user("user_x")
            .with_priority(5);
        let r3 = AclRule::new("r3", "jobs/calc", Action::Deploy, Effect::Allow)
            .with_role(Role::Developer)
            .with_priority(20);
        let r4 = AclRule::new("r4", "jobs/calc", Action::Deploy, Effect::Deny)
            .with_role(Role::Developer)
            .with_priority(20);
        let r5 = AclRule::new("r5", "jobs/calc", Action::Deploy, Effect::Allow)
            .with_role(Role::Developer)
            .with_priority(20);

        let rules = vec![r1, r2, r3, r4, r5];
        let issues = PolicyShadowAnalyzer::detect_shadowed_or_conflicting_rules(&rules);

        assert!(!issues.is_empty());
        let has_shadow = issues
            .iter()
            .any(|i| i.issue_kind == PolicyIssueKind::ShadowedByDeny);
        let has_contradiction = issues
            .iter()
            .any(|i| i.issue_kind == PolicyIssueKind::ContradictoryEffect);
        let has_duplicate = issues
            .iter()
            .any(|i| i.issue_kind == PolicyIssueKind::ExactDuplicate);

        assert!(has_shadow, "Must detect r2 shadowed by r1");
        assert!(
            has_contradiction,
            "Must detect r3 vs r4 contradictory effect"
        );
        assert!(has_duplicate, "Must detect r3 vs r5 exact duplicate");
    }
}
