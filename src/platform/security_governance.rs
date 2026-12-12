use std::collections::{HashMap, HashSet};
use crate::error::{Result, StreamError};
use crate::pipeline::extensions::{PiiMaskingInterceptor, RecordInterceptor};
use crate::security::audit_ledger::AuditLedger;
use crate::security::data_quality::{DataQualityFirewall, QualityRule};
use crate::security::envelope_crypto::{EncryptedEnvelope, EnvelopeKeyManager, NonceReplayGuard, TenantContext};
use crate::security::quota_governor::{DeficitRoundRobinScheduler, QuotaDecision, ScheduledPacket, TenantInvoiceUnits, TenantPriorityClass, TenantQuota, TenantQuotaGovernor};
use crate::security::rbac_acl::{AclRule, Action, ColumnMaskingGrant, PolicyIssue, PolicyShadowAnalyzer, RbacAclEngine, RequestContext, Role, RowLevelSecurityPolicy};
use crate::types::Record;

#[derive(Debug, Clone)]
pub struct GovernedRecordOutcome { pub record: Record<String, String>, pub encrypted_envelope: EncryptedEnvelope, pub rls_predicate: String, pub authorized_columns: Vec<String>, pub pii_redacted: bool, pub audit_merkle_root: String }

pub struct ZeroTrustGovernancePlane {
    pub rbac: RbacAclEngine, pub kms: EnvelopeKeyManager, pub replay_guards: HashMap<String, NonceReplayGuard>,
    pub quotas: TenantQuotaGovernor, pub scheduler: DeficitRoundRobinScheduler, pub firewall: DataQualityFirewall,
    pub pii_masker: PiiMaskingInterceptor, pub audit: AuditLedger,
    pub accepted_records: u64, pub denied_records: u64, pub throttled_records: u64, pub quarantined_records: u64,
}
impl ZeroTrustGovernancePlane {
    pub fn new(master_kek: [u8; 32]) -> Self {
        let mut firewall = DataQualityFirewall::new();
        firewall.add_rule(QualityRule::NotEmpty { field: "key".into() });
        firewall.add_rule(QualityRule::NotEmpty { field: "value".into() });
        Self { rbac: RbacAclEngine::new(), kms: EnvelopeKeyManager::new(master_kek), replay_guards: HashMap::new(), quotas: TenantQuotaGovernor::with_cluster_limits(1_000_000, 0.85), scheduler: DeficitRoundRobinScheduler::new(), firewall, pii_masker: PiiMaskingInterceptor::new(), audit: AuditLedger::new(), accepted_records: 0, denied_records: 0, throttled_records: 0, quarantined_records: 0 }
    }
    pub fn provision_tenant(&mut self, tenant_id: &str, admin_user: &str, max_eps: u64, max_state_bytes: u64, priority: TenantPriorityClass) {
        self.rbac.assign_role(admin_user, Role::StreamOperator);
        self.rbac.add_acl_rule(AclRule::new(format!("rule-{tenant_id}-ingest"), format!("streams/{tenant_id}/*"), Action::Write).with_role(Role::StreamOperator).with_priority(100));
        self.rbac.add_rls_policy(RowLevelSecurityPolicy::new("orders", "tenant_id").with_bypass_role(Role::Admin));
        self.quotas.set_tenant_quota(tenant_id, TenantQuota::new(max_eps, max_eps * 2, max_state_bytes, 16).with_priority_class(priority));
        self.scheduler.set_tenant_priority(tenant_id, priority);
        self.replay_guards.entry(tenant_id.to_string()).or_insert_with(|| NonceReplayGuard::new(4096));
        self.audit.append(admin_user, "PROVISION_TENANT", tenant_id, format!("eps={max_eps} state_bytes={max_state_bytes}"), 0);
    }
    pub fn add_column_masking(&mut self, grant: ColumnMaskingGrant) { self.rbac.add_column_masking_grant(grant); }
    pub fn analyze_policy_conflicts(&self) -> Vec<PolicyIssue> { self.rbac.analyze_policies() }
    pub fn static_policy_audit(rules: &[AclRule]) -> Vec<PolicyIssue> { PolicyShadowAnalyzer::detect_shadowed_or_conflicting_rules(rules) }
    #[allow(clippy::too_many_arguments)]
    pub fn authorize_and_ingest(&mut self, tenant_id: &str, user: &str, nonce: u64, candidate_columns: &[String], record: Record<String, String>) -> Result<GovernedRecordOutcome> {
        let (ts_secs, ts_ms) = ((record.event_time.max(0) as u64) / 1000, record.event_time.max(0) as u64);
        let ctx = RequestContext::standard(tenant_id).with_resource_tenant_id(tenant_id).with_timestamp_epoch_secs(ts_secs);
        let decision = self.rbac.authorize_with_context(user, &format!("streams/{tenant_id}/orders"), Action::Write, &ctx);
        if !decision.allowed { self.denied_records += 1; self.audit.append(user, "RBAC_DENY", tenant_id, &decision.reason, ts_ms); return Err(StreamError::Execution(format!("RBAC negado: {}", decision.reason))); }
        let guard = self.replay_guards.entry(tenant_id.to_string()).or_insert_with(|| NonceReplayGuard::new(4096));
        if let Err(err) = guard.check_and_update(nonce) { self.denied_records += 1; self.audit.append(user, "REPLAY_REJECTED", tenant_id, err.to_string(), ts_ms); return Err(StreamError::Execution(format!("Replay detectado: {err}"))); }
        let q_dec = self.quotas.check_and_consume_at(tenant_id, 1, ts_ms);
        if q_dec != QuotaDecision::Allowed { self.throttled_records += 1; self.audit.append(user, "QUOTA_THROTTLED", tenant_id, format!("{q_dec:?}"), ts_ms); return Err(StreamError::Backpressure(format!("Cota excedida: {q_dec:?}"))); }
        self.quotas.billing_meter().record_events(tenant_id, 1);
        self.scheduler.enqueue(ScheduledPacket { tenant_id: tenant_id.to_string(), payload_bytes: record.key.len() + record.value.len(), sequence_id: nonce });
        let _ = self.scheduler.schedule_next();
        let fields = HashMap::from([("key".to_string(), record.key.clone()), ("value".to_string(), record.value.clone())]);
        let event_id = format!("{tenant_id}:{}:{}", record.offset.partition, record.offset.offset);
        if !self.firewall.evaluate(&event_id, &fields, ts_ms) { self.quarantined_records += 1; self.audit.append(user, "DQ_QUARANTINE", tenant_id, &event_id, ts_ms); return Err(StreamError::Schema(format!("Falha DQ: {event_id}"))); }
        let before_redacted = self.pii_masker.redacted_records;
        let masked_record = self.pii_masker.on_record(record)?.ok_or_else(|| StreamError::Execution("PII descartado".into()))?;
        let pii_redacted = self.pii_masker.redacted_records > before_redacted;
        let t_ctx = TenantContext::new(tenant_id, "stream-platform", 1);
        let envelope = self.kms.encrypt_with_tenant(&t_ctx, masked_record.value.as_bytes()).map_err(|e| StreamError::Execution(e.to_string()))?;
        let rls_predicate = self.rbac.generate_row_level_predicate("orders", user, &ctx).unwrap_or_else(|| format!("tenant_id = '{tenant_id}'"));
        let authorized_columns = self.rbac.filter_authorized_columns("orders", user, candidate_columns);
        self.accepted_records += 1;
        self.audit.append(user, "INGEST_GOVERNED", tenant_id, format!("key={} dek_v={}", masked_record.key, envelope.key_version), ts_ms);
        Ok(GovernedRecordOutcome { record: masked_record, encrypted_envelope: envelope, rls_predicate, authorized_columns, pii_redacted, audit_merkle_root: format!("{:016x}", self.audit.compute_merkle_root()) })
    }
    pub fn invoice_for_tenant(&mut self, tenant_id: &str) -> Option<TenantInvoiceUnits> { self.quotas.compute_invoice_units(tenant_id) }
    pub fn verify_audit_chain(&self) -> bool { self.audit.verify_chain() }
    pub fn merkle_root_hex(&self) -> String { format!("{:016x}", self.audit.compute_merkle_root()) }
    pub fn known_roles(&self) -> HashSet<Role> { HashSet::from([Role::Viewer, Role::Analyst, Role::StreamOperator, Role::SecurityOfficer, Role::Admin]) }
}
