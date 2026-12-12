//! Segurança Zero-Trust, multi-tenancy, governança e criptografia: RBAC/ACL, mascaramento PII e GDPR, criptografia de envelope, governador de cotas, firewall de qualidade de dados e ledger de auditoria imutável.

pub mod audit_ledger;
pub mod data_quality;
pub mod envelope_crypto;
pub mod pii_masker;
pub mod quota_governor;
pub mod rbac_acl;
