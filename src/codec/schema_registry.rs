//! Schema Registry implementation with schema evolution and compatibility checks.
//!
//! Provides schema registration, versioning, FNV-1a 64-bit fingerprinting,
//! and compatibility validation across various evolution modes:
//! - Backward / BackwardTransitive
//! - Forward / ForwardTransitive
//! - Full / FullTransitive
//! - None

use crate::error::StreamError;
use std::collections::HashMap;

/// Supported primitive and core field types in the schema registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FieldType {
    Int64,
    Float64,
    Utf8,
    Bool,
    Bytes,
}

impl FieldType {
    /// Returns true if values of `self` can be safely promoted to `target`
    /// without data loss or type incompatibility.
    ///
    /// Rules:
    /// - Identical types can always promote to themselves (`T -> T`).
    /// - Widening numeric conversion: `Int64 -> Float64` is allowed.
    /// - All other conversions return false.
    pub fn can_promote_to(&self, target: &Self) -> bool {
        if self == target {
            return true;
        }
        matches!((self, target), (FieldType::Int64, FieldType::Float64))
    }
}

impl std::fmt::Display for FieldType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FieldType::Int64 => write!(f, "Int64"),
            FieldType::Float64 => write!(f, "Float64"),
            FieldType::Utf8 => write!(f, "Utf8"),
            FieldType::Bool => write!(f, "Bool"),
            FieldType::Bytes => write!(f, "Bytes"),
        }
    }
}

/// Specification for a single named field in a schema version.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FieldSpec {
    pub name: String,
    pub field_type: FieldType,
    pub nullable: bool,
    pub has_default: bool,
}

impl FieldSpec {
    /// Creates a new required field with no default value.
    pub fn new(name: impl Into<String>, field_type: FieldType) -> Self {
        Self {
            name: name.into(),
            field_type,
            nullable: false,
            has_default: false,
        }
    }

    /// Builder method to set nullability.
    pub fn with_nullable(mut self, nullable: bool) -> Self {
        self.nullable = nullable;
        self
    }

    /// Builder method to set default value availability.
    pub fn with_default(mut self, has_default: bool) -> Self {
        self.has_default = has_default;
        self
    }
}

/// Compatibility checking strategy for schema evolution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum CompatibilityMode {
    None,
    #[default]
    Backward,
    Forward,
    Full,
    BackwardTransitive,
    ForwardTransitive,
    FullTransitive,
}

impl CompatibilityMode {
    /// Returns true if the mode checks compatibility across all historical versions.
    pub fn is_transitive(&self) -> bool {
        matches!(
            self,
            CompatibilityMode::BackwardTransitive
                | CompatibilityMode::ForwardTransitive
                | CompatibilityMode::FullTransitive
        )
    }

    /// Returns true if backward compatibility is required.
    pub fn requires_backward(&self) -> bool {
        matches!(
            self,
            CompatibilityMode::Backward
                | CompatibilityMode::Full
                | CompatibilityMode::BackwardTransitive
                | CompatibilityMode::FullTransitive
        )
    }

    /// Returns true if forward compatibility is required.
    pub fn requires_forward(&self) -> bool {
        matches!(
            self,
            CompatibilityMode::Forward
                | CompatibilityMode::Full
                | CompatibilityMode::ForwardTransitive
                | CompatibilityMode::FullTransitive
        )
    }
}

/// A specific registered version of a schema for a subject.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaVersion {
    pub version: u32,
    pub fields: Vec<FieldSpec>,
    pub fingerprint_fnv64: u64,
}

impl SchemaVersion {
    /// Constructs a new schema version and computes its 64-bit FNV-1a fingerprint.
    pub fn new(version: u32, fields: Vec<FieldSpec>) -> Self {
        let fingerprint_fnv64 = compute_fnv64(&fields);
        Self {
            version,
            fields,
            fingerprint_fnv64,
        }
    }

    /// Find a field by name within this schema version.
    pub fn field(&self, name: &str) -> Option<&FieldSpec> {
        self.fields.iter().find(|f| f.name == name)
    }
}

/// Computes a canonical FNV-1a 64-bit fingerprint over an ordered sequence of fields.
pub fn compute_fnv64(fields: &[FieldSpec]) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf29ce484222325;
    const FNV_PRIME: u64 = 0x100000001b3;

    let mut hash = FNV_OFFSET;
    for field in fields {
        for &byte in field.name.as_bytes() {
            hash ^= byte as u64;
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        hash ^= b':' as u64;
        hash = hash.wrapping_mul(FNV_PRIME);

        let type_tag: u8 = match field.field_type {
            FieldType::Int64 => 1,
            FieldType::Float64 => 2,
            FieldType::Utf8 => 3,
            FieldType::Bool => 4,
            FieldType::Bytes => 5,
        };
        hash ^= type_tag as u64;
        hash = hash.wrapping_mul(FNV_PRIME);

        let flags: u8 =
            (if field.nullable { 1 } else { 0 }) | (if field.has_default { 2 } else { 0 });
        hash ^= flags as u64;
        hash = hash.wrapping_mul(FNV_PRIME);

        hash ^= b';' as u64;
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

/// Thread-safe in-memory schema registry.
#[derive(Debug, Clone)]
pub struct SchemaRegistry {
    mode: CompatibilityMode,
    subjects: HashMap<String, Vec<SchemaVersion>>,
}

impl SchemaRegistry {
    /// Creates a new schema registry with the specified compatibility mode.
    pub fn new(mode: CompatibilityMode) -> Self {
        Self {
            mode,
            subjects: HashMap::new(),
        }
    }

    /// Returns the current compatibility mode of the registry.
    pub fn mode(&self) -> CompatibilityMode {
        self.mode
    }

    /// Updates the compatibility mode for subsequent registrations.
    pub fn set_mode(&mut self, mode: CompatibilityMode) {
        self.mode = mode;
    }

    /// Registers a schema under the given subject.
    ///
    /// Validates field uniqueness, idempotency, and compatibility against existing versions.
    /// If an identical schema (same fields and fingerprint) is already registered,
    /// returns the existing version ID without creating a new version.
    pub fn register(&mut self, subject: &str, fields: Vec<FieldSpec>) -> Result<u32, StreamError> {
        if subject.trim().is_empty() {
            return Err(StreamError::Schema(
                "Subject name cannot be empty".to_string(),
            ));
        }

        // Validate uniqueness of field names within the new schema
        let mut seen = std::collections::HashSet::new();
        for field in &fields {
            if !seen.insert(&field.name) {
                return Err(StreamError::Schema(format!(
                    "Duplicate field name '{}' in schema for subject '{}'",
                    field.name, subject
                )));
            }
        }

        let new_fp = compute_fnv64(&fields);

        if let Some(versions) = self.subjects.get(subject) {
            if let Some(existing) = versions
                .iter()
                .find(|v| v.fingerprint_fnv64 == new_fp && v.fields == fields)
            {
                return Ok(existing.version);
            }
            if !versions.is_empty() {
                if self.mode.is_transitive() {
                    for old_ver in versions.iter() {
                        self.check_compatibility(&old_ver.fields, &fields)?;
                    }
                } else if self.mode != CompatibilityMode::None {
                    if let Some(latest_ver) = versions.last() {
                        self.check_compatibility(&latest_ver.fields, &fields)?;
                    }
                }
            }
        }

        let versions = self.subjects.entry(subject.to_string()).or_default();
        let next_version = (versions.len() + 1) as u32;
        let schema_ver = SchemaVersion {
            version: next_version,
            fields,
            fingerprint_fnv64: new_fp,
        };
        versions.push(schema_ver);

        Ok(next_version)
    }

    /// Returns the latest schema version for the subject, if registered.
    pub fn latest(&self, subject: &str) -> Option<&SchemaVersion> {
        self.subjects.get(subject).and_then(|v| v.last())
    }

    /// Retrieves a specific schema version by subject and version number.
    pub fn get_version(&self, subject: &str, version: u32) -> Option<&SchemaVersion> {
        self.subjects
            .get(subject)
            .and_then(|v| v.iter().find(|s| s.version == version))
    }

    /// Retrieves all registered versions for a subject in ascending order.
    pub fn all_versions(&self, subject: &str) -> Option<&[SchemaVersion]> {
        self.subjects.get(subject).map(|v| v.as_slice())
    }

    /// Validates compatibility between an old schema definition and a new schema definition
    /// according to the registry's configured compatibility mode.
    pub fn check_compatibility(
        &self,
        old_fields: &[FieldSpec],
        new_fields: &[FieldSpec],
    ) -> Result<(), StreamError> {
        match self.mode {
            CompatibilityMode::None => Ok(()),
            CompatibilityMode::Backward | CompatibilityMode::BackwardTransitive => {
                Self::check_backward_compatibility(old_fields, new_fields)
            }
            CompatibilityMode::Forward | CompatibilityMode::ForwardTransitive => {
                Self::check_forward_compatibility(old_fields, new_fields)
            }
            CompatibilityMode::Full | CompatibilityMode::FullTransitive => {
                Self::check_backward_compatibility(old_fields, new_fields)?;
                Self::check_forward_compatibility(old_fields, new_fields)
            }
        }
    }

    /// Backward compatibility check:
    /// Consumers with the NEW schema can read data serialized with the OLD schema.
    ///
    /// Requirements:
    /// 1. Added fields in `new_fields` MUST have a default value or be nullable.
    /// 2. For fields present in both, `old.field_type.can_promote_to(&new.field_type)` must hold.
    /// 3. If an old field was nullable, the new field must remain nullable (or have a default).
    fn check_backward_compatibility(
        old_fields: &[FieldSpec],
        new_fields: &[FieldSpec],
    ) -> Result<(), StreamError> {
        let old_map: HashMap<&str, &FieldSpec> =
            old_fields.iter().map(|f| (f.name.as_str(), f)).collect();

        for new_field in new_fields {
            match old_map.get(new_field.name.as_str()) {
                Some(old_field) => {
                    if !old_field.field_type.can_promote_to(&new_field.field_type) {
                        return Err(StreamError::Schema(format!(
                            "Backward incompatibility: field '{}' type '{}' cannot be promoted to '{}'",
                            new_field.name, old_field.field_type, new_field.field_type
                        )));
                    }
                    if old_field.nullable && !new_field.nullable && !new_field.has_default {
                        return Err(StreamError::Schema(format!(
                            "Backward incompatibility: field '{}' was nullable in old schema but is required without default in new schema",
                            new_field.name
                        )));
                    }
                }
                None => {
                    // Added field: must have default or be nullable
                    if !new_field.nullable && !new_field.has_default {
                        return Err(StreamError::Schema(format!(
                            "Backward incompatibility: added field '{}' must be nullable or have a default value",
                            new_field.name
                        )));
                    }
                }
            }
        }

        Ok(())
    }

    /// Forward compatibility check:
    /// Consumers with the OLD schema can read data serialized with the NEW schema.
    ///
    /// Requirements:
    /// 1. Fields deleted in `new_fields` MUST have had a default value or been nullable in `old_fields`.
    /// 2. For fields present in both, `new.field_type.can_promote_to(&old.field_type)` must hold.
    /// 3. If a new field is nullable, the old field must have been nullable or have a default.
    fn check_forward_compatibility(
        old_fields: &[FieldSpec],
        new_fields: &[FieldSpec],
    ) -> Result<(), StreamError> {
        let new_map: HashMap<&str, &FieldSpec> =
            new_fields.iter().map(|f| (f.name.as_str(), f)).collect();

        for old_field in old_fields {
            match new_map.get(old_field.name.as_str()) {
                Some(new_field) => {
                    if !new_field.field_type.can_promote_to(&old_field.field_type) {
                        return Err(StreamError::Schema(format!(
                            "Forward incompatibility: field '{}' type '{}' in new schema cannot be read as '{}'",
                            old_field.name, new_field.field_type, old_field.field_type
                        )));
                    }
                    if new_field.nullable && !old_field.nullable && !old_field.has_default {
                        return Err(StreamError::Schema(format!(
                            "Forward incompatibility: field '{}' is nullable in new schema but was required without default in old schema",
                            old_field.name
                        )));
                    }
                }
                None => {
                    // Removed field: old consumer expects it, so old field must have had default or been nullable
                    if !old_field.nullable && !old_field.has_default {
                        return Err(StreamError::Schema(format!(
                            "Forward incompatibility: removed field '{}' was required without default in old schema",
                            old_field.name
                        )));
                    }
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_field_type_promotion() {
        assert!(FieldType::Int64.can_promote_to(&FieldType::Int64));
        assert!(FieldType::Int64.can_promote_to(&FieldType::Float64));
        assert!(!FieldType::Float64.can_promote_to(&FieldType::Int64));
        assert!(FieldType::Utf8.can_promote_to(&FieldType::Utf8));
        assert!(!FieldType::Utf8.can_promote_to(&FieldType::Int64));
        assert!(FieldType::Bool.can_promote_to(&FieldType::Bool));
        assert!(FieldType::Bytes.can_promote_to(&FieldType::Bytes));
        assert!(!FieldType::Bytes.can_promote_to(&FieldType::Utf8));
    }

    #[test]
    fn test_fnv64_fingerprint_deterministic() {
        let fields1 = vec![
            FieldSpec::new("id", FieldType::Int64),
            FieldSpec::new("name", FieldType::Utf8).with_nullable(true),
        ];
        let fields2 = vec![
            FieldSpec::new("id", FieldType::Int64),
            FieldSpec::new("name", FieldType::Utf8).with_nullable(true),
        ];
        let fields3 = vec![
            FieldSpec::new("id", FieldType::Int64),
            FieldSpec::new("name", FieldType::Utf8).with_nullable(false),
        ];

        let fp1 = compute_fnv64(&fields1);
        let fp2 = compute_fnv64(&fields2);
        let fp3 = compute_fnv64(&fields3);

        assert_eq!(fp1, fp2);
        assert_ne!(fp1, fp3);
    }

    #[test]
    fn test_register_first_version() {
        let mut registry = SchemaRegistry::new(CompatibilityMode::Backward);
        let fields = vec![
            FieldSpec::new("user_id", FieldType::Int64),
            FieldSpec::new("username", FieldType::Utf8),
        ];

        let ver = registry.register("users", fields.clone()).unwrap();
        assert_eq!(ver, 1);

        let latest = registry.latest("users").expect("latest version present");
        assert_eq!(latest.version, 1);
        assert_eq!(latest.fields, fields);
        assert_eq!(latest.fingerprint_fnv64, compute_fnv64(&fields));
    }

    #[test]
    fn test_register_idempotent() {
        let mut registry = SchemaRegistry::new(CompatibilityMode::Backward);
        let fields = vec![FieldSpec::new("sensor_id", FieldType::Utf8)];

        let v1 = registry.register("sensors", fields.clone()).unwrap();
        let v2 = registry.register("sensors", fields).unwrap();

        assert_eq!(v1, 1);
        assert_eq!(v2, 1);
        assert_eq!(registry.all_versions("sensors").unwrap().len(), 1);
    }

    #[test]
    fn test_backward_compatible_add_optional_field() {
        let mut registry = SchemaRegistry::new(CompatibilityMode::Backward);
        let v1_fields = vec![FieldSpec::new("id", FieldType::Int64)];
        registry.register("orders", v1_fields).unwrap();

        let v2_fields = vec![
            FieldSpec::new("id", FieldType::Int64),
            FieldSpec::new("notes", FieldType::Utf8).with_nullable(true),
            FieldSpec::new("priority", FieldType::Int64).with_default(true),
        ];

        let v2 = registry.register("orders", v2_fields).unwrap();
        assert_eq!(v2, 2);
    }

    #[test]
    fn test_backward_incompatible_add_required_field() {
        let mut registry = SchemaRegistry::new(CompatibilityMode::Backward);
        let v1_fields = vec![FieldSpec::new("id", FieldType::Int64)];
        registry.register("orders", v1_fields).unwrap();

        let v2_fields = vec![
            FieldSpec::new("id", FieldType::Int64),
            FieldSpec::new("required_field", FieldType::Utf8), // nullable=false, has_default=false
        ];

        let result = registry.register("orders", v2_fields);
        assert!(result.is_err());
    }

    #[test]
    fn test_backward_compatible_promote_int_to_float() {
        let mut registry = SchemaRegistry::new(CompatibilityMode::Backward);
        let v1_fields = vec![FieldSpec::new("score", FieldType::Int64)];
        registry.register("metrics", v1_fields).unwrap();

        let v2_fields = vec![FieldSpec::new("score", FieldType::Float64)];
        let v2 = registry.register("metrics", v2_fields).unwrap();
        assert_eq!(v2, 2);
    }

    #[test]
    fn test_backward_incompatible_demote_float_to_int() {
        let mut registry = SchemaRegistry::new(CompatibilityMode::Backward);
        let v1_fields = vec![FieldSpec::new("score", FieldType::Float64)];
        registry.register("metrics", v1_fields).unwrap();

        let v2_fields = vec![FieldSpec::new("score", FieldType::Int64)];
        assert!(registry.register("metrics", v2_fields).is_err());
    }

    #[test]
    fn test_forward_compatibility() {
        let mut registry = SchemaRegistry::new(CompatibilityMode::Forward);
        let v1_fields = vec![
            FieldSpec::new("id", FieldType::Int64),
            FieldSpec::new("optional_desc", FieldType::Utf8).with_nullable(true),
            FieldSpec::new("mandatory", FieldType::Bool),
        ];
        registry.register("items", v1_fields).unwrap();

        // Removing an optional field is forward compatible
        let v2_fields = vec![
            FieldSpec::new("id", FieldType::Int64),
            FieldSpec::new("mandatory", FieldType::Bool),
        ];
        assert_eq!(registry.register("items", v2_fields).unwrap(), 2);

        // Removing a mandatory field without default is forward incompatible
        let v3_fields = vec![FieldSpec::new("id", FieldType::Int64)];
        assert!(registry.register("items", v3_fields).is_err());
    }

    #[test]
    fn test_full_compatibility() {
        let mut registry = SchemaRegistry::new(CompatibilityMode::Full);
        let v1_fields = vec![
            FieldSpec::new("id", FieldType::Int64),
            FieldSpec::new("name", FieldType::Utf8),
        ];
        registry.register("profiles", v1_fields).unwrap();

        // In Full mode, added fields must be optional (backward), deleted fields must be optional (forward)
        let v2_fields = vec![
            FieldSpec::new("id", FieldType::Int64),
            FieldSpec::new("name", FieldType::Utf8),
            FieldSpec::new("bio", FieldType::Utf8).with_nullable(true),
        ];
        assert_eq!(registry.register("profiles", v2_fields).unwrap(), 2);

        // Attempting to delete required field "name" fails forward check
        let v3_fields = vec![
            FieldSpec::new("id", FieldType::Int64),
            FieldSpec::new("bio", FieldType::Utf8).with_nullable(true),
        ];
        assert!(registry.register("profiles", v3_fields).is_err());
    }

    #[test]
    fn test_transitive_compatibility() {
        let mut registry = SchemaRegistry::new(CompatibilityMode::BackwardTransitive);
        let v1 = vec![FieldSpec::new("id", FieldType::Int64)];
        let v2 = vec![
            FieldSpec::new("id", FieldType::Int64),
            FieldSpec::new("tag", FieldType::Utf8).with_nullable(true),
        ];
        let v3_incompatible_with_v1 = vec![
            FieldSpec::new("id", FieldType::Int64),
            FieldSpec::new("tag", FieldType::Utf8).with_nullable(true),
            FieldSpec::new("extra_req", FieldType::Bytes), // required, missing in v1 and v2
        ];

        assert_eq!(registry.register("trans", v1).unwrap(), 1);
        assert_eq!(registry.register("trans", v2).unwrap(), 2);
        assert!(registry.register("trans", v3_incompatible_with_v1).is_err());
    }

    #[test]
    fn test_lookup_and_all_versions() {
        let mut registry = SchemaRegistry::new(CompatibilityMode::None);
        let f1 = vec![FieldSpec::new("a", FieldType::Bool)];
        let f2 = vec![FieldSpec::new("b", FieldType::Int64)];

        registry.register("test_sub", f1.clone()).unwrap();
        registry.register("test_sub", f2.clone()).unwrap();

        assert_eq!(registry.get_version("test_sub", 1).unwrap().fields, f1);
        assert_eq!(registry.get_version("test_sub", 2).unwrap().fields, f2);
        assert!(registry.get_version("test_sub", 3).is_none());
        assert!(registry.get_version("unknown", 1).is_none());

        let all = registry.all_versions("test_sub").unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].version, 1);
        assert_eq!(all[1].version, 2);
    }
}
