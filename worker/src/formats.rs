//! Message format registry, detection, validation, and conversion for
//! `gnode-cms-worker`.
//!
//! Pure in-process compute (zero ValKey round-trips for `detect_format`,
//! `convert_format`, `register_format`, and `list_formats`), backed by
//! `jsonschema`, `semver`, `regex`, and `serde_json`.
//!
//! Ships with gNode's 3 built-in wire formats:
//! - `standard_json` v1.0.0
//! - `compact_json` v1.0.0
//! - `resp3` v1.0.0

use std::collections::HashMap;

use jsonschema::JSONSchema;
use regex::Regex;
use semver::Version;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum FormatError {
    #[error("Invalid format definition: {0}")]
    InvalidDefinition(String),

    #[error("Invalid version '{0}': {1}")]
    InvalidVersion(String, String),

    #[error("Invalid schema: {0}")]
    InvalidSchema(String),

    #[error("Invalid detection pattern: {0}")]
    InvalidPattern(String),

    #[error("Format not found: {0}")]
    NotFound(String),

    #[error("Schema validation failed: {0}")]
    ValidationFailed(String),

    #[error("Conversion error: {0}")]
    Conversion(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DetectionPattern {
    pub pattern_type: String,
    pub pattern: String,
    #[serde(default = "default_confidence")]
    pub confidence: f64,
}

fn default_confidence() -> f64 {
    0.5
}

struct CompiledPattern {
    def: DetectionPattern,
    regex: Option<Regex>,
}

impl CompiledPattern {
    fn compile(def: DetectionPattern) -> Result<Self, FormatError> {
        let regex = if def.pattern_type.eq_ignore_ascii_case("regex") {
            let re = Regex::new(&def.pattern)
                .map_err(|e| FormatError::InvalidPattern(format!("{}: {}", def.pattern, e)))?;
            Some(re)
        } else {
            None
        };
        Ok(Self { def, regex })
    }

    fn matches(&self, input: &str) -> bool {
        match self.def.pattern_type.to_ascii_lowercase().as_str() {
            "prefix" => input.starts_with(&self.def.pattern),
            "suffix" => input.ends_with(&self.def.pattern),
            "contains" => input.contains(&self.def.pattern),
            "regex" => self
                .regex
                .as_ref()
                .map(|r| r.is_match(input))
                .unwrap_or(false),
            _ => false,
        }
    }
}

struct RegisteredFormat {
    name: String,
    version_str: String,
    version: Version,
    description: String,
    content_type: String,
    binary: bool,
    /// Wire field name -> canonical field name
    field_mapping: HashMap<String, String>,
    /// Canonical field name -> wire field name
    reverse_mapping: HashMap<String, String>,
    defaults: Map<String, Value>,
    patterns: Vec<CompiledPattern>,
    schema_raw: Option<Value>,
    schema_compiled: Option<JSONSchema>,
    is_builtin: bool,
}

impl RegisteredFormat {
    fn score(&self, message: &str) -> Option<f64> {
        let mut best: Option<f64> = None;
        for pat in &self.patterns {
            if pat.matches(message) {
                let c = pat.def.confidence.clamp(0.0, 1.0);
                best = Some(match best {
                    Some(prev) => prev.max(c),
                    None => c,
                });
            }
        }
        best
    }

    fn to_list_value(&self) -> Value {
        let mut map = Map::new();
        map.insert("name".to_string(), Value::String(self.name.clone()));
        map.insert(
            "version".to_string(),
            Value::String(self.version_str.clone()),
        );
        map.insert(
            "description".to_string(),
            Value::String(self.description.clone()),
        );
        map.insert(
            "content_type".to_string(),
            Value::String(self.content_type.clone()),
        );
        map.insert("binary".to_string(), Value::Bool(self.binary));

        if let Some(schema) = &self.schema_raw {
            map.insert("schema".to_string(), schema.clone());
        }
        if !self.patterns.is_empty() {
            let pats: Vec<Value> = self
                .patterns
                .iter()
                .map(|p| {
                    json!({
                        "pattern_type": p.def.pattern_type,
                        "pattern": p.def.pattern,
                        "confidence": p.def.confidence,
                    })
                })
                .collect();
            map.insert("detection_patterns".to_string(), Value::Array(pats));
        }
        Value::Object(map)
    }
}

/// In-memory format registry, auto-detector, validator, and converter.
pub struct FormatEngine {
    formats: HashMap<String, HashMap<String, RegisteredFormat>>,
}

impl Default for FormatEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl FormatEngine {
    pub fn new() -> Self {
        let mut engine = Self {
            formats: HashMap::new(),
        };
        engine.register_builtins();
        engine
    }

    fn register_builtins(&mut self) {
        let standard_json = json!({
            "format_name": "standard_json",
            "version": "1.0.0",
            "description": "Standard JSON format for gNode commands",
            "content_type": "application/json",
            "binary": false,
            "detection_patterns": [
                { "pattern_type": "prefix", "pattern": "{", "confidence": 0.7 },
                { "pattern_type": "regex", "pattern": "^\\s*\\{", "confidence": 0.8 }
            ],
            "field_mapping": {
                "id": "id",
                "command": "command",
                "parameters": "parameters",
                "site_id": "site_id",
                "node_id": "node_id",
                "timestamp": "timestamp",
                "batch_id": "batch_id",
                "sequence": "sequence"
            },
            "schema": {
                "type": "object",
                "properties": {
                    "id": { "type": "string" },
                    "command": { "type": "string" },
                    "parameters": { "type": "object" },
                    "site_id": { "type": "string" },
                    "node_id": { "type": "string" },
                    "timestamp": { "type": "number" },
                    "batch_id": { "type": "string" },
                    "sequence": { "type": "integer" }
                }
            }
        });

        let compact_json = json!({
            "format_name": "compact_json",
            "version": "1.0.0",
            "description": "Compact JSON format for bandwidth-constrained environments",
            "content_type": "application/json",
            "binary": false,
            "detection_patterns": [
                { "pattern_type": "regex", "pattern": "^\\s*\\{\\s*\"i\":", "confidence": 0.9 }
            ],
            "field_mapping": {
                "i": "id",
                "c": "command",
                "p": "parameters",
                "s": "site_id",
                "n": "node_id",
                "t": { "target": "timestamp", "transform": "timestamp_s" },
                "b": "batch_id",
                "q": "sequence"
            },
            "defaults": {
                "timestamp": 0.0
            }
        });

        let resp3 = json!({
            "format_name": "resp3",
            "version": "1.0.0",
            "description": "RESP3 protocol format for gNode commands",
            "content_type": "application/resp3",
            "binary": false,
            "detection_patterns": [
                { "pattern_type": "prefix", "pattern": "*", "confidence": 0.9 },
                { "pattern_type": "prefix", "pattern": "+", "confidence": 0.7 },
                { "pattern_type": "prefix", "pattern": ":", "confidence": 0.7 },
                { "pattern_type": "prefix", "pattern": "$", "confidence": 0.7 }
            ],
            "field_mapping": {
                "i": "id",
                "c": "command",
                "p": "parameters",
                "ss": "site_id",
                "sn": "node_id",
                "ts": { "target": "timestamp", "transform": "timestamp_ms" },
                "bi": "batch_id",
                "sq": "sequence"
            }
        });

        for def in [&standard_json, &compact_json, &resp3] {
            let _ = self.register_internal(def, true);
        }
    }

    /// Register a custom format definition (accepts either `format_name` or `name`,
    /// and either `detection_patterns` or `patterns`).
    pub fn register(&mut self, definition: &Value) -> Result<String, FormatError> {
        self.register_internal(definition, false)
    }

    fn register_internal(
        &mut self,
        definition: &Value,
        is_builtin: bool,
    ) -> Result<String, FormatError> {
        let obj = definition.as_object().ok_or_else(|| {
            FormatError::InvalidDefinition("format_definition must be a JSON object".to_string())
        })?;

        let name = obj
            .get("format_name")
            .or_else(|| obj.get("name"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                FormatError::InvalidDefinition(
                    "format definition missing 'format_name' (or 'name')".to_string(),
                )
            })?
            .to_string();

        let version_str = obj
            .get("version")
            .and_then(|v| v.as_str())
            .unwrap_or("1.0.0")
            .to_string();
        let version = Version::parse(&version_str)
            .map_err(|e| FormatError::InvalidVersion(version_str.clone(), e.to_string()))?;

        let description = obj
            .get("description")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let content_type = obj
            .get("content_type")
            .and_then(|v| v.as_str())
            .unwrap_or("application/json")
            .to_string();
        let binary = obj.get("binary").and_then(|v| v.as_bool()).unwrap_or(false);

        let mut field_mapping = HashMap::new();
        let mut reverse_mapping = HashMap::new();
        if let Some(fm) = obj.get("field_mapping").and_then(|v| v.as_object()) {
            for (wire_key, val) in fm {
                let target = if let Some(s) = val.as_str() {
                    Some(s.to_string())
                } else {
                    val.get("target")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string())
                };
                if let Some(canonical) = target {
                    reverse_mapping.insert(canonical.clone(), wire_key.clone());
                    field_mapping.insert(wire_key.clone(), canonical);
                }
            }
        }

        let defaults = obj
            .get("defaults")
            .and_then(|v| v.as_object())
            .cloned()
            .unwrap_or_default();

        let raw_patterns = obj
            .get("detection_patterns")
            .or_else(|| obj.get("patterns"))
            .and_then(|v| v.as_array());
        let mut patterns = Vec::new();
        if let Some(arr) = raw_patterns {
            for item in arr {
                let pat: DetectionPattern = serde_json::from_value(item.clone())
                    .map_err(|e| FormatError::InvalidPattern(e.to_string()))?;
                patterns.push(CompiledPattern::compile(pat)?);
            }
        }

        let schema_raw = obj.get("schema").cloned();
        let schema_compiled = match &schema_raw {
            Some(schema_val) => {
                let compiled = JSONSchema::compile(schema_val)
                    .map_err(|e| FormatError::InvalidSchema(e.to_string()))?;
                Some(compiled)
            }
            None => None,
        };

        let entry = RegisteredFormat {
            name: name.clone(),
            version_str: version_str.clone(),
            version,
            description,
            content_type,
            binary,
            field_mapping,
            reverse_mapping,
            defaults,
            patterns,
            schema_raw,
            schema_compiled,
            is_builtin,
        };

        self.formats
            .entry(name.clone())
            .or_default()
            .insert(version_str, entry);

        Ok(name)
    }

    /// List all registered formats in deterministic `(name, version)` order.
    pub fn list_formats(&self) -> Value {
        let mut items: Vec<(&String, &Version, Value)> = Vec::new();
        for versions in self.formats.values() {
            for fmt in versions.values() {
                items.push((&fmt.name, &fmt.version, fmt.to_list_value()));
            }
        }
        items.sort_by(|a, b| a.0.cmp(b.0).then_with(|| a.1.cmp(b.1)));
        Value::Array(items.into_iter().map(|(_, _, v)| v).collect())
    }

    /// Detect the highest-confidence format matching `message`.
    pub fn detect(&self, message: &str) -> Option<(String, String, f64)> {
        let mut best: Option<(String, String, Version, f64)> = None;
        for versions in self.formats.values() {
            for fmt in versions.values() {
                if let Some(conf) = fmt.score(message) {
                    let replace = match &best {
                        None => true,
                        Some((b_name, _, b_ver, b_conf)) => {
                            conf > *b_conf
                                || ((conf - *b_conf).abs() < f64::EPSILON
                                    && (&fmt.version > b_ver
                                        || (&fmt.version == b_ver && fmt.name < *b_name)))
                        }
                    };
                    if replace {
                        best = Some((
                            fmt.name.clone(),
                            fmt.version_str.clone(),
                            fmt.version.clone(),
                            conf,
                        ));
                    }
                }
            }
        }
        best.map(|(n, v, _, c)| (n, v, c))
    }

    fn resolve(&self, name: &str, version: Option<&str>) -> Result<&RegisteredFormat, FormatError> {
        let versions = self
            .formats
            .get(name)
            .ok_or_else(|| FormatError::NotFound(name.to_string()))?;

        if let Some(v) = version.filter(|s| !s.is_empty()) {
            return versions
                .get(v)
                .ok_or_else(|| FormatError::NotFound(format!("{}@{}", name, v)));
        }

        versions
            .values()
            .max_by(|a, b| a.version.cmp(&b.version))
            .ok_or_else(|| FormatError::NotFound(name.to_string()))
    }

    /// Convert a message between two registered formats via canonical field mapping.
    pub fn convert(
        &self,
        source_format: &str,
        source_version: Option<&str>,
        target_format: &str,
        target_version: Option<&str>,
        message: &str,
    ) -> Result<Value, FormatError> {
        let src = self.resolve(source_format, source_version)?;
        let dst = self.resolve(target_format, target_version)?;

        let parsed: Value = serde_json::from_str(message)
            .map_err(|e| FormatError::Conversion(format!("source JSON parse error: {}", e)))?;

        // Validate against custom format schema if declared.
        if !src.is_builtin {
            if let Some(schema) = &src.schema_compiled {
                if let Err(errors) = schema.validate(&parsed) {
                    let msgs: Vec<String> = errors.map(|e| e.to_string()).collect();
                    return Err(FormatError::ValidationFailed(msgs.join("; ")));
                }
            }
        }

        // Forward-map source wire fields -> canonical fields.
        let mut canonical = Map::new();
        if let Some(obj) = parsed.as_object() {
            for (k, v) in obj {
                let canonical_key = src
                    .field_mapping
                    .get(k)
                    .cloned()
                    .unwrap_or_else(|| k.clone());
                canonical.insert(canonical_key, v.clone());
            }
        } else {
            return Ok(parsed);
        }

        for (def_k, def_v) in &src.defaults {
            canonical
                .entry(def_k.clone())
                .or_insert_with(|| def_v.clone());
        }

        // Reverse-map canonical fields -> target wire fields.
        let mut target_obj = Map::new();
        for (canon_k, v) in canonical {
            let wire_key = dst
                .reverse_mapping
                .get(&canon_k)
                .cloned()
                .unwrap_or(canon_k);
            target_obj.insert(wire_key, v);
        }

        let out_val = Value::Object(target_obj);
        if !dst.is_builtin {
            if let Some(schema) = &dst.schema_compiled {
                if let Err(errors) = schema.validate(&out_val) {
                    let msgs: Vec<String> = errors.map(|e| e.to_string()).collect();
                    return Err(FormatError::ValidationFailed(msgs.join("; ")));
                }
            }
        }

        if dst.content_type == "application/resp3" {
            return Ok(Value::String(encode_resp3_object(&out_val)));
        }

        Ok(out_val)
    }
}

fn encode_resp3_object(val: &Value) -> String {
    let Some(map) = val.as_object() else {
        let s = val.to_string();
        return format!("${}\r\n{}\r\n", s.len(), s);
    };
    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort();
    let mut out = format!("%{}\r\n", keys.len());
    for k in keys {
        let v = &map[k];
        let v_str = match v {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        out.push_str(&format!("${}\r\n{}\r\n", k.len(), k));
        out.push_str(&format!("${}\r\n{}\r\n", v_str.len(), v_str));
    }
    out
}
