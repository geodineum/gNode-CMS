//! Hardened Tera template engine for `gnode-cms-worker`.
//!
//! Enforces the exact security invariants of gNode's `template_renderer.rs`:
//! 1. `get_env` builtin is overridden and unconditionally rejected.
//! 2. `range()` builtin is overridden and capped at `MAX_RANGE_STEPS` (10,000).
//! 3. Auto-escaping is enabled for `.html`, `.htm`, and `.xml` (`render_string`
//!    uses `__temp__.html` so HTML auto-escaping is always active).
//! 4. Tenant-scoped template keys `<site>__<id>` with literal-only
//!    `{% include|extends|import '...' %}` rewriting — dynamic/list includes
//!    are rejected so tenants can never read another tenant's templates.
//! 5. Static DoS guards: 256 KiB template cap, 1 MiB variables cap, 4 MiB output
//!    cap, max `{% for %}` nesting depth 2, max delimiter nesting 32, and
//!    direct/mutual recursive Tera macro cycle detection.
//! 6. Include DAG cycle detection at template registration time.

use std::collections::{HashMap, HashSet};

use once_cell::sync::Lazy;
use regex::Regex;
use serde_json::Value;
use tera::{Context, Tera};
use thiserror::Error;

/// Maximum template source size (256 KiB).
pub const MAX_TEMPLATE_BYTES: usize = 256 * 1024;
/// Maximum serialized variables payload size (1 MiB).
pub const MAX_VARS_BYTES: usize = 1024 * 1024;
/// Maximum rendered output size (4 MiB).
pub const MAX_RENDER_OUTPUT_BYTES: usize = 4 * 1024 * 1024;
/// Maximum steps permitted in Tera's `range()` helper per call.
pub const MAX_RANGE_STEPS: i64 = 10_000;
/// Maximum nested `{% for %}` loop depth permitted in tenant templates.
pub const MAX_FOR_LOOP_DEPTH: usize = 2;
/// Maximum expression delimiter nesting depth (`(`, `[`).
pub const MAX_EXPR_NESTING_DEPTH: usize = 32;
/// Tenant namespace separator (`<site>__<id>`).
pub const TEMPLATE_KEY_SEP: &str = "__";

static FOR_TAG_RE: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"\{%[-+]?\s*(for|endfor)\b").unwrap());
static MACRO_TAG_RE: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"\{%[-+]?\s*(?:(macro)\s+([A-Za-z_][A-Za-z0-9_]*)\b|(endmacro)\b)").unwrap()
});
static MACRO_CALL_RE: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"::\s*([A-Za-z_][A-Za-z0-9_]*)\s*\(").unwrap());
static INCLUDE_RE: Lazy<Regex> =
    Lazy::new(|| Regex::new(r#"\{%[-+]?\s*include\s+['"]([^'"]+)['"]\s*[-+]?%\}"#).unwrap());
static REF_RE: Lazy<Regex> =
    Lazy::new(|| Regex::new(r#"\{%[-+]?\s*(?:include|extends|import)\s+['"]([^'"]+)['"]"#).unwrap());
static TAG_NONLITERAL_RE: Lazy<Regex> =
    Lazy::new(|| Regex::new(r"\{%[-+]?\s*(?:include|extends|import)\b\s*(.?)").unwrap());
static NAMED_INCLUDE_RE: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r#"(\{%[-+]?\s*(?:include|extends|import)\s+)(["'])([^"']+)["']"#).unwrap()
});

#[derive(Debug, Error, Clone)]
pub enum TemplateError {
    #[error("Template not found: {0}")]
    NotFound(String),

    #[error("Template syntax error: {0}")]
    SyntaxError(String),

    #[error("Execution limit exceeded: {0}")]
    ExecutionLimit(String),

    #[error("Template compilation failed: {0}")]
    CompilationFailed(String),

    #[error("Validation error: {0}")]
    ValidationError(String),
}

/// Configure a `Tera` instance with tenant-safe builtins and HTML/XML autoescape.
pub fn new_hardened_tera() -> Tera {
    let mut tera = Tera::default();
    harden_tera(&mut tera);
    tera
}

fn harden_tera(tera: &mut Tera) {
    tera.register_function(
        "get_env",
        |_: &HashMap<String, tera::Value>| -> tera::Result<tera::Value> {
            Err(tera::Error::msg("get_env is not available in templates"))
        },
    );
    tera.register_function(
        "range",
        |args: &HashMap<String, tera::Value>| -> tera::Result<tera::Value> {
            let start = args.get("start").and_then(|v| v.as_i64()).unwrap_or(0);
            let end = args
                .get("end")
                .and_then(|v| v.as_i64())
                .ok_or_else(|| tera::Error::msg("range() requires an integer `end` argument"))?;
            let step_by = args.get("step_by").and_then(|v| v.as_i64()).unwrap_or(1);
            if step_by <= 0 {
                return Err(tera::Error::msg("range() `step_by` must be > 0"));
            }
            if end <= start {
                return Ok(tera::Value::Array(Vec::new()));
            }
            let span = end.saturating_sub(start);
            let count = (span - 1) / step_by + 1;
            if count > MAX_RANGE_STEPS {
                return Err(tera::Error::msg(format!(
                    "range() length {} exceeds maximum allowed {}",
                    count, MAX_RANGE_STEPS
                )));
            }
            let mut out = Vec::with_capacity(count as usize);
            let mut cur = start;
            while cur < end {
                out.push(tera::Value::from(cur));
                cur = match cur.checked_add(step_by) {
                    Some(next) => next,
                    None => break,
                };
            }
            Ok(tera::Value::Array(out))
        },
    );
    tera.autoescape_on(vec![".html", ".htm", ".xml"]);
}

fn max_for_loop_depth(template: &str) -> usize {
    let mut depth = 0usize;
    let mut max_depth = 0usize;
    for cap in FOR_TAG_RE.captures_iter(template) {
        if &cap[1] == "for" {
            depth += 1;
            max_depth = max_depth.max(depth);
        } else {
            depth = depth.saturating_sub(1);
        }
    }
    max_depth
}

fn has_recursive_macro(template: &str) -> bool {
    let mut macro_spans: Vec<(String, usize, usize)> = Vec::new();
    let mut current: Option<(String, usize)> = None;

    for cap in MACRO_TAG_RE.captures_iter(template) {
        let m = cap.get(0).unwrap();
        if cap.get(1).is_some() {
            current = Some((cap[2].to_string(), m.end()));
        } else if cap.get(3).is_some() {
            if let Some((name, body_start)) = current.take() {
                macro_spans.push((name, body_start, m.start()));
            }
        }
    }
    if let Some((name, body_start)) = current.take() {
        macro_spans.push((name, body_start, template.len()));
    }
    if macro_spans.is_empty() {
        return false;
    }

    let mut edges: HashMap<&str, Vec<String>> = HashMap::new();
    for (name, start, end) in &macro_spans {
        let body = &template[*start..*end];
        let callees: Vec<String> = MACRO_CALL_RE
            .captures_iter(body)
            .map(|c| c[1].to_string())
            .collect();
        edges.entry(name.as_str()).or_default().extend(callees);
    }

    let mut state: HashMap<&str, u8> = HashMap::new();
    fn dfs<'a>(
        node: &'a str,
        edges: &HashMap<&'a str, Vec<String>>,
        state: &mut HashMap<&'a str, u8>,
    ) -> bool {
        state.insert(node, 1);
        if let Some(callees) = edges.get(node) {
            for callee in callees {
                if let Some((&target, _)) = edges.get_key_value(callee.as_str()) {
                    match state.get(target).copied().unwrap_or(0) {
                        1 => return true,
                        0 => {
                            if dfs(target, edges, state) {
                                return true;
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        state.insert(node, 2);
        false
    }

    for &name in edges.keys() {
        if state.get(name).copied().unwrap_or(0) == 0 && dfs(name, &edges, &mut state) {
            return true;
        }
    }
    false
}

fn max_expr_nesting_depth(template: &str) -> usize {
    let mut depth = 0usize;
    let mut max_depth = 0usize;
    for b in template.bytes() {
        match b {
            b'(' | b'[' => {
                depth += 1;
                max_depth = max_depth.max(depth);
            }
            b')' | b']' => {
                depth = depth.saturating_sub(1);
            }
            _ => {}
        }
    }
    max_depth
}

/// Apply static DoS guards to template content.
pub fn validate_template_safety(content: &str) -> Result<(), TemplateError> {
    if content.len() > MAX_TEMPLATE_BYTES {
        return Err(TemplateError::ExecutionLimit(format!(
            "template size {} exceeds {} byte limit",
            content.len(),
            MAX_TEMPLATE_BYTES
        )));
    }
    let for_depth = max_for_loop_depth(content);
    if for_depth > MAX_FOR_LOOP_DEPTH {
        return Err(TemplateError::ExecutionLimit(format!(
            "template nested loop depth {} exceeds limit {}",
            for_depth, MAX_FOR_LOOP_DEPTH
        )));
    }
    let expr_depth = max_expr_nesting_depth(content);
    if expr_depth > MAX_EXPR_NESTING_DEPTH {
        return Err(TemplateError::ExecutionLimit(format!(
            "template expression nesting depth {} exceeds limit {}",
            expr_depth, MAX_EXPR_NESTING_DEPTH
        )));
    }
    if has_recursive_macro(content) {
        return Err(TemplateError::ExecutionLimit(
            "recursive Tera macro definition is not permitted".to_string(),
        ));
    }
    Ok(())
}

/// Enforce maximum serialized variables payload size.
pub fn validate_variables_size(variables: &Value) -> Result<(), TemplateError> {
    let vars_len = serde_json::to_string(variables).map(|s| s.len()).unwrap_or(0);
    if vars_len > MAX_VARS_BYTES {
        return Err(TemplateError::ExecutionLimit(format!(
            "template variables size {} exceeds {} byte limit",
            vars_len, MAX_VARS_BYTES
        )));
    }
    Ok(())
}

/// Validate a bare template identifier.
pub fn validate_template_id(id: &str) -> Result<(), TemplateError> {
    if id.is_empty() {
        return Err(TemplateError::ValidationError(
            "Template ID cannot be empty".to_string(),
        ));
    }
    if id.contains('/') || id.contains('\\') {
        return Err(TemplateError::ValidationError(
            "Template ID cannot contain path separators".to_string(),
        ));
    }
    if id.contains('\0') {
        return Err(TemplateError::ValidationError(
            "Template ID cannot contain null bytes".to_string(),
        ));
    }
    if id.contains(TEMPLATE_KEY_SEP) {
        return Err(TemplateError::ValidationError(
            "Template ID cannot contain '__' (reserved tenant separator)".to_string(),
        ));
    }
    if id.starts_with("template:") {
        return Err(TemplateError::ValidationError(
            "Template ID cannot start with 'template:' (reserved namespace)".to_string(),
        ));
    }
    Ok(())
}

/// Validate and normalize `site_id` for `<site>__<id>` template scoping.
pub fn normalize_site_id(site_id: &str) -> Result<&str, TemplateError> {
    if site_id.is_empty() {
        return Ok("default");
    }
    if site_id.contains(TEMPLATE_KEY_SEP)
        || site_id.ends_with('_')
        || site_id.contains('|')
        || site_id.contains('/')
        || site_id.contains('\\')
        || site_id.contains('\0')
        || site_id.contains(':')
        || site_id.contains('{')
        || site_id.contains('}')
        || site_id.chars().any(char::is_whitespace)
    {
        return Err(TemplateError::ValidationError(format!(
            "Invalid site_id for template scoping: {:?}",
            site_id
        )));
    }
    Ok(site_id)
}

fn strip_same_site_prefix<'a>(site: &str, id: &'a str) -> &'a str {
    id.strip_prefix(site)
        .and_then(|rest| rest.strip_prefix(TEMPLATE_KEY_SEP))
        .filter(|bare| !bare.is_empty())
        .unwrap_or(id)
}

/// Compute tenant-scoped Tera template key `<site>__<id>`.
pub fn scoped_template_key(site_id: &str, id: &str) -> Result<String, TemplateError> {
    let site = normalize_site_id(site_id)?;
    let bare = strip_same_site_prefix(site, id);
    validate_template_id(bare)?;
    Ok(format!("{}{}{}", site, TEMPLATE_KEY_SEP, bare))
}

/// Return true if any `include`, `extends`, or `import` directive does not begin
/// with a single quoted string literal (blocks list/variable include bypasses).
pub fn names_a_template_otherwise(content: &str) -> bool {
    TAG_NONLITERAL_RE
        .captures_iter(content)
        .any(|c| !matches!(&c[1], "\"" | "'"))
}

/// Rewrite every `{% include|extends|import 'name' %}` directive to resolve
/// exclusively inside `site_id`'s namespace (`<site>__<name>`).
pub fn rewrite_site_includes(site_id: &str, content: &str) -> Result<String, TemplateError> {
    let site = normalize_site_id(site_id)?;
    if names_a_template_otherwise(content) {
        return Err(TemplateError::ValidationError(
            "Templates may only include, extend, or import a single quoted template name"
                .to_string(),
        ));
    }
    for cap in NAMED_INCLUDE_RE.captures_iter(content) {
        validate_template_id(strip_same_site_prefix(site, &cap[3]))?;
    }
    Ok(NAMED_INCLUDE_RE
        .replace_all(content, |c: &regex::Captures| {
            let bare = strip_same_site_prefix(site, &c[3]);
            format!(
                "{}{}{}{}{}{}",
                &c[1], &c[2], site, TEMPLATE_KEY_SEP, bare, &c[2]
            )
        })
        .into_owned())
}

/// Extract unprefixed partial names from `{% include '...' %}` tags.
pub fn extract_includes(content: &str) -> Vec<String> {
    INCLUDE_RE
        .captures_iter(content)
        .filter_map(|cap| cap.get(1).map(|m| m.as_str().to_owned()))
        .collect()
}

/// Extract all referenced template names (`include`, `extends`, `import`).
pub fn extract_template_refs(content: &str) -> Vec<String> {
    REF_RE
        .captures_iter(content)
        .filter_map(|cap| cap.get(1).map(|m| m.as_str().to_owned()))
        .collect()
}

fn template_include_cycle(
    graph: &HashMap<String, Vec<String>>,
    id: &str,
    new_deps: &[String],
) -> bool {
    let mut stack: Vec<&str> = new_deps.iter().map(String::as_str).collect();
    let mut seen: HashSet<&str> = HashSet::new();
    while let Some(node) = stack.pop() {
        if node == id {
            return true;
        }
        if !seen.insert(node) {
            continue;
        }
        if let Some(children) = graph.get(node) {
            stack.extend(children.iter().map(String::as_str));
        }
    }
    false
}

/// Stateful worker-local Tera template engine with per-tenant namespacing and
/// dependency cycle tracking.
pub struct TemplateEngine {
    tera: Tera,
    deps: HashMap<String, Vec<String>>,
}

impl Default for TemplateEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl TemplateEngine {
    pub fn new() -> Self {
        Self {
            tera: new_hardened_tera(),
            deps: HashMap::new(),
        }
    }

    /// Check whether a tenant's template is already loaded in memory.
    pub fn contains(&self, site_id: &str, id: &str) -> Result<bool, TemplateError> {
        let scoped = scoped_template_key(site_id, id)?;
        Ok(self.tera.templates.contains_key(&scoped))
    }

    /// Register a template under `<site_id>__<id>` with literal include rewriting,
    /// cycle rejection, and syntax compilation. Returns `(scoped_key, clean_includes)`.
    pub fn register_for_site(
        &mut self,
        site_id: &str,
        id: &str,
        content: &str,
    ) -> Result<(String, Vec<String>), TemplateError> {
        validate_template_safety(content)?;
        let scoped_id = scoped_template_key(site_id, id)?;
        let rewritten = rewrite_site_includes(site_id, content)?;

        let includes = extract_includes(content);
        let refs = extract_template_refs(content);
        let scoped_deps: Vec<String> = refs
            .iter()
            .map(|r| scoped_template_key(site_id, r))
            .collect::<Result<Vec<_>, _>>()?;

        if template_include_cycle(&self.deps, &scoped_id, &scoped_deps) {
            return Err(TemplateError::CompilationFailed(format!(
                "Template '{}' introduces a circular include dependency",
                id
            )));
        }

        self.tera
            .add_raw_template(&scoped_id, &rewritten)
            .map_err(|e| {
                TemplateError::CompilationFailed(format!(
                    "Template '{}' compilation failed: {}",
                    id, e
                ))
            })?;

        self.deps.insert(scoped_id.clone(), scoped_deps);
        Ok((scoped_id, includes))
    }

    /// Render a registered template scoped to `site_id`.
    pub fn render_for_site(
        &self,
        site_id: &str,
        id: &str,
        variables: &Value,
    ) -> Result<String, TemplateError> {
        validate_variables_size(variables)?;
        let scoped_id = scoped_template_key(site_id, id)?;
        if !self.tera.templates.contains_key(&scoped_id) {
            return Err(TemplateError::NotFound(id.to_string()));
        }
        let context = Context::from_serialize(variables)
            .map_err(|e| TemplateError::SyntaxError(format!("Invalid template context: {}", e)))?;
        let rendered = self
            .tera
            .render(&scoped_id, &context)
            .map_err(|e| map_tera_render_error(e))?;
        if rendered.len() > MAX_RENDER_OUTPUT_BYTES {
            return Err(TemplateError::ExecutionLimit(format!(
                "template output size {} exceeds {} byte limit",
                rendered.len(),
                MAX_RENDER_OUTPUT_BYTES
            )));
        }
        Ok(rendered)
    }

    /// Render an ad-hoc template string without registering it.
    /// Uses `.html` extension internally so HTML auto-escaping is always enabled.
    pub fn render_string(template: &str, variables: &Value) -> Result<String, TemplateError> {
        validate_template_safety(template)?;
        validate_variables_size(variables)?;

        // Ad-hoc templates may not include/extend/import arbitrary names.
        if !extract_template_refs(template).is_empty() || names_a_template_otherwise(template) {
            return Err(TemplateError::ValidationError(
                "render_string templates cannot include, extend, or import external templates"
                    .to_string(),
            ));
        }

        let mut tera = new_hardened_tera();
        let temp_id = "__temp__.html";
        tera.add_raw_template(temp_id, template)
            .map_err(|e| TemplateError::SyntaxError(format!("Failed to parse template: {}", e)))?;

        let context = Context::from_serialize(variables)
            .map_err(|e| TemplateError::SyntaxError(format!("Invalid template context: {}", e)))?;
        let rendered = tera
            .render(temp_id, &context)
            .map_err(|e| map_tera_render_error(e))?;

        if rendered.len() > MAX_RENDER_OUTPUT_BYTES {
            return Err(TemplateError::ExecutionLimit(format!(
                "template output size {} exceeds {} byte limit",
                rendered.len(),
                MAX_RENDER_OUTPUT_BYTES
            )));
        }
        Ok(rendered)
    }
}

fn map_tera_render_error(err: tera::Error) -> TemplateError {
    let mut full = err.to_string();
    let mut src: Option<&dyn std::error::Error> = std::error::Error::source(&err);
    while let Some(cause) = src {
        full.push_str(": ");
        full.push_str(&cause.to_string());
        src = cause.source();
    }
    if full.contains("get_env is not available")
        || full.contains("exceeds maximum allowed")
        || full.contains("recursion")
    {
        TemplateError::ExecutionLimit(full)
    } else {
        TemplateError::SyntaxError(full)
    }
}
