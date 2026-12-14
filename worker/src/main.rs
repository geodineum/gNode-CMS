//! Standalone out-of-process `gnode-ext-ipc-v1` worker binary for `gNode-CMS`.
//!
//! Speaks NDJSON over `stdin`/`stdout` (matching `ext_supervisor.rs` and
//! `ext_worker_ref.rs`) and implements all 19 CMS commands:
//! - Template (3): `render_template`, `render_string`, `serve_fragment`
//! - Content (4):  `content_store`, `content_retrieve`, `template_fragment`, `asset_bundle`
//! - Asset (8):    `asset_store`, `asset_get`, `asset_delete`, `asset_list`,
//!                 `manifest_set`, `manifest_get`, `manifest_delete`, `manifest_list`
//! - Format (4):   `register_format`, `list_formats`, `detect_format`, `convert_format`
//!
//! Security & Isolation:
//! - Runs under `ExtensionSupervisor` with `env_clear()` (zero ValKey passwords).
//! - Pure compute commands execute entirely in-process with zero ValKey RPCs.
//! - Stateful commands use bidirectional host-mediated `valkey_fcall` NDJSON RPC.
//! - Zero `unsafe` Rust.

#![forbid(unsafe_code)]

mod formats;
mod minifier;
mod tera_engine;
mod valkey_rpc;

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::io::{self, BufRead, Write};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Deserialize;
use serde_json::{json, Value};

use crate::formats::FormatEngine;
use crate::minifier::{
    auto_detect_content_type, compress_smart, decode_and_decompress, minify_safe,
};
use crate::tera_engine::{extract_template_refs, TemplateEngine};
use crate::valkey_rpc::{read_bounded_line, StdioValkeyRpc, ValkeyRpc, MAX_IPC_LINE_BYTES};

/// Expected IPC protocol identifier carried on every request frame.
pub const EXT_IPC_PROTOCOL: &str = "gnode-ext-ipc-v1";

/// Inbound `gnode-ext-ipc-v1` request frame.
#[derive(Debug, Deserialize)]
pub struct IpcRequest {
    pub protocol: String,
    #[serde(default)]
    pub id: String,
    pub command: String,
    #[serde(default)]
    pub site_id: String,
    #[serde(default)]
    #[allow(dead_code)]
    pub node_id: String,
    #[serde(default)]
    pub parameters: Value,
}

/// Core CMS worker state holding in-memory Tera templates and format registry.
pub struct CmsWorker {
    templates: TemplateEngine,
    formats: FormatEngine,
}

impl Default for CmsWorker {
    fn default() -> Self {
        Self::new()
    }
}

impl CmsWorker {
    pub fn new() -> Self {
        Self {
            templates: TemplateEngine::new(),
            formats: FormatEngine::new(),
        }
    }

    /// Dispatch one `gnode-ext-ipc-v1` request and produce the wire response JSON.
    pub fn handle<R: ValkeyRpc>(&mut self, req: &IpcRequest, rpc: &mut R) -> Value {
        if req.protocol != EXT_IPC_PROTOCOL {
            return err_frame(
                &req.id,
                format!("unsupported protocol: {}", req.protocol),
            );
        }

        let site_id = if req.site_id.is_empty() {
            "default"
        } else {
            req.site_id.as_str()
        };

        let result = match req.command.to_ascii_lowercase().as_str() {
            // Template commands (3)
            "render_template" => self.handle_render_template(req, site_id, rpc),
            "render_string" => self.handle_render_string(req),
            "serve_fragment" => self.handle_serve_fragment(req, site_id, rpc),
            // Content commands (4)
            "content_store" => self.handle_content_store(req, site_id, rpc),
            "content_retrieve" => self.handle_content_retrieve(req, site_id, rpc),
            "template_fragment" => self.handle_template_fragment(req, site_id, rpc),
            "asset_bundle" => self.handle_asset_bundle(req, site_id, rpc),
            // Asset commands (8)
            "asset_store" => self.handle_asset_store(req, site_id, rpc),
            "asset_get" => self.handle_asset_get(req, site_id, rpc),
            "asset_delete" => self.handle_asset_delete(req, site_id, rpc),
            "asset_list" => self.handle_asset_list(req, site_id, rpc),
            "manifest_set" => self.handle_manifest_set(req, site_id, rpc),
            "manifest_get" => self.handle_manifest_get(req, site_id, rpc),
            "manifest_delete" => self.handle_manifest_delete(req, site_id, rpc),
            "manifest_list" => self.handle_manifest_list(req, site_id, rpc),
            // Format commands (4)
            "register_format" => self.handle_register_format(req),
            "list_formats" => self.handle_list_formats(),
            "detect_format" => self.handle_detect_format(req),
            "convert_format" => self.handle_convert_format(req),
            other => Err(format!("unknown CMS worker command: {}", other)),
        };

        match result {
            Ok(val) => ok_frame(&req.id, val),
            Err(msg) => err_frame(&req.id, msg),
        }
    }

    // =========================================================================
    // Template commands (3)
    // =========================================================================

    fn handle_render_template<R: ValkeyRpc>(
        &mut self,
        req: &IpcRequest,
        site_id: &str,
        rpc: &mut R,
    ) -> Result<Value, String> {
        #[derive(Deserialize)]
        struct Params {
            template_id: String,
            template: Option<String>,
            variables: Option<Value>,
            cache_output: Option<bool>,
        }
        let params: Params = parse_params(&req.parameters)?;
        let variables = params.variables.unwrap_or_else(|| json!({}));

        // Optional inline template registration for zero-RPC rendering.
        if let Some(inline_src) = params.template.as_deref() {
            self.templates
                .register_for_site(site_id, &params.template_id, inline_src)
                .map_err(|e| format!("Failed to register inline template: {}", e))?;
        } else {
            let loaded = self
                .templates
                .contains(site_id, &params.template_id)
                .map_err(|e| e.to_string())?;
            if !loaded {
                self.hydrate_template_closure(req, site_id, &params.template_id, rpc)?;
            }
        }

        let html = self
            .templates
            .render_for_site(site_id, &params.template_id, &variables)
            .map_err(|e| format!("Failed to render template: {}", e))?;

        let cache_output = params.cache_output.unwrap_or(false);
        if cache_output {
            let cache_key = format!("template:{}:output", params.template_id);
            let _ = rpc.fcall(
                &req.id,
                false,
                "GNODE_CACHE_SET",
                &[],
                &[&cache_key, &html, "3600", site_id],
            );
        }

        Ok(json!({
            "status": "ok",
            "html": html,
            "template_id": params.template_id,
            "cached": cache_output,
        }))
    }

    fn hydrate_template_closure<R: ValkeyRpc>(
        &mut self,
        req: &IpcRequest,
        site_id: &str,
        root_id: &str,
        rpc: &mut R,
    ) -> Result<(), String> {
        let mut queue = vec![root_id.to_string()];
        let mut seen = HashSet::new();
        while let Some(cur_id) = queue.pop() {
            if !seen.insert(cur_id.clone()) {
                continue;
            }
            if self
                .templates
                .contains(site_id, &cur_id)
                .map_err(|e| e.to_string())?
            {
                continue;
            }
            let cache_key = format!("template:{}", cur_id);
            match rpc.fcall_string(&req.id, false, "GNODE_CACHE_GET", &[], &[&cache_key, site_id]) {
                Ok(content) => {
                    let refs = extract_template_refs(&content);
                    self.templates
                        .register_for_site(site_id, &cur_id, &content)
                        .map_err(|e| format!("Failed to compile template '{}': {}", cur_id, e))?;
                    for r in refs {
                        queue.push(r);
                    }
                }
                Err(e) if cur_id == root_id => {
                    return Err(format!("Template not found: {} ({})", root_id, e));
                }
                Err(_) => {}
            }
        }
        Ok(())
    }

    fn handle_render_string(&self, req: &IpcRequest) -> Result<Value, String> {
        #[derive(Deserialize)]
        struct Params {
            template: String,
            variables: Option<Value>,
        }
        let params: Params = parse_params(&req.parameters)?;
        let variables = params.variables.unwrap_or_else(|| json!({}));

        let html = TemplateEngine::render_string(&params.template, &variables)
            .map_err(|e| format!("Failed to render template string: {}", e))?;

        Ok(json!({
            "status": "ok",
            "html": html,
        }))
    }

    fn handle_serve_fragment<R: ValkeyRpc>(
        &self,
        req: &IpcRequest,
        site_id: &str,
        rpc: &mut R,
    ) -> Result<Value, String> {
        #[derive(Deserialize)]
        struct Params {
            key: String,
            hx_trigger: Option<String>,
            cache_control: Option<String>,
        }
        let params: Params = parse_params(&req.parameters)?;

        let html = rpc
            .fcall_string(&req.id, false, "GNODE_CACHE_GET", &[], &[&params.key, site_id])
            .map_err(|e| format!("Fragment not found: {}", e))?;

        let mut hasher = DefaultHasher::new();
        html.hash(&mut hasher);
        let etag = format!("{:x}", hasher.finish());

        let mut headers = HashMap::new();
        headers.insert(
            "Content-Type".to_string(),
            "text/html; charset=utf-8".to_string(),
        );
        headers.insert(
            "Cache-Control".to_string(),
            params
                .cache_control
                .unwrap_or_else(|| "public, max-age=31536000, immutable".to_string()),
        );
        headers.insert("ETag".to_string(), format!("\"{}\"", etag));
        if let Some(hx_trigger) = params.hx_trigger {
            headers.insert("HX-Trigger".to_string(), hx_trigger);
        }

        Ok(json!({
            "status": "ok",
            "html": html,
            "headers": headers,
            "key": params.key,
        }))
    }

    // =========================================================================
    // Content commands (4)
    // =========================================================================

    fn handle_content_store<R: ValkeyRpc>(
        &self,
        req: &IpcRequest,
        site_id: &str,
        rpc: &mut R,
    ) -> Result<Value, String> {
        #[derive(Deserialize)]
        struct Params {
            key: String,
            content: String,
            content_type: Option<String>,
            ttl: Option<u64>,
            headers: Option<HashMap<String, String>>,
            minify: Option<bool>,
            gzip: Option<bool>,
        }
        let params: Params = parse_params(&req.parameters)?;
        if params.key.is_empty() {
            return Err("Missing or empty 'key' parameter".to_string());
        }

        let content_type = params
            .content_type
            .unwrap_or_else(|| auto_detect_content_type(&params.key, &params.content));

        let (processed_content, minify_stats) = if params.minify.unwrap_or(false) {
            let (minified, stats) = minify_safe(&params.content, &content_type);
            (minified, Some(stats))
        } else {
            (params.content.clone(), None)
        };

        let (final_content, compression_stats) = if params.gzip.unwrap_or(false) {
            match compress_smart(&processed_content, &content_type) {
                Ok((compressed, true, stats)) => (compressed, Some(stats)),
                _ => (processed_content, None),
            }
        } else {
            (processed_content, None)
        };

        let mut metadata = HashMap::new();
        metadata.insert("content_type".to_string(), content_type.clone());
        metadata.insert("original_size".to_string(), params.content.len().to_string());
        metadata.insert("stored_size".to_string(), final_content.len().to_string());
        metadata.insert("stored_at".to_string(), current_timestamp().to_string());

        if let Some(stats) = minify_stats {
            metadata.insert("minified".to_string(), "true".to_string());
            metadata.insert("minified_size".to_string(), stats.minified_size.to_string());
            metadata.insert(
                "minify_reduction_ratio".to_string(),
                format!("{:.3}", stats.reduction_ratio),
            );
        }
        if let Some(stats) = compression_stats {
            metadata.insert("compressed".to_string(), "true".to_string());
            metadata.insert("compression_algorithm".to_string(), stats.algorithm);
            metadata.insert(
                "compressed_size".to_string(),
                stats.compressed_size.to_string(),
            );
            metadata.insert(
                "compression_ratio".to_string(),
                format!("{:.3}", stats.compression_ratio),
            );
        }
        if let Some(headers) = params.headers {
            for (k, v) in headers {
                metadata.insert(format!("header_{}", k.to_lowercase()), v);
            }
        }

        let ttl = params.ttl.unwrap_or(3600);
        let ttl_str = ttl.to_string();

        rpc.fcall(
            &req.id,
            false,
            "GNODE_CACHE_SET",
            &[],
            &[&params.key, &final_content, &ttl_str, site_id],
        )
        .map_err(|e| format!("Failed to store content: {}", e))?;

        let metadata_key = format!("{}:meta", params.key);
        let metadata_json = serde_json::to_string(&metadata).unwrap_or_else(|_| "{}".to_string());
        let _ = rpc.fcall(
            &req.id,
            false,
            "GNODE_CACHE_SET",
            &[],
            &[&metadata_key, &metadata_json, &ttl_str, site_id],
        );

        Ok(json!({
            "stored": true,
            "key": params.key,
            "content_type": content_type,
            "original_size": params.content.len(),
            "stored_size": final_content.len(),
            "minified": metadata.contains_key("minified"),
            "compressed": metadata.contains_key("compressed"),
            "ttl": ttl,
        }))
    }

    fn handle_content_retrieve<R: ValkeyRpc>(
        &self,
        req: &IpcRequest,
        site_id: &str,
        rpc: &mut R,
    ) -> Result<Value, String> {
        let key = req
            .parameters
            .get("key")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "Missing 'key' parameter".to_string())?;

        let stored_content = rpc
            .fcall_string(&req.id, false, "GNODE_CACHE_GET", &[], &[key, site_id])
            .map_err(|e| format!("Content not found: {}", e))?;

        let metadata_key = format!("{}:meta", key);
        let metadata: HashMap<String, String> = rpc
            .fcall_string(&req.id, false, "GNODE_CACHE_GET", &[], &[&metadata_key, site_id])
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();

        let is_compressed = metadata
            .get("compressed")
            .map(|v| v == "true")
            .unwrap_or(false);
        let content = if is_compressed {
            decode_and_decompress(&stored_content).unwrap_or(stored_content)
        } else {
            stored_content
        };

        let mut response = json!({
            "content": content,
            "key": key,
            "retrieved_at": current_timestamp(),
        });

        if !metadata.is_empty() {
            response["metadata"] = serde_json::to_value(&metadata).unwrap_or_default();
            let mut headers = HashMap::new();
            for (k, v) in &metadata {
                if let Some(h) = k.strip_prefix("header_") {
                    headers.insert(h.to_string(), v.clone());
                }
            }
            if !headers.is_empty() {
                response["headers"] = serde_json::to_value(&headers).unwrap_or_default();
            }
        }

        Ok(response)
    }

    fn handle_template_fragment<R: ValkeyRpc>(
        &mut self,
        req: &IpcRequest,
        site_id: &str,
        rpc: &mut R,
    ) -> Result<Value, String> {
        #[derive(Deserialize)]
        struct Params {
            template_id: String,
            content: String,
            variables: Option<HashMap<String, String>>,
            ttl: Option<u64>,
        }
        let params: Params = parse_params(&req.parameters)?;

        let (_scoped_id, partials) = self
            .templates
            .register_for_site(site_id, &params.template_id, &params.content)
            .map_err(|e| format!("Failed to register template with Tera: {}", e))?;

        let mut metadata = HashMap::new();
        metadata.insert("type".to_string(), "template_fragment".to_string());
        metadata.insert("stored_at".to_string(), current_timestamp().to_string());
        metadata.insert("registered_in_topology".to_string(), "true".to_string());
        if !partials.is_empty() {
            metadata.insert("dependencies".to_string(), partials.join(","));
        }
        if let Some(vars) = &params.variables {
            metadata.insert(
                "variables".to_string(),
                serde_json::to_string(vars).unwrap_or_default(),
            );
        }

        let template_key = format!("template:{}", params.template_id);
        let ttl = params.ttl.unwrap_or(7200);
        let ttl_str = ttl.to_string();

        rpc.fcall(
            &req.id,
            false,
            "GNODE_CACHE_SET",
            &[],
            &[&template_key, &params.content, &ttl_str, site_id],
        )
        .map_err(|e| format!("Failed to store template in cache: {}", e))?;

        let metadata_key = format!("{}:meta", template_key);
        let metadata_json = serde_json::to_string(&metadata).unwrap_or_default();
        let _ = rpc.fcall(
            &req.id,
            false,
            "GNODE_CACHE_SET",
            &[],
            &[&metadata_key, &metadata_json, &ttl_str, site_id],
        );

        Ok(json!({
            "stored": true,
            "template_id": params.template_id,
            "dependencies": partials,
            "registered_in_topology": true,
            "ttl": ttl,
        }))
    }

    fn handle_asset_bundle<R: ValkeyRpc>(
        &self,
        req: &IpcRequest,
        site_id: &str,
        rpc: &mut R,
    ) -> Result<Value, String> {
        #[derive(Deserialize)]
        struct Params {
            bundle_id: String,
            assets: Vec<String>,
            bundle_type: Option<String>,
            minify: Option<bool>,
            ttl: Option<u64>,
        }
        let params: Params = parse_params(&req.parameters)?;
        let bundle_type = params.bundle_type.as_deref().unwrap_or("mixed");

        let mut bundled_content = String::new();
        let mut total_size = 0usize;
        let mut included = Vec::new();

        for asset_key in &params.assets {
            if let Ok(content) = rpc.fcall_string(
                &req.id,
                false,
                "GNODE_CACHE_GET",
                &[],
                &[asset_key, site_id],
            ) {
                total_size += content.len();
                bundled_content.push_str(&content);
                if bundle_type == "js" {
                    bundled_content.push_str(";\n");
                } else {
                    bundled_content.push('\n');
                }
                included.push(asset_key.clone());
            }
        }

        if included.is_empty() {
            return Err("No assets found to bundle".to_string());
        }

        let final_content = if params.minify.unwrap_or(false) {
            let ct = match bundle_type {
                "css" => "text/css",
                "js" => "application/javascript",
                _ => "text/plain",
            };
            minify_safe(&bundled_content, ct).0
        } else {
            bundled_content
        };

        let bundle_key = format!("bundle:{}", params.bundle_id);
        let ttl = params.ttl.unwrap_or(14400);
        let ttl_str = ttl.to_string();

        rpc.fcall(
            &req.id,
            false,
            "GNODE_CACHE_SET",
            &[],
            &[&bundle_key, &final_content, &ttl_str, site_id],
        )
        .map_err(|e| format!("Failed to store bundle: {}", e))?;

        Ok(json!({
            "bundled": true,
            "bundle_id": params.bundle_id,
            "assets_included": included,
            "original_size": total_size,
            "bundled_size": final_content.len(),
            "compression_ratio": if total_size > 0 {
                (total_size as f64 - final_content.len() as f64) / total_size as f64
            } else {
                0.0
            },
            "ttl": ttl,
        }))
    }

    // =========================================================================
    // Asset & Manifest commands (8)
    // =========================================================================

    fn handle_asset_store<R: ValkeyRpc>(
        &self,
        req: &IpcRequest,
        site_id: &str,
        rpc: &mut R,
    ) -> Result<Value, String> {
        #[derive(Deserialize)]
        struct Params {
            key: String,
            content: String,
            content_type: Option<String>,
            ttl: Option<u64>,
            minify: Option<bool>,
            gzip: Option<bool>,
            version: Option<String>,
        }
        let params: Params = parse_params(&req.parameters)?;
        if params.key.is_empty() {
            return Err("Missing required parameter: key".to_string());
        }

        let content_type = params
            .content_type
            .unwrap_or_else(|| auto_detect_content_type(&params.key, &params.content));

        let processed_content = if params.minify.unwrap_or(false) {
            minify_safe(&params.content, &content_type).0
        } else {
            params.content.clone()
        };

        let (final_content, compressed) = if params.gzip.unwrap_or(false) {
            match compress_smart(&processed_content, &content_type) {
                Ok((compressed_data, true, _)) => (compressed_data, true),
                _ => (processed_content, false),
            }
        } else {
            (processed_content, false)
        };

        let ttl_str = params.ttl.unwrap_or(0).to_string();
        let version = params.version.unwrap_or_else(|| "1".to_string());
        let compressed_str = if compressed { "true" } else { "false" };

        let val = rpc
            .fcall(
                &req.id,
                false,
                "GNODE_ASSET_STORE",
                &[],
                &[
                    &params.key,
                    &final_content,
                    &content_type,
                    &ttl_str,
                    site_id,
                    &version,
                    compressed_str,
                ],
            )
            .map_err(|e| format!("Failed to store asset: {}", e))?;

        Ok(unwrap_json_reply(
            val,
            json!({ "ok": true, "asset_id": params.key }),
        ))
    }

    fn handle_asset_get<R: ValkeyRpc>(
        &self,
        req: &IpcRequest,
        site_id: &str,
        rpc: &mut R,
    ) -> Result<Value, String> {
        #[derive(Deserialize)]
        struct Params {
            key: String,
            decompress: Option<bool>,
        }
        let params: Params = parse_params(&req.parameters)?;
        if params.key.is_empty() {
            return Err("Missing required parameter: key".to_string());
        }

        // GNODE_ASSET_GET updates ValKey metrics via track_metric(), so read_only=false.
        let val = rpc
            .fcall(
                &req.id,
                false,
                "GNODE_ASSET_GET",
                &[],
                &[&params.key, site_id],
            )
            .map_err(|e| format!("Failed to get asset: {}", e))?;

        let mut parsed = parse_json_reply(val)?;
        let should_decompress = params.decompress.unwrap_or(true);
        let is_compressed = parsed
            .get("compressed")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        if should_decompress && is_compressed {
            if let Some(content) = parsed.get("content").and_then(|v| v.as_str()) {
                if let Ok(decompressed) = decode_and_decompress(content) {
                    parsed["content"] = json!(decompressed);
                    parsed["decompressed"] = json!(true);
                }
            }
        }
        Ok(parsed)
    }

    fn handle_asset_delete<R: ValkeyRpc>(
        &self,
        req: &IpcRequest,
        site_id: &str,
        rpc: &mut R,
    ) -> Result<Value, String> {
        #[derive(Deserialize)]
        struct Params {
            key: String,
        }
        let params: Params = parse_params(&req.parameters)?;
        if params.key.is_empty() {
            return Err("Missing required parameter: key".to_string());
        }

        let val = rpc
            .fcall(
                &req.id,
                false,
                "GNODE_ASSET_DELETE",
                &[],
                &[&params.key, site_id],
            )
            .map_err(|e| format!("Failed to delete asset: {}", e))?;

        Ok(unwrap_json_reply(val, json!({ "ok": true, "deleted": true })))
    }

    fn handle_asset_list<R: ValkeyRpc>(
        &self,
        req: &IpcRequest,
        site_id: &str,
        rpc: &mut R,
    ) -> Result<Value, String> {
        #[derive(Deserialize, Default)]
        struct Params {
            content_type: Option<String>,
            cursor: Option<String>,
            count: Option<u64>,
        }
        let params: Params = if req.parameters.is_null() {
            Params::default()
        } else {
            parse_params(&req.parameters)?
        };

        let ct_filter = params.content_type.unwrap_or_default();
        let cursor = params.cursor.unwrap_or_else(|| "0".to_string());
        let count_str = params.count.unwrap_or(100).to_string();

        let val = rpc
            .fcall(
                &req.id,
                true,
                "GNODE_ASSET_LIST",
                &[],
                &[site_id, &ct_filter, &cursor, &count_str],
            )
            .map_err(|e| format!("Failed to list assets: {}", e))?;

        Ok(unwrap_json_reply(
            val,
            json!({ "ok": true, "assets": [], "count": 0 }),
        ))
    }

    fn handle_manifest_set<R: ValkeyRpc>(
        &self,
        req: &IpcRequest,
        site_id: &str,
        rpc: &mut R,
    ) -> Result<Value, String> {
        #[derive(Deserialize)]
        struct Params {
            manifest_id: String,
            manifest: Value,
        }
        let params: Params = parse_params(&req.parameters)?;
        if params.manifest_id.is_empty() {
            return Err("Missing required parameter: manifest_id".to_string());
        }
        if params.manifest.get("layout").is_none() {
            return Err(
                "Manifest must include a 'layout' field (cube, tesseract, grid, custom)"
                    .to_string(),
            );
        }

        let manifest_json = serde_json::to_string(&params.manifest)
            .map_err(|e| format!("Failed to serialize manifest: {}", e))?;

        let val = rpc
            .fcall(
                &req.id,
                false,
                "GNODE_ASSET_MANIFEST_SET",
                &[],
                &[&params.manifest_id, &manifest_json, site_id],
            )
            .map_err(|e| format!("Failed to set manifest: {}", e))?;

        Ok(unwrap_json_reply(
            val,
            json!({ "ok": true, "manifest_id": params.manifest_id }),
        ))
    }

    fn handle_manifest_get<R: ValkeyRpc>(
        &self,
        req: &IpcRequest,
        site_id: &str,
        rpc: &mut R,
    ) -> Result<Value, String> {
        #[derive(Deserialize)]
        struct Params {
            manifest_id: String,
        }
        let params: Params = parse_params(&req.parameters)?;
        if params.manifest_id.is_empty() {
            return Err("Missing required parameter: manifest_id".to_string());
        }

        let val = rpc
            .fcall(
                &req.id,
                true,
                "GNODE_ASSET_MANIFEST_GET",
                &[],
                &[&params.manifest_id, site_id],
            )
            .map_err(|e| format!("Failed to get manifest: {}", e))?;

        parse_json_reply(val)
    }

    fn handle_manifest_delete<R: ValkeyRpc>(
        &self,
        req: &IpcRequest,
        site_id: &str,
        rpc: &mut R,
    ) -> Result<Value, String> {
        #[derive(Deserialize)]
        struct Params {
            manifest_id: String,
        }
        let params: Params = parse_params(&req.parameters)?;
        if params.manifest_id.is_empty() {
            return Err("Missing required parameter: manifest_id".to_string());
        }

        let val = rpc
            .fcall(
                &req.id,
                false,
                "GNODE_ASSET_MANIFEST_DELETE",
                &[],
                &[&params.manifest_id, site_id],
            )
            .map_err(|e| format!("Failed to delete manifest: {}", e))?;

        Ok(unwrap_json_reply(val, json!({ "ok": true, "deleted": true })))
    }

    fn handle_manifest_list<R: ValkeyRpc>(
        &self,
        req: &IpcRequest,
        site_id: &str,
        rpc: &mut R,
    ) -> Result<Value, String> {
        let val = rpc
            .fcall(&req.id, true, "GNODE_ASSET_MANIFEST_LIST", &[], &[site_id])
            .map_err(|e| format!("Failed to list manifests: {}", e))?;

        Ok(unwrap_json_reply(
            val,
            json!({ "ok": true, "manifests": [], "count": 0 }),
        ))
    }

    // =========================================================================
    // Format commands (4) — pure in-process compute
    // =========================================================================

    fn handle_register_format(&mut self, req: &IpcRequest) -> Result<Value, String> {
        let definition = req
            .parameters
            .get("format_definition")
            .ok_or_else(|| "Missing format_definition parameter".to_string())?;
        let name = self.formats.register(definition).map_err(|e| e.to_string())?;
        Ok(json!({
            "status": "registered",
            "format_name": name,
        }))
    }

    fn handle_list_formats(&self) -> Result<Value, String> {
        Ok(self.formats.list_formats())
    }

    fn handle_detect_format(&self, req: &IpcRequest) -> Result<Value, String> {
        let message = req
            .parameters
            .get("message")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "Missing or invalid message parameter".to_string())?;
        match self.formats.detect(message) {
            Some((format_name, version, confidence)) => Ok(json!({
                "format_name": format_name,
                "version": version,
                "confidence": confidence,
            })),
            None => Err("Unable to detect message format".to_string()),
        }
    }

    fn handle_convert_format(&self, req: &IpcRequest) -> Result<Value, String> {
        let source_format = req
            .parameters
            .get("source_format")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "Missing or invalid source_format parameter".to_string())?;
        let source_version = req
            .parameters
            .get("source_version")
            .and_then(|v| v.as_str())
            .or(Some("1.0.0"));
        let target_format = req
            .parameters
            .get("target_format")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "Missing or invalid target_format parameter".to_string())?;
        let target_version = req
            .parameters
            .get("target_version")
            .and_then(|v| v.as_str())
            .or(Some("1.0.0"));
        let message = req
            .parameters
            .get("message")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "Missing or invalid message parameter".to_string())?;

        self.formats
            .convert(
                source_format,
                source_version,
                target_format,
                target_version,
                message,
            )
            .map_err(|e| format!("Error converting format: {}", e))
    }
}

/// Run the NDJSON request/response loop over arbitrary `BufRead` / `Write` streams.
pub fn run_ipc_loop<R: BufRead, W: Write>(reader: &mut R, writer: &mut W) {
    let mut worker = CmsWorker::new();
    loop {
        let line = match read_bounded_line(reader, MAX_IPC_LINE_BYTES) {
            Ok(Some(l)) => l,
            Ok(None) => break,
            Err(e) => {
                let resp = err_frame("", e);
                if write_frame(writer, &resp).is_err() {
                    break;
                }
                continue;
            }
        };
        if line.trim().is_empty() {
            continue;
        }
        let resp = match serde_json::from_str::<IpcRequest>(&line) {
            Ok(req) => {
                let mut rpc = StdioValkeyRpc::new(reader, writer);
                worker.handle(&req, &mut rpc)
            }
            Err(e) => err_frame("", format!("invalid request JSON: {}", e)),
        };
        if write_frame(writer, &resp).is_err() {
            break;
        }
    }
}

fn write_frame<W: Write>(writer: &mut W, value: &Value) -> io::Result<()> {
    let encoded = serde_json::to_string(value)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    writeln!(writer, "{}", encoded)?;
    writer.flush()
}

fn ok_frame(id: &str, result: Value) -> Value {
    json!({
        "id": id,
        "status": "ok",
        "result": result,
    })
}

fn err_frame(id: &str, error: String) -> Value {
    json!({
        "id": id,
        "status": "error",
        "error": error,
    })
}

fn parse_params<T: for<'de> Deserialize<'de>>(params: &Value) -> Result<T, String> {
    serde_json::from_value(params.clone()).map_err(|e| format!("Invalid parameters: {}", e))
}

fn parse_json_reply(val: Value) -> Result<Value, String> {
    match val {
        Value::String(s) => {
            serde_json::from_str(&s).map_err(|e| format!("Failed to parse ValKey JSON reply: {}", e))
        }
        other => Ok(other),
    }
}

fn unwrap_json_reply(val: Value, fallback: Value) -> Value {
    match val {
        Value::String(s) => serde_json::from_str(&s).unwrap_or(fallback),
        Value::Null => fallback,
        other => other,
    }
}

fn current_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn main() {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = stdin.lock();
    let mut writer = stdout.lock();
    run_ipc_loop(&mut reader, &mut writer);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[derive(Default)]
    struct MockRpc {
        calls: Vec<(String, bool, String, Vec<String>, Vec<String>)>,
        replies: Vec<Result<Value, String>>,
    }

    impl MockRpc {
        fn with_replies(replies: Vec<Result<Value, String>>) -> Self {
            Self {
                calls: Vec::new(),
                replies,
            }
        }
    }

    impl ValkeyRpc for MockRpc {
        fn fcall(
            &mut self,
            req_id: &str,
            read_only: bool,
            function: &str,
            keys: &[&str],
            args: &[&str],
        ) -> Result<Value, String> {
            self.calls.push((
                req_id.to_string(),
                read_only,
                function.to_string(),
                keys.iter().map(|s| s.to_string()).collect(),
                args.iter().map(|s| s.to_string()).collect(),
            ));
            if self.replies.is_empty() {
                Err(format!("unexpected mock RPC call: {}", function))
            } else {
                self.replies.remove(0)
            }
        }
    }

    fn make_req(id: &str, command: &str, site_id: &str, parameters: Value) -> IpcRequest {
        IpcRequest {
            protocol: EXT_IPC_PROTOCOL.to_string(),
            id: id.to_string(),
            command: command.to_string(),
            site_id: site_id.to_string(),
            node_id: "node-1".to_string(),
            parameters,
        }
    }

    // 1. render_string with Tera variables + HTML autoescaping (zero ValKey RPCs)
    #[test]
    fn test_render_string_with_variables_and_autoescape() {
        let mut worker = CmsWorker::new();
        let mut rpc = MockRpc::default();

        let req = make_req(
            "req-1",
            "render_string",
            "site_a",
            json!({
                "template": "<h1>Hello {{ name }}!</h1>",
                "variables": { "name": "<script>alert(1)</script>" }
            }),
        );
        let resp = worker.handle(&req, &mut rpc);
        assert_eq!(resp["status"], "ok");
        assert_eq!(resp["id"], "req-1");
        let html = resp["result"]["html"].as_str().unwrap();
        assert!(html.contains("&lt;script&gt;alert(1)&lt;&#x2F;script&gt;"));
        assert!(!html.contains("<script>"));
        assert!(rpc.calls.is_empty(), "render_string must make zero ValKey RPCs");
    }

    // 2. Tera security: get_env blocked, oversized range() blocked, tenant isolation (<site>__<id>)
    #[test]
    fn test_tera_security_get_env_and_range_blocked() {
        let mut worker = CmsWorker::new();
        let mut rpc = MockRpc::default();

        // get_env must fail
        let env_req = make_req(
            "sec-1",
            "render_string",
            "site_a",
            json!({ "template": "{{ get_env(name='PATH', default='x') }}" }),
        );
        let env_resp = worker.handle(&env_req, &mut rpc);
        assert_eq!(env_resp["status"], "error");
        assert!(
            env_resp["error"]
                .as_str()
                .unwrap()
                .contains("get_env is not available"),
            "unexpected error: {}",
            env_resp
        );

        // range(end=10001) must fail (cap is 10,000)
        let range_req = make_req(
            "sec-2",
            "render_string",
            "site_a",
            json!({ "template": "{% for i in range(end=10001) %}{{ i }}{% endfor %}" }),
        );
        let range_resp = worker.handle(&range_req, &mut rpc);
        assert_eq!(range_resp["status"], "error");
        assert!(
            range_resp["error"]
                .as_str()
                .unwrap()
                .contains("exceeds maximum allowed"),
            "unexpected error: {}",
            range_resp
        );

        // Recursive macro must fail
        let rec_req = make_req(
            "sec-3",
            "render_string",
            "site_a",
            json!({ "template": "{% macro boom() %}{{ self::boom() }}{% endmacro %}{{ self::boom() }}" }),
        );
        let rec_resp = worker.handle(&rec_req, &mut rpc);
        assert_eq!(rec_resp["status"], "error");
        assert!(rec_resp["error"].as_str().unwrap().contains("recursive"));
    }

    #[test]
    fn test_tenant_isolation_scoped_template_ids_and_includes() {
        let mut engine = TemplateEngine::new();

        // Register identically named templates & partials in two different sites
        let (k_a, _) = engine
            .register_for_site("tenant_a", "partial.html", "<span>SECRET_A</span>")
            .unwrap();
        let (k_b, _) = engine
            .register_for_site("tenant_b", "partial.html", "<span>SECRET_B</span>")
            .unwrap();
        assert_eq!(k_a, "tenant_a__partial.html");
        assert_eq!(k_b, "tenant_b__partial.html");

        engine
            .register_for_site(
                "tenant_a",
                "page.html",
                "<div>{% include 'partial.html' %} {{ msg }}</div>",
            )
            .unwrap();
        engine
            .register_for_site(
                "tenant_b",
                "page.html",
                "<div>{% include 'partial.html' %} {{ msg }}</div>",
            )
            .unwrap();

        let out_a = engine
            .render_for_site("tenant_a", "page.html", &json!({"msg": "<b>hi</b>"}))
            .unwrap();
        let out_b = engine
            .render_for_site("tenant_b", "page.html", &json!({"msg": "ok"}))
            .unwrap();

        assert!(out_a.contains("SECRET_A"));
        assert!(!out_a.contains("SECRET_B"));
        assert!(out_a.contains("&lt;b&gt;hi&lt;&#x2F;b&gt;"));
        assert!(out_b.contains("SECRET_B"));
        assert!(!out_b.contains("SECRET_A"));

        // Attempting to cross tenant boundary via `__` in template name must be rejected
        let cross = engine.register_for_site(
            "tenant_a",
            "evil.html",
            "{% include 'tenant_b__partial.html' %}",
        );
        assert!(cross.is_err());

        // Attempting dynamic/list include must be rejected
        let list_inc = engine.register_for_site(
            "tenant_a",
            "list.html",
            "{% include ['partial.html'] %}",
        );
        assert!(list_inc.is_err());
    }

    // 3. CSS / HTML / JS minification via lightningcss & minifier + gzip round-trip
    #[test]
    fn test_minification_css_html_js_and_compression() {
        let css = r#"
            body {
                color: red;
                background-color: #ffffff;
                content: "Hello; World";
            }
            h1 { font-size: 24px; }
        "#;
        let (min_css, css_stats) = minify_safe(css, "text/css");
        assert!(min_css.len() < css.len());
        assert!(css_stats.reduction_ratio > 0.0);
        assert!(minifier::validate_css(&min_css));
        assert!(min_css.contains("Hello; World"));

        let html = r#"
            <!-- strip this comment -->
            <div>   <h1>Hello   World</h1>
            <pre>  keep   spaces  </pre></div>
        "#;
        let (min_html, html_stats) = minify_safe(html, "text/html");
        assert!(min_html.len() < html.len());
        assert!(html_stats.reduction_ratio > 0.0);
        assert!(!min_html.contains("strip this comment"));
        assert!(min_html.contains("<pre>  keep   spaces  </pre>"));

        let js = r#"
            function greet(name) {
                const msg = "Hello, " + name;
                return msg;
            }
        "#;
        let (min_js, js_stats) = minify_safe(js, "application/javascript");
        assert!(min_js.len() < js.len());
        assert!(js_stats.reduction_ratio > 0.0);
        assert!(min_js.contains("greet"));

        // Compression round-trip
        let big = "<div>Repeated CMS content block for gzip verification.</div>".repeat(20);
        let (encoded, compressed, comp_stats) = compress_smart(&big, "text/html").unwrap();
        assert!(compressed);
        assert!(comp_stats.compression_ratio > 0.5);
        assert_eq!(decode_and_decompress(&encoded).unwrap(), big);
    }

    // 4. Bidirectional host-mediated valkey_fcall RPC for asset_store / asset_get / content_store
    #[test]
    fn test_bidirectional_stdio_rpc_asset_store_and_get() {
        // Simulate a complete stdin/stdout NDJSON session with bidirectional RPC replies!
        let big_html = "<section>   <h1>Welcome</h1>   <p>Hello world</p>   </section>".repeat(10);
        let (expected_minified, _) = minify_safe(&big_html, "text/html");
        let (expected_gzip, was_gzipped, _) = compress_smart(&expected_minified, "text/html").unwrap();
        assert!(was_gzipped);

        // Request 1: asset_store -> host replies to GNODE_ASSET_STORE
        // Request 2: asset_get -> host replies with compressed asset -> worker decompresses it
        // Request 3: content_store -> host replies to GNODE_CACHE_SET (content + :meta)
        let stdin_lines = [
            json!({
                "protocol": EXT_IPC_PROTOCOL,
                "id": "r-store",
                "command": "asset_store",
                "site_id": "acme",
                "node_id": "n1",
                "parameters": {
                    "key": "hero.html",
                    "content": big_html,
                    "minify": true,
                    "gzip": true,
                    "ttl": 300
                }
            })
            .to_string(),
            json!({
                "rpc_reply": "valkey_fcall",
                "id": "r-store",
                "ok": true,
                "value": { "ok": true, "asset_id": "hero.html", "size": expected_gzip.len() }
            })
            .to_string(),
            json!({
                "protocol": EXT_IPC_PROTOCOL,
                "id": "r-get",
                "command": "asset_get",
                "site_id": "acme",
                "node_id": "n1",
                "parameters": { "key": "hero.html", "decompress": true }
            })
            .to_string(),
            json!({
                "rpc_reply": "valkey_fcall",
                "id": "r-get",
                "ok": true,
                "value": {
                    "ok": true,
                    "asset_id": "hero.html",
                    "content": expected_gzip,
                    "content_type": "text/html",
                    "compressed": true
                }
            })
            .to_string(),
            json!({
                "protocol": EXT_IPC_PROTOCOL,
                "id": "r-cstore",
                "command": "content_store",
                "site_id": "acme",
                "node_id": "n1",
                "parameters": {
                    "key": "styles/app.css",
                    "content": "body { color: red;   margin: 0px; }",
                    "minify": true,
                    "ttl": 600
                }
            })
            .to_string(),
            json!({
                "rpc_reply": "valkey_fcall",
                "id": "r-cstore",
                "ok": true,
                "value": "OK"
            })
            .to_string(),
            json!({
                "rpc_reply": "valkey_fcall",
                "id": "r-cstore",
                "ok": true,
                "value": "OK"
            })
            .to_string(),
        ]
        .join("\n")
            + "\n";

        let mut reader = Cursor::new(stdin_lines.into_bytes());
        let mut out_buf = Vec::new();
        run_ipc_loop(&mut reader, &mut out_buf);

        let out_str = String::from_utf8(out_buf).unwrap();
        let frames: Vec<Value> = out_str
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();

        // Expected stdout sequence:
        // 0: rpc valkey_fcall GNODE_ASSET_STORE
        // 1: response r-store
        // 2: rpc valkey_fcall GNODE_ASSET_GET
        // 3: response r-get (auto-decompressed!)
        // 4: rpc valkey_fcall GNODE_CACHE_SET (content)
        // 5: rpc valkey_fcall GNODE_CACHE_SET (:meta)
        // 6: response r-cstore
        assert_eq!(frames.len(), 7, "frames: {:?}", frames);

        assert_eq!(frames[0]["rpc"], "valkey_fcall");
        assert_eq!(frames[0]["id"], "r-store");
        assert_eq!(frames[0]["read_only"], false);
        assert_eq!(frames[0]["function"], "GNODE_ASSET_STORE");
        assert_eq!(frames[0]["args"][0], "hero.html");
        assert_eq!(frames[0]["args"][2], "text/html");
        assert_eq!(frames[0]["args"][4], "acme");
        assert_eq!(frames[0]["args"][6], "true");

        assert_eq!(frames[1]["id"], "r-store");
        assert_eq!(frames[1]["status"], "ok");
        assert_eq!(frames[1]["result"]["asset_id"], "hero.html");

        assert_eq!(frames[2]["rpc"], "valkey_fcall");
        assert_eq!(frames[2]["function"], "GNODE_ASSET_GET");

        assert_eq!(frames[3]["id"], "r-get");
        assert_eq!(frames[3]["status"], "ok");
        assert_eq!(frames[3]["result"]["decompressed"], true);
        assert_eq!(frames[3]["result"]["content"], expected_minified);

        assert_eq!(frames[4]["rpc"], "valkey_fcall");
        assert_eq!(frames[4]["function"], "GNODE_CACHE_SET");
        assert_eq!(frames[4]["args"][0], "styles/app.css");
        // Minified CSS should be shorter than raw input
        assert!(frames[4]["args"][1].as_str().unwrap().len() < "body { color: red;   margin: 0px; }".len());

        assert_eq!(frames[5]["rpc"], "valkey_fcall");
        assert_eq!(frames[5]["function"], "GNODE_CACHE_SET");
        assert_eq!(frames[5]["args"][0], "styles/app.css:meta");

        assert_eq!(frames[6]["id"], "r-cstore");
        assert_eq!(frames[6]["status"], "ok");
        assert_eq!(frames[6]["result"]["stored"], true);
        assert_eq!(frames[6]["result"]["minified"], true);
    }

    // 5. detect_format / convert_format / register_format / list_formats (zero ValKey RPCs)
    #[test]
    fn test_format_detect_convert_register_and_list() {
        let mut worker = CmsWorker::new();
        let mut rpc = MockRpc::default();

        // List built-in formats
        let list_resp = worker.handle(&make_req("f-1", "list_formats", "s1", json!({})), &mut rpc);
        assert_eq!(list_resp["status"], "ok");
        let list = list_resp["result"].as_array().unwrap();
        assert!(list.len() >= 3);

        // Detect compact_json
        let det_resp = worker.handle(
            &make_req(
                "f-2",
                "detect_format",
                "s1",
                json!({ "message": r#"{"i":"cmd-1","c":"ping","p":{}}"# }),
            ),
            &mut rpc,
        );
        assert_eq!(det_resp["status"], "ok");
        assert_eq!(det_resp["result"]["format_name"], "compact_json");
        assert_eq!(det_resp["result"]["version"], "1.0.0");

        // Convert compact_json -> standard_json
        let conv_resp = worker.handle(
            &make_req(
                "f-3",
                "convert_format",
                "s1",
                json!({
                    "source_format": "compact_json",
                    "target_format": "standard_json",
                    "message": r#"{"i":"cmd-1","c":"ping","p":{"x":1},"s":"acme"}"#
                }),
            ),
            &mut rpc,
        );
        assert_eq!(conv_resp["status"], "ok");
        assert_eq!(conv_resp["result"]["id"], "cmd-1");
        assert_eq!(conv_resp["result"]["command"], "ping");
        assert_eq!(conv_resp["result"]["site_id"], "acme");
        assert_eq!(conv_resp["result"]["parameters"]["x"], 1);

        // Register a custom format with JSONSchema + semver and detect it
        let reg_resp = worker.handle(
            &make_req(
                "f-4",
                "register_format",
                "s1",
                json!({
                    "format_definition": {
                        "name": "cms_event",
                        "version": "1.2.0",
                        "schema": {
                            "type": "object",
                            "required": ["evt"],
                            "properties": { "evt": { "type": "string" } }
                        },
                        "patterns": [
                            { "pattern_type": "prefix", "pattern": "{\"evt\":", "confidence": 0.99 }
                        ]
                    }
                }),
            ),
            &mut rpc,
        );
        assert_eq!(reg_resp["status"], "ok");
        assert_eq!(reg_resp["result"]["format_name"], "cms_event");

        let det_custom = worker.handle(
            &make_req(
                "f-5",
                "detect_format",
                "s1",
                json!({ "message": r#"{"evt":"publish"}"# }),
            ),
            &mut rpc,
        );
        assert_eq!(det_custom["status"], "ok");
        assert_eq!(det_custom["result"]["format_name"], "cms_event");
        assert_eq!(det_custom["result"]["version"], "1.2.0");

        assert!(rpc.calls.is_empty(), "format commands must make zero ValKey RPCs");
    }

    // 6. gnode-ext-ipc-v1 protocol mismatch rejection
    #[test]
    fn test_protocol_mismatch_rejected() {
        let input = json!({
            "protocol": "gnode-ext-ipc-v999",
            "id": "bad-proto-1",
            "command": "render_string",
            "site_id": "site_a",
            "parameters": { "template": "hello" }
        })
        .to_string()
            + "\n";

        let mut reader = Cursor::new(input.into_bytes());
        let mut out = Vec::new();
        run_ipc_loop(&mut reader, &mut out);

        let resp: Value = serde_json::from_str(String::from_utf8(out).unwrap().trim()).unwrap();
        assert_eq!(resp["id"], "bad-proto-1");
        assert_eq!(resp["status"], "error");
        assert!(resp["error"]
            .as_str()
            .unwrap()
            .contains("unsupported protocol: gnode-ext-ipc-v999"));
    }

    // 7. End-to-end template_fragment + render_template + manifest_list read_only verification
    #[test]
    fn test_template_fragment_and_manifest_read_only_rpc() {
        let mut worker = CmsWorker::new();
        let mut rpc = MockRpc::with_replies(vec![
            Ok(json!("OK")), // template_fragment content
            Ok(json!("OK")), // template_fragment meta
            Ok(json!({"ok": true, "manifests": [], "count": 0})), // manifest_list
        ]);

        let frag_resp = worker.handle(
            &make_req(
                "t-1",
                "template_fragment",
                "shop",
                json!({
                    "template_id": "card.html",
                    "content": "<article>{{ title }}</article>",
                    "ttl": 1800
                }),
            ),
            &mut rpc,
        );
        assert_eq!(frag_resp["status"], "ok");
        assert_eq!(frag_resp["result"]["stored"], true);

        // Now render_template hits worker's in-memory Tera cache with ZERO extra RPCs!
        let render_resp = worker.handle(
            &make_req(
                "t-2",
                "render_template",
                "shop",
                json!({
                    "template_id": "card.html",
                    "variables": { "title": "Widget <1>" }
                }),
            ),
            &mut rpc,
        );
        assert_eq!(render_resp["status"], "ok");
        assert_eq!(
            render_resp["result"]["html"],
            "<article>Widget &lt;1&gt;</article>"
        );

        // manifest_list must emit read_only=true
        let mlist = worker.handle(&make_req("m-1", "manifest_list", "shop", json!({})), &mut rpc);
        assert_eq!(mlist["status"], "ok");
        assert_eq!(rpc.calls.len(), 3);
        assert_eq!(rpc.calls[2].1, true);
        assert_eq!(rpc.calls[2].2, "GNODE_ASSET_MANIFEST_LIST");
    }
}
