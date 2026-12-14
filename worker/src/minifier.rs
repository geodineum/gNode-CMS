//! Content minification & compression for `gnode-cms-worker`.
//!
//! Mirrors gNode's `content_minifier.rs` and `content_compressor.rs` with zero
//! `unsafe` Rust:
//! - HTML: pure-Rust state machine preserving `<pre>`, `<code>`, `<textarea>`,
//!   `<script>`, `<style>`, and IE conditional comments while stripping standard
//!   HTML comments and collapsing redundant whitespace.
//! - CSS: AST-based minification via `lightningcss`.
//! - JS: semantic-preserving minification via `minifier`.
//! - JSON: parse + compact re-serialization via `serde_json`.
//! - Compression: gzip (`flate2`) + base64 (`base64` 0.13) with smart threshold
//!   and already-compressed MIME checks.

use std::io::Read;
use std::time::Instant;

use flate2::read::{GzDecoder, GzEncoder};
use flate2::Compression;
use thiserror::Error;

/// Maximum content size accepted for minification or compression (100 MiB).
const MAX_CONTENT_SIZE: usize = 100 * 1024 * 1024;
/// Minimum content size worth gzip-compressing.
const MIN_COMPRESSION_SIZE: usize = 200;

/// Errors returned by minification routines.
#[derive(Debug, Error)]
pub enum MinifyError {
    #[error("CSS minification failed: {0}")]
    Css(String),

    #[error("JSON minification failed: {0}")]
    Json(String),
}

/// Statistics describing a minification pass.
#[derive(Debug, Clone)]
pub struct MinifyStats {
    #[allow(dead_code)]
    pub original_size: usize,
    pub minified_size: usize,
    #[allow(dead_code)]
    pub reduction_bytes: usize,
    pub reduction_ratio: f64,
    #[allow(dead_code)]
    pub duration_ms: u64,
}

impl MinifyStats {
    pub fn new(original_size: usize, minified_size: usize, duration_ms: u64) -> Self {
        let reduction_bytes = original_size.saturating_sub(minified_size);
        let reduction_ratio = if original_size > 0 {
            reduction_bytes as f64 / original_size as f64
        } else {
            0.0
        };
        Self {
            original_size,
            minified_size,
            reduction_bytes,
            reduction_ratio,
            duration_ms,
        }
    }
}

/// Auto-detect content MIME type from key extension or content prefix.
pub fn auto_detect_content_type(key: &str, content: &str) -> String {
    if key.ends_with(".html") || key.ends_with(".htm") || content.trim_start().starts_with('<') {
        "text/html".to_string()
    } else if key.ends_with(".js") {
        "application/javascript".to_string()
    } else if key.ends_with(".css") {
        "text/css".to_string()
    } else if key.ends_with(".json") || content.trim_start().starts_with('{') {
        "application/json".to_string()
    } else {
        "text/plain".to_string()
    }
}

/// Minify content according to MIME type, falling back to the original content
/// if parsing or minification fails.
pub fn minify_safe(content: &str, content_type: &str) -> (String, MinifyStats) {
    let start = Instant::now();
    let original_size = content.len();

    if original_size > MAX_CONTENT_SIZE || content.is_empty() {
        let duration_ms = start.elapsed().as_millis() as u64;
        return (
            content.to_owned(),
            MinifyStats::new(original_size, original_size, duration_ms),
        );
    }

    let result = match content_type {
        "text/html" | "application/xhtml+xml" => Ok(minify_html(content)),
        "text/css" => minify_css(content),
        "application/javascript" | "text/javascript" | "application/x-javascript" => {
            Ok(minify_js(content))
        }
        "application/json" => minify_json(content),
        _ => Ok(content.to_owned()),
    };

    let duration_ms = start.elapsed().as_millis() as u64;
    match result {
        Ok(minified) => {
            let stats = MinifyStats::new(original_size, minified.len(), duration_ms);
            (minified, stats)
        }
        Err(_) => (
            content.to_owned(),
            MinifyStats::new(original_size, original_size, duration_ms),
        ),
    }
}

/// Pure-Rust UTF-8-safe HTML minifier preserving `<pre>`, `<code>`, `<textarea>`,
/// `<script>`, and `<style>` blocks verbatim.
pub fn minify_html(content: &str) -> String {
    let bytes = content.as_bytes();
    let len = bytes.len();
    let mut out = String::with_capacity(len);
    let mut i = 0usize;
    let mut in_tag = false;
    let mut quote: Option<u8> = None;
    let mut preserve_tag: Option<&'static str> = None;
    let mut pending_space = false;

    const PRESERVE_TAGS: [&str; 5] = ["pre", "code", "textarea", "script", "style"];

    while i < len {
        if let Some(tag) = preserve_tag {
            if bytes[i] == b'<' && i + 2 + tag.len() < len && bytes[i + 1] == b'/' {
                let cand = &bytes[i + 2..];
                if cand.len() > tag.len()
                    && cand[..tag.len()].eq_ignore_ascii_case(tag.as_bytes())
                    && matches!(cand[tag.len()], b'>' | b' ' | b'\t' | b'\r' | b'\n')
                {
                    preserve_tag = None;
                }
            }
            if preserve_tag.is_some() {
                let ch = content[i..].chars().next().unwrap();
                out.push(ch);
                i += ch.len_utf8();
                continue;
            }
        }

        if !in_tag && content[i..].starts_with("<!--") && !content[i..].starts_with("<!--[") {
            if let Some(end_rel) = content[i + 4..].find("-->") {
                i += 4 + end_rel + 3;
                continue;
            }
        }

        if in_tag {
            let b = bytes[i];
            if let Some(q) = quote {
                let ch = content[i..].chars().next().unwrap();
                out.push(ch);
                i += ch.len_utf8();
                if b == q {
                    quote = None;
                }
                continue;
            }
            if b == b'"' || b == b'\'' {
                if pending_space && !out.ends_with('=') && !out.ends_with('<') {
                    out.push(' ');
                }
                pending_space = false;
                quote = Some(b);
                out.push(b as char);
                i += 1;
                continue;
            }
            if b.is_ascii_whitespace() {
                pending_space = true;
                i += 1;
                continue;
            }
            if b == b'>' {
                pending_space = false;
                in_tag = false;
                out.push('>');
                i += 1;
                continue;
            }
            if pending_space
                && !out.ends_with('<')
                && !out.ends_with('=')
                && b != b'='
                && b != b'/'
            {
                out.push(' ');
            }
            pending_space = false;
            let ch = content[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
            continue;
        }

        let b = bytes[i];
        if b == b'<' {
            if pending_space && !out.is_empty() && !out.ends_with('>') {
                out.push(' ');
            }
            pending_space = false;
            in_tag = true;
            let after_bytes = &bytes[i + 1..];
            for &pt in &PRESERVE_TAGS {
                if after_bytes.len() > pt.len()
                    && after_bytes[..pt.len()].eq_ignore_ascii_case(pt.as_bytes())
                    && matches!(after_bytes[pt.len()], b'>' | b' ' | b'\t' | b'\r' | b'\n')
                {
                    if let Some(gt) = after_bytes.iter().position(|&b| b == b'>') {
                        let open_slice = &content[i..i + 1 + gt + 1];
                        out.push_str(open_slice);
                        i += 1 + gt + 1;
                        in_tag = false;
                        if !open_slice.trim_end_matches('>').trim_end().ends_with('/') {
                            preserve_tag = Some(pt);
                        }
                    }
                    break;
                }
            }
            if in_tag {
                out.push('<');
                i += 1;
            }
            continue;
        }

        if b.is_ascii_whitespace() {
            pending_space = true;
            i += 1;
            continue;
        }

        if pending_space && !out.is_empty() && !out.ends_with('>') {
            out.push(' ');
        }
        pending_space = false;
        let ch = content[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }

    out.trim().to_string()
}

/// AST-based CSS minification using `lightningcss`.
pub fn minify_css(content: &str) -> Result<String, MinifyError> {
    use lightningcss::stylesheet::{MinifyOptions, ParserOptions, PrinterOptions, StyleSheet};

    let mut stylesheet = StyleSheet::parse(content, ParserOptions::default())
        .map_err(|e| MinifyError::Css(format!("Parse error: {:?}", e)))?;

    stylesheet
        .minify(MinifyOptions::default())
        .map_err(|e| MinifyError::Css(format!("Minification error: {:?}", e)))?;

    let result = stylesheet
        .to_css(PrinterOptions {
            minify: true,
            ..Default::default()
        })
        .map_err(|e| MinifyError::Css(format!("Serialization error: {:?}", e)))?;

    Ok(result.code)
}

/// Semantic-preserving JS minification using `minifier`.
pub fn minify_js(content: &str) -> String {
    minifier::js::minify(content).to_string()
}

/// JSON whitespace compaction via `serde_json`.
pub fn minify_json(content: &str) -> Result<String, MinifyError> {
    let value: serde_json::Value =
        serde_json::from_str(content).map_err(|e| MinifyError::Json(e.to_string()))?;
    serde_json::to_string(&value).map_err(|e| MinifyError::Json(e.to_string()))
}

/// Validate that a CSS string parses cleanly under `lightningcss`.
#[cfg(test)]
pub fn validate_css(content: &str) -> bool {
    use lightningcss::stylesheet::{ParserOptions, StyleSheet};
    StyleSheet::parse(content, ParserOptions::default()).is_ok()
}

// ============================================================================
// Compression (gzip + base64)
// ============================================================================

#[derive(Debug, Error)]
pub enum CompressionError {
    #[error("Compression failed: {0}")]
    Compression(String),

    #[error("Decompression failed: {0}")]
    Decompression(String),

    #[error("Base64 decoding failed: {0}")]
    Base64Decode(String),

    #[error("Content too large (limit: {limit} bytes, actual: {actual} bytes)")]
    ContentTooLarge { limit: usize, actual: usize },
}

#[derive(Debug, Clone)]
pub struct CompressionStats {
    #[allow(dead_code)]
    pub original_size: usize,
    pub compressed_size: usize,
    pub compression_ratio: f64,
    #[allow(dead_code)]
    pub duration_ms: u64,
    pub algorithm: String,
}

impl CompressionStats {
    pub fn new(original_size: usize, compressed_size: usize, duration_ms: u64) -> Self {
        let compression_ratio = if original_size > 0 {
            original_size.saturating_sub(compressed_size) as f64 / original_size as f64
        } else {
            0.0
        };
        Self {
            original_size,
            compressed_size,
            compression_ratio,
            duration_ms,
            algorithm: "gzip".to_string(),
        }
    }
}

pub fn compress_gzip(content: &[u8]) -> Result<Vec<u8>, CompressionError> {
    if content.len() > MAX_CONTENT_SIZE {
        return Err(CompressionError::ContentTooLarge {
            limit: MAX_CONTENT_SIZE,
            actual: content.len(),
        });
    }
    let mut encoder = GzEncoder::new(content, Compression::best());
    let mut compressed = Vec::new();
    encoder
        .read_to_end(&mut compressed)
        .map_err(|e| CompressionError::Compression(e.to_string()))?;
    Ok(compressed)
}

pub fn decompress_gzip(compressed: &[u8]) -> Result<Vec<u8>, CompressionError> {
    let mut decoder = GzDecoder::new(compressed);
    let mut decompressed = Vec::new();
    decoder
        .read_to_end(&mut decompressed)
        .map_err(|e| CompressionError::Decompression(e.to_string()))?;
    Ok(decompressed)
}

pub fn compress_and_encode(content: &str) -> Result<(String, CompressionStats), CompressionError> {
    let start = Instant::now();
    let original_size = content.len();
    if original_size < MIN_COMPRESSION_SIZE {
        let duration_ms = start.elapsed().as_millis() as u64;
        return Ok((
            content.to_owned(),
            CompressionStats::new(original_size, original_size, duration_ms),
        ));
    }

    let compressed = compress_gzip(content.as_bytes())?;
    let compressed_size = compressed.len();
    let encoded = base64::encode(&compressed);
    let duration_ms = start.elapsed().as_millis() as u64;
    Ok((
        encoded,
        CompressionStats::new(original_size, compressed_size, duration_ms),
    ))
}

pub fn decode_and_decompress(encoded_compressed: &str) -> Result<String, CompressionError> {
    let compressed = base64::decode(encoded_compressed)
        .map_err(|e| CompressionError::Base64Decode(e.to_string()))?;
    let decompressed = decompress_gzip(&compressed)?;
    String::from_utf8(decompressed)
        .map_err(|e| CompressionError::Decompression(format!("UTF-8 conversion failed: {}", e)))
}

pub fn compress_smart(
    content: &str,
    content_type: &str,
) -> Result<(String, bool, CompressionStats), CompressionError> {
    let start = Instant::now();
    let original_size = content.len();

    if original_size < MIN_COMPRESSION_SIZE || is_already_compressed(content_type) {
        let duration_ms = start.elapsed().as_millis() as u64;
        return Ok((
            content.to_owned(),
            false,
            CompressionStats::new(original_size, original_size, duration_ms),
        ));
    }

    let (encoded, stats) = compress_and_encode(content)?;
    if stats.compression_ratio < 0.10 {
        let duration_ms = start.elapsed().as_millis() as u64;
        return Ok((
            content.to_owned(),
            false,
            CompressionStats::new(original_size, original_size, duration_ms),
        ));
    }

    Ok((encoded, true, stats))
}

fn is_already_compressed(content_type: &str) -> bool {
    matches!(
        content_type,
        "image/jpeg"
            | "image/jpg"
            | "image/png"
            | "image/gif"
            | "image/webp"
            | "video/mp4"
            | "video/webm"
            | "audio/mp3"
            | "audio/ogg"
            | "application/zip"
            | "application/gzip"
            | "application/x-gzip"
            | "application/x-bzip2"
            | "application/x-7z-compressed"
    )
}
