//! Host-mediated ValKey RPC over `gnode-ext-ipc-v1` bidirectional NDJSON.
//!
//! Because `gnode-daemon`'s `ExtensionSupervisor` launches workers with
//! `env_clear()` (zero ValKey credentials or sockets), this worker never
//! connects to ValKey directly. Instead, commands that require ValKey state
//! emit an NDJSON host-RPC request on `stdout` and await the host's reply on
//! `stdin`:
//!
//! - Worker -> Host (`stdout`):
//!   `{"rpc":"valkey_fcall","id":"<req_id>","read_only":false,"function":"GNODE_ASSET_STORE","keys":[],"args":[...]}`
//! - Host -> Worker (`stdin`):
//!   `{"rpc_reply":"valkey_fcall","id":"<req_id>","ok":true,"value":<json>}`
//!   or
//!   `{"rpc_reply":"valkey_fcall","id":"<req_id>","ok":false,"error":"..."}`

use std::io::{BufRead, Write};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Maximum NDJSON line size accepted on `stdin` (8 MiB) to prevent memory exhaustion.
pub const MAX_IPC_LINE_BYTES: usize = 8 * 1024 * 1024;

/// RPC method name for host-mediated ValKey FCALL execution.
pub const RPC_VALKEY_FCALL: &str = "valkey_fcall";

/// Outbound worker -> host RPC request frame.
#[derive(Debug, Clone, Serialize)]
pub struct ValkeyFcallRequest<'a> {
    pub rpc: &'static str,
    pub id: &'a str,
    pub read_only: bool,
    pub function: &'a str,
    pub keys: &'a [&'a str],
    pub args: &'a [&'a str],
}

/// Inbound host -> worker RPC reply frame.
#[derive(Debug, Clone, Deserialize)]
pub struct ValkeyFcallReply {
    #[serde(default)]
    pub rpc_reply: String,
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub ok: bool,
    #[serde(default)]
    pub value: Option<Value>,
    #[serde(default)]
    pub error: Option<String>,
}

/// Abstract host-RPC channel so command handlers work identically over live
/// `stdin`/`stdout` pipes and deterministic in-memory unit-test mocks.
pub trait ValkeyRpc {
    fn fcall(
        &mut self,
        req_id: &str,
        read_only: bool,
        function: &str,
        keys: &[&str],
        args: &[&str],
    ) -> Result<Value, String>;

    /// Execute a ValKey FCALL and normalize its reply to a string (JSON objects
    /// or arrays are serialized; string replies are returned verbatim).
    fn fcall_string(
        &mut self,
        req_id: &str,
        read_only: bool,
        function: &str,
        keys: &[&str],
        args: &[&str],
    ) -> Result<String, String> {
        let val = self.fcall(req_id, read_only, function, keys, args)?;
        match val {
            Value::String(s) => Ok(s),
            Value::Null => Err(format!("ValKey function {} returned null", function)),
            other => serde_json::to_string(&other)
                .map_err(|e| format!("failed to stringify {} reply: {}", function, e)),
        }
    }
}

/// Read a single `\n`-delimited UTF-8 line without exceeding `max_bytes`.
pub fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<String>, String> {
    let mut buf = Vec::new();
    loop {
        let available = reader
            .fill_buf()
            .map_err(|e| format!("stdin read error: {}", e))?;
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            return String::from_utf8(buf)
                .map(Some)
                .map_err(|e| format!("stdin invalid UTF-8: {}", e));
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            if buf.len().saturating_add(pos) > max_bytes {
                return Err(format!("IPC frame exceeds {} byte limit", max_bytes));
            }
            buf.extend_from_slice(&available[..pos]);
            reader.consume(pos + 1);
            if buf.ends_with(b"\r") {
                buf.pop();
            }
            return String::from_utf8(buf)
                .map(Some)
                .map_err(|e| format!("stdin invalid UTF-8: {}", e));
        }
        let chunk_len = available.len();
        if buf.len().saturating_add(chunk_len) > max_bytes {
            return Err(format!("IPC frame exceeds {} byte limit", max_bytes));
        }
        buf.extend_from_slice(available);
        reader.consume(chunk_len);
    }
}

/// Bidirectional NDJSON host-RPC implementation over generic `BufRead` + `Write`.
pub struct StdioValkeyRpc<'a, R: BufRead, W: Write> {
    reader: &'a mut R,
    writer: &'a mut W,
}

impl<'a, R: BufRead, W: Write> StdioValkeyRpc<'a, R, W> {
    pub fn new(reader: &'a mut R, writer: &'a mut W) -> Self {
        Self { reader, writer }
    }
}

impl<R: BufRead, W: Write> ValkeyRpc for StdioValkeyRpc<'_, R, W> {
    fn fcall(
        &mut self,
        req_id: &str,
        read_only: bool,
        function: &str,
        keys: &[&str],
        args: &[&str],
    ) -> Result<Value, String> {
        let frame = ValkeyFcallRequest {
            rpc: RPC_VALKEY_FCALL,
            id: req_id,
            read_only,
            function,
            keys,
            args,
        };
        let encoded = serde_json::to_string(&frame)
            .map_err(|e| format!("failed to encode valkey_fcall RPC: {}", e))?;
        writeln!(self.writer, "{}", encoded)
            .and_then(|()| self.writer.flush())
            .map_err(|e| format!("failed to write valkey_fcall RPC: {}", e))?;

        loop {
            let line = match read_bounded_line(self.reader, MAX_IPC_LINE_BYTES)? {
                Some(l) => l,
                None => {
                    return Err(format!(
                        "host closed stdin while awaiting rpc_reply for {} (id={})",
                        function, req_id
                    ))
                }
            };
            if line.trim().is_empty() {
                continue;
            }
            let reply: ValkeyFcallReply = serde_json::from_str(&line)
                .map_err(|e| format!("malformed host rpc_reply JSON: {}", e))?;
            if reply.rpc_reply != RPC_VALKEY_FCALL {
                return Err(format!(
                    "unexpected rpc_reply type {:?} (expected {:?})",
                    reply.rpc_reply, RPC_VALKEY_FCALL
                ));
            }
            if !reply.id.is_empty() && !req_id.is_empty() && reply.id != req_id {
                return Err(format!(
                    "rpc_reply id mismatch: got {:?}, expected {:?}",
                    reply.id, req_id
                ));
            }
            if reply.ok {
                return Ok(reply.value.unwrap_or(Value::Null));
            }
            return Err(reply
                .error
                .unwrap_or_else(|| format!("host valkey_fcall {} failed", function)));
        }
    }
}
