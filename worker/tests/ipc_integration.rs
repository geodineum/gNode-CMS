//! Live subprocess stdin/stdout NDJSON integration tests for `gnode-cms-worker`.
//!
//! Spawns the compiled `gnode-cms-worker` binary with `Command::env_clear()`
//! (mirroring `gnode-daemon`'s `ExtensionSupervisor`) and exercises the full
//! `gnode-ext-ipc-v1` protocol including bidirectional `valkey_fcall` host RPCs.

use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};

use serde_json::{json, Value};

fn spawn_worker() -> std::process::Child {
    Command::new(env!("CARGO_BIN_EXE_gnode-cms-worker"))
        .env_clear()
        .env("GNODE_EXT_NAME", "cms")
        .env("GNODE_EXT_PROTOCOL", "gnode-ext-ipc-v1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("failed to spawn gnode-cms-worker binary")
}

fn send_json(stdin: &mut impl Write, val: &Value) {
    writeln!(stdin, "{}", serde_json::to_string(val).unwrap()).unwrap();
    stdin.flush().unwrap();
}

fn recv_json(reader: &mut impl BufRead) -> Value {
    let mut line = String::new();
    let n = reader.read_line(&mut line).unwrap();
    assert!(n > 0, "worker closed stdout unexpectedly");
    serde_json::from_str(&line).unwrap()
}

#[test]
fn subprocess_pure_compute_and_security_guards() {
    let mut child = spawn_worker();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    // 1. render_string with HTML autoescaping
    send_json(
        &mut stdin,
        &json!({
            "protocol": "gnode-ext-ipc-v1",
            "id": "sub-1",
            "command": "render_string",
            "site_id": "alpha",
            "node_id": "n1",
            "parameters": {
                "template": "<p>{{ user }}</p>",
                "variables": { "user": "<img src=x onerror=alert(1)>" }
            }
        }),
    );
    let r1 = recv_json(&mut stdout);
    assert_eq!(r1["id"], "sub-1");
    assert_eq!(r1["status"], "ok");
    let html = r1["result"]["html"].as_str().unwrap();
    assert!(html.contains("&lt;img"));
    assert!(!html.contains("<img"));

    // 2. get_env blocked even with GNODE_EXT_NAME in env
    send_json(
        &mut stdin,
        &json!({
            "protocol": "gnode-ext-ipc-v1",
            "id": "sub-2",
            "command": "render_string",
            "site_id": "alpha",
            "node_id": "n1",
            "parameters": { "template": "{{ get_env(name='GNODE_EXT_NAME') }}" }
        }),
    );
    let r2 = recv_json(&mut stdout);
    assert_eq!(r2["id"], "sub-2");
    assert_eq!(r2["status"], "error");
    assert!(r2["error"].as_str().unwrap().contains("get_env"));

    // 3. range() cap enforced
    send_json(
        &mut stdin,
        &json!({
            "protocol": "gnode-ext-ipc-v1",
            "id": "sub-3",
            "command": "render_string",
            "site_id": "alpha",
            "node_id": "n1",
            "parameters": { "template": "{% for i in range(end=10001) %}{{ i }}{% endfor %}" }
        }),
    );
    let r3 = recv_json(&mut stdout);
    assert_eq!(r3["id"], "sub-3");
    assert_eq!(r3["status"], "error");
    assert!(r3["error"].as_str().unwrap().contains("exceeds maximum allowed"));

    // 4. detect_format + convert_format pure compute
    send_json(
        &mut stdin,
        &json!({
            "protocol": "gnode-ext-ipc-v1",
            "id": "sub-4",
            "command": "detect_format",
            "site_id": "alpha",
            "node_id": "n1",
            "parameters": { "message": r#"{"i":"42","c":"ping","p":{}}"# }
        }),
    );
    let r4 = recv_json(&mut stdout);
    assert_eq!(r4["status"], "ok");
    assert_eq!(r4["result"]["format_name"], "compact_json");

    send_json(
        &mut stdin,
        &json!({
            "protocol": "gnode-ext-ipc-v1",
            "id": "sub-5",
            "command": "convert_format",
            "site_id": "alpha",
            "node_id": "n1",
            "parameters": {
                "source_format": "compact_json",
                "target_format": "standard_json",
                "message": r#"{"i":"42","c":"ping","p":{"k":"v"}}"#
            }
        }),
    );
    let r5 = recv_json(&mut stdout);
    assert_eq!(r5["status"], "ok");
    assert_eq!(r5["result"]["id"], "42");
    assert_eq!(r5["result"]["command"], "ping");
    assert_eq!(r5["result"]["parameters"]["k"], "v");

    // 5. Protocol mismatch rejected cleanly without killing worker
    send_json(
        &mut stdin,
        &json!({
            "protocol": "gnode-ext-ipc-v2",
            "id": "sub-6",
            "command": "list_formats",
            "site_id": "alpha",
            "node_id": "n1",
            "parameters": {}
        }),
    );
    let r6 = recv_json(&mut stdout);
    assert_eq!(r6["id"], "sub-6");
    assert_eq!(r6["status"], "error");
    assert!(r6["error"].as_str().unwrap().contains("unsupported protocol"));

    drop(stdin);
    let status = child.wait().unwrap();
    assert!(status.success());
}

#[test]
fn subprocess_bidirectional_valkey_rpc_and_tenant_isolation() {
    let mut child = spawn_worker();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    // 1. asset_store with CSS minification -> worker emits valkey_fcall -> host replies
    send_json(
        &mut stdin,
        &json!({
            "protocol": "gnode-ext-ipc-v1",
            "id": "rpc-1",
            "command": "asset_store",
            "site_id": "tenant_a",
            "node_id": "n1",
            "parameters": {
                "key": "main.css",
                "content": "body { color: #ff0000;   padding: 0px; }",
                "minify": true
            }
        }),
    );
    let fcall = recv_json(&mut stdout);
    assert_eq!(fcall["rpc"], "valkey_fcall");
    assert_eq!(fcall["id"], "rpc-1");
    assert_eq!(fcall["read_only"], false);
    assert_eq!(fcall["function"], "GNODE_ASSET_STORE");
    let stored_css = fcall["args"][1].as_str().unwrap().to_string();
    assert!(stored_css.len() < "body { color: #ff0000;   padding: 0px; }".len());

    send_json(
        &mut stdin,
        &json!({
            "rpc_reply": "valkey_fcall",
            "id": "rpc-1",
            "ok": true,
            "value": { "ok": true, "asset_id": "main.css", "size": stored_css.len() }
        }),
    );
    let resp1 = recv_json(&mut stdout);
    assert_eq!(resp1["id"], "rpc-1");
    assert_eq!(resp1["status"], "ok");
    assert_eq!(resp1["result"]["asset_id"], "main.css");

    // 2. render_template cold hydration + tenant isolation between tenant_a and tenant_b
    send_json(
        &mut stdin,
        &json!({
            "protocol": "gnode-ext-ipc-v1",
            "id": "rpc-2",
            "command": "render_template",
            "site_id": "tenant_a",
            "node_id": "n1",
            "parameters": {
                "template_id": "home.html",
                "variables": { "who": "Alice" }
            }
        }),
    );
    // Worker requests template:home.html for tenant_a
    let hydrate_a = recv_json(&mut stdout);
    assert_eq!(hydrate_a["rpc"], "valkey_fcall");
    assert_eq!(hydrate_a["function"], "GNODE_CACHE_GET");
    assert_eq!(hydrate_a["args"][0], "template:home.html");
    assert_eq!(hydrate_a["args"][1], "tenant_a");

    send_json(
        &mut stdin,
        &json!({
            "rpc_reply": "valkey_fcall",
            "id": "rpc-2",
            "ok": true,
            "value": "<h1>Tenant A: {{ who }}</h1>"
        }),
    );
    let resp2 = recv_json(&mut stdout);
    assert_eq!(resp2["status"], "ok");
    assert_eq!(resp2["result"]["html"], "<h1>Tenant A: Alice</h1>");

    // Now tenant_b asks for the SAME template_id "home.html" — must NOT see tenant_a's cached copy!
    send_json(
        &mut stdin,
        &json!({
            "protocol": "gnode-ext-ipc-v1",
            "id": "rpc-3",
            "command": "render_template",
            "site_id": "tenant_b",
            "node_id": "n1",
            "parameters": {
                "template_id": "home.html",
                "variables": { "who": "Bob" }
            }
        }),
    );
    let hydrate_b = recv_json(&mut stdout);
    assert_eq!(hydrate_b["rpc"], "valkey_fcall");
    assert_eq!(hydrate_b["args"][1], "tenant_b");

    send_json(
        &mut stdin,
        &json!({
            "rpc_reply": "valkey_fcall",
            "id": "rpc-3",
            "ok": true,
            "value": "<h1>Tenant B: {{ who }}</h1>"
        }),
    );
    let resp3 = recv_json(&mut stdout);
    assert_eq!(resp3["status"], "ok");
    assert_eq!(resp3["result"]["html"], "<h1>Tenant B: Bob</h1>");

    // 3. serve_fragment via host RPC returns HTML + ETag + HX-Trigger header
    send_json(
        &mut stdin,
        &json!({
            "protocol": "gnode-ext-ipc-v1",
            "id": "rpc-4",
            "command": "serve_fragment",
            "site_id": "tenant_a",
            "node_id": "n1",
            "parameters": { "key": "nav", "hx_trigger": "navLoaded" }
        }),
    );
    let frag_rpc = recv_json(&mut stdout);
    assert_eq!(frag_rpc["rpc"], "valkey_fcall");
    assert_eq!(frag_rpc["function"], "GNODE_CACHE_GET");
    send_json(
        &mut stdin,
        &json!({
            "rpc_reply": "valkey_fcall",
            "id": "rpc-4",
            "ok": true,
            "value": "<nav>Menu</nav>"
        }),
    );
    let resp4 = recv_json(&mut stdout);
    assert_eq!(resp4["status"], "ok");
    assert_eq!(resp4["result"]["html"], "<nav>Menu</nav>");
    assert_eq!(resp4["result"]["headers"]["HX-Trigger"], "navLoaded");
    assert!(resp4["result"]["headers"]["ETag"].is_string());

    drop(stdin);
    let status = child.wait().unwrap();
    assert!(status.success());
}
