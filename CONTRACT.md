# gNode-CMS — Integration Contract

> CH1 default companion extension. Source of truth = code in this repo; keep
> this + `CONTRACT.scn.md` in sync with any change to `extension.yaml`, the four
> handlers, or `gnode_asset.lua`. Those four files are signed: a change to any of them
> requires a re-sign. `config_schema.yaml` and the docs are not signed.

**Role:** Signed Rust extension compiled into the gNode daemon (its Lua library is loaded into ValKey). Provides Content Management System capabilities — template rendering, content storage/caching, asset bundling, and message-format registration — exposed as **19 registered daemon commands** across four handler families (`src/handlers/{template,content,asset,format}.rs`). State lives entirely in ValKey; the extension itself is a stateless command dispatcher.

`name: cms` · `version: 2.0.0` · `rust_feature: cms` · `enabled: true` · `lua_libraries: [gnode_asset]` · `handler_files`: the four handlers (extension.yaml). No `tier:` field — tier is resolved by the daemon, not declared in the manifest. Ships as the default extension with gNode; serves as the reference implementation for the gNode extension system.

Discovery: gNode's `build.rs` verifies and stages every signed extension found under `GNODE_EXT_DIR` (one subdirectory per extension). `GNODE_EXT_CMS_PATH` only re-triggers a build; there is no sibling-clone lookup. Verify a checkout with `gnode-daemon verify-extension <dir>`.

**Which handler answers.** The daemon prefers the async handler of a command on both lanes; the replies below are the async shapes, and every async reply of a template or content command also carries `async: true`. The sync handlers (used only where no async handler is registered) differ where noted. Every command is also registered under its upper-case name (`RENDER_TEMPLATE`, `CONTENT_STORE`, `ASSET_STORE`, `MANIFEST_SET`, `REGISTER_FORMAT`, …) in the async table.

---

## 1. PROVIDES

19 commands registered into the daemon's command dispatcher at init via each handler's `register()` (`register()` in each handler file). Each command is invoked through the daemon's normal command path; parameters arrive as a JSON object (`Command{id, parameters}`), results are `CommandResult` (`{success(Value)|error(String)|success_json(String)}`, `CommandResult` in the daemon's handler types).

### 1.1 Template commands (`src/handlers/template.rs`)

| Command | Required params | Optional params | Returns |
|---|---|---|---|
| `render_template` | `template_id: string` (registered earlier by `template_fragment`) | `variables: object`, `cache_output: bool` (also caches the output at `{site_id}:cache:template:{template_id}:output` for a fixed 3600 s) | `{status:"ok", html:string, template_id:string, cached:bool}` (`handle_render_template_async`) |
| `render_string` | `template: string` (ad-hoc Tera source) | `variables: object` | `{status:"ok", html:string}` — renders an unregistered template string with an ephemeral Tera instance; `Lane::Concurrent`, async-capable (`handle_render_string_async`) |
| `serve_fragment` | `key: string` (a cache key, read with `GNODE_CACHE_GET`) | `hx_trigger: string`, `cache_control: string` | `{status:"ok", html:string, headers:object, key:string}`; headers: `Content-Type: text/html; charset=utf-8`, `Cache-Control` (default `public, max-age=31536000, immutable`), weak hash `ETag`, `HX-Trigger` when given (`handle_serve_fragment_async`) |

### 1.2 Content commands (`src/handlers/content.rs`)

| Command | Required params | Optional params (defaults) | Returns |
|---|---|---|---|
| `content_store` | `key: string`, `content: string` | `content_type: string` (auto-detected from key/content when absent), `ttl: u64=3600`, `minify: bool=false`; `gzip` and `headers` are honoured by the sync handler only | `{stored:bool, key, content_type, original_size:int, stored_size:int, minified:bool, ttl:u64, async:true}` (sync adds `compressed:bool`) |
| `content_retrieve` | `key: string` | — (decompression follows the stored metadata) | `{content:string, key, retrieved_at:number, metadata?:object, async:true}` (sync adds `headers?:object`) |
| `template_fragment` | `template_id: string`, `content: string` | `variables: object` (sync only), `ttl: u64=7200` | `{stored:bool, template_id, dependencies:[string], registered_in_topology:bool, ttl:u64, async:true}`; `registered_in_topology` is always `true`, kept for wire compatibility, and does not mean topology registration |
| `asset_bundle` | `bundle_id: string`, `assets: [string]` (cache keys) | `bundle_type: string` (`js\|css\|mixed`, async default `mixed`; the sync handler requires it), `minify: bool`, `ttl: u64` (async default 3600; sync 14400) | async: `{bundled:bool, bundle_id, bundle_type, assets_bundled:int, assets_failed:int, original_size:int, stored_size:int, minified:bool, ttl:u64, async:true}`; sync: `{bundled, bundle_id, assets_included:[string], original_size, bundled_size, compression_ratio:float, ttl}` |

`template_fragment` registers the template with the daemon's Tera engine and stores its body; include dependencies go into a daemon-local template graph, and a circular include is refused. `asset_bundle` concatenates cache entries (`GNODE_CACHE_GET`); it is not the manifest bundle of §1.3.

### 1.3 Asset & manifest commands (`src/handlers/asset.rs`)

The async handlers delegate to the sync ones over a pooled connection (no `async` field in the reply).

| Command | Required params | Optional params (defaults) | Returns |
|---|---|---|---|
| `asset_store` | `key: string`, `content: string` | `content_type: string`, `ttl: u64=0` (0 = no expiry; the meta HASH gets the same TTL), `minify: bool`, `gzip: bool`, `version: string=1` | `{ok:bool, asset_id:string, key, size:int, content_type:string, etag:string, version, stored_at:int}` |
| `asset_get` | `key: string` | `decompress: bool=true` | `{ok:bool, asset_id, content:string, content_type, size:int, version:string, etag:string, compressed:bool, stored_at:int, updated_at:int, decompressed?:bool}` |
| `asset_delete` | `key: string` | — | `{ok:bool, deleted:bool, asset_id}` |
| `asset_list` | — | `content_type: string`, `cursor: string=0`, `count: u64=100` | `{ok:bool, assets:[{id, content_type, size:int, stored_at:int, version, etag, compressed:bool}], count:int, cursor:string, has_more:bool}` (SCAN cursor; no consistency if keys change mid-iteration) |
| `manifest_set` | `manifest_id: string`, `manifest: {layout:string}` (`layout` is required; conventionally `cube`, `tesseract`, `grid` or `custom`, not validated) | manifest also: `type: string=inline` (conventionally `inline`, `reference`, `hybrid`; not validated), `version: string=1.0.0`, `slot_count:int`, `slots:array`, `sections:object`, `build_options:object` | `{ok:bool, manifest_id, updated:bool, layout:string, slot_count:int, stored_at:int}` |
| `manifest_get` | `manifest_id: string` | — | `{ok:bool, manifest:{id, type, version, layout, slot_count, slots, sections, build_options, created_at, updated_at}}` |
| `manifest_delete` | `manifest_id: string` | — | `{ok:bool, deleted:bool, manifest_id}`; also deletes the manifest's built bundle (`{site_id}:gnode:bundle:{manifest_id}` and `:meta`) and its index entry |
| `manifest_list` | — | — | `{ok:bool, manifests:[{id, layout, slot_count, version, updated_at}], count:int}` |

### 1.4 Format commands (`src/handlers/format.rs`)

| Command | Required params | Optional params (defaults) | Returns |
|---|---|---|---|
| `register_format` | `format_definition: object` | — | `{status:"registered", format_name:string}` (async adds `async:true`); the definition is persisted to ValKey through the format processor under the daemon's topology namespace (a persist failure only logs a warning) |
| `list_formats` | — | — | `array` of format-definition objects (deterministic) |
| `detect_format` | `message: string` | — | `{format_name:string, version:string, confidence:number[0.0-1.0]}` |
| `convert_format` | `source_format: string`, `target_format: string`, `message: string` | `source_version: string=1.0.0`, `target_version: string=1.0.0` | `object` (converted message in target format) |

---

## 2. CONSUMES / REQUIRES

| Dependency | From component | Expected form | Evidence |
|---|---|---|---|
| `GNODE_ASSET_*` Lua functions | ValKey (gnode_asset.lua) | FCALL: `STORE/GET/DELETE/LIST`, `MANIFEST_SET/GET/DELETE/LIST` — see §3.1 | `src/handlers/asset.rs`; `functions/gnode_asset.lua` |
| `GNODE_CACHE_SET` / `GNODE_CACHE_GET` | gNode daemon (core Lua) | `FCALL GNODE_CACHE_SET 0 key content ttl site_id`; `FCALL GNODE_CACHE_GET 0 key site_id` → JSON string `{ok:bool, ...}` | `src/handlers/template.rs`, `content.rs` |
| `Command` struct | gNode daemon (command module) | `{id:string, parameters: JsonValue (Map<String,Value>)}`; `parameters.get(k) -> Option<Value>` | `src/handlers/*.rs` |
| `minify_safe`, `compress_smart`, `decode_and_decompress` | `crate::integration` | `minify_safe(content, ct) -> (string, {minified_size, reduction_ratio})`; `compress_smart(content, ct) -> Result<(string, should_use:bool, {algorithm, compressed_size, compression_ratio})>`; `decode_and_decompress(&str) -> Result<String>` | `content.rs`, `asset.rs` |
| `template_renderer`, `current_timestamp` | `crate::integration` (Tera, stream_utils) | template registration/rendering; timestamping | `template.rs`, `content.rs` |
| `GNodeSettings` | `crate::config` | default config for template rendering | `template.rs`, `content.rs` |
| Format processor (base-tier native) | `crate::daemon::GNodeDaemon::get_format_processor_ref()` | SOLE backing for all four format commands — format is a **BASE** capability, no premium gNode-BROKER dependency. Custom format definitions persist to ValKey via the processor (namespace = the daemon's topology namespace); detect/convert/list are in-memory native compute. If the processor is uninitialized the command returns a hard error (`"Format processor not initialized"`) — no fallback. | `format.rs` |

FCALL is dispatched through `crate::integration::valkey_functions::execute_function` / `execute_function_async` (sync + async variants).

---

## 2a. Configuration (`config_schema.yaml`, component `gnode_cms`)

`config_schema.yaml` declares four keys, published to the daemon's config-schema surface only when `GEODINEUM_EXT_SCHEMAS_DIR` is set. **Nothing reads them yet**: the daemon's asset builder polls on a fixed 300 s interval, and minification and compression are per-command parameters.

| Key | Type | Default | Declared mutable | Intended meaning |
|---|---|---|---|---|
| `CMS_TEMPLATE_CACHE_SIZE` | int | `256` | yes | Template-render cache capacity (entries). |
| `CMS_MANIFEST_REBUILD_INTERVAL_SECS` | int | `30` | yes | Manifest-builder poll interval. |
| `CMS_COMPRESSION_LEVEL` | enum `off\|fast\|balanced\|max` | `balanced` | yes | Content-store compression preset. |
| `CMS_MINIFY` | bool | `true` | yes | Minification on store. |

---

## 3. Wire formats

All persistent state is in ValKey. Asset, manifest, cache, bundle and template keys are site-scoped via a hash-tag `{site_id}` for cluster co-location. `site_id` is stamped from the command stream by gNode's `tenant_guard` and passed to both `template_renderer::*_for_site(site_id, ...)` (scoping Tera, `TEMPLATE_DEPS`, and `{site_id}:template:{template_id}` keys per site, and rewriting `include`/`extends`/`import` literals per site) and to Lua as an FCALL argument (`site_id` is not re-enforced inside Lua). Two sites registering the same `template_id` (e.g. `homepage`) are isolated and cannot overwrite or render each other's templates.

### 3.1 `GNODE_ASSET_*` FCALL surface (`functions/gnode_asset.lua`)

```
FCALL <fn> numkeys [key ...] arg1 arg2 ...
GNODE_ASSET_STORE(asset_id, content, content_type, ttl:u64, site_id, version?, compressed?:bool)
GNODE_ASSET_GET(asset_id, site_id)
GNODE_ASSET_DELETE(asset_id, site_id)
GNODE_ASSET_LIST(site_id, content_type_filter?, cursor?, count?:u64)
GNODE_ASSET_MANIFEST_SET(manifest_id, manifest_json, site_id)
GNODE_ASSET_MANIFEST_GET(manifest_id, site_id)
GNODE_ASSET_MANIFEST_DELETE(manifest_id, site_id)
GNODE_ASSET_MANIFEST_LIST(site_id)
GNODE_ASSET_EXISTS(asset_id, site_id)
GNODE_ASSET_BUILD_STATUS(manifest_id, site_id)
```
`GNODE_ASSET_EXISTS` and `GNODE_ASSET_BUILD_STATUS` are registered for direct FCALL use; no CMS command calls them.

### 3.2 ValKey key patterns

| Key | Type | Contents |
|---|---|---|
| `{site_id}:asset:{asset_id}` | STRING | asset content |
| `{site_id}:asset:{asset_id}:meta` | HASH | `id, ct, sz, cmp, sa, ua, v, etag` |
| `{site_id}:asset:manifests` | SET | manifest IDs |
| `{site_id}:asset:manifest:{manifest_id}` | HASH | `id, type, v, layout, sc, slots, sections, bo, ca, ua` |
| `{site_id}:gnode:bundle:{manifest_id}` | STRING | gzip bundle (written by the daemon's background builder from manifests; not by `asset_bundle`) |
| `{site_id}:gnode:bundle:{manifest_id}:meta` | HASH | `ba, sz, csz, ac, bv` |
| `{site_id}:cache:{key}` and `:meta` | STRING | `content_store` content and its JSON metadata |
| `{site_id}:cache:bundle:{bundle_id}` and `:meta` | STRING | `asset_bundle` output and its JSON metadata |
| `{site_id}:cache:template:{template_id}` | STRING | `template_fragment` body (TTL) |
| `{site_id}:cache:template:{template_id}:meta` | STRING | JSON `type, stored_at, dependencies, registered_in_topology` (sync adds `variables`) |
| `{site_id}:cache:template:{template_id}:output` | STRING | `render_template` output when `cache_output` is set (3600 s) |
| `{site_id}:template:{template_id}`, `{site_id}:template:{template_id}:meta` | STRING | the daemon renderer's site-scoped copy (Tera + `TEMPLATE_DEPS` keyed internally as `{site_id}__{template_id}`) |
| `{site_id}:metrics:asset` | HASH | `stores, gets, misses, deletes, total_bytes_stored, manifest_writes, manifest_deletes` |
| `{site_id}:metrics:cache` | HASH | hit/miss/write counters written by the `GNODE_CACHE_*` functions |

Cache-backed keys go through gNode's `GNODE_CACHE_SET`, which prefixes `{site_id}:cache:`, rewrites a TTL of 0 to a default (3600 s; 60 s for `:req:` keys, 7 d for `:error:` keys) and caps every TTL at 30 days. Only `asset_store` honours `ttl=0` as "no expiry".

### 3.3 HASH field schemas (abbreviated in the stored HASH, full names in replies)

- **Asset meta**: `id`(string), `ct`(content_type), `sz`(size), `cmp`(compressed bool), `sa`(stored_at int), `ua`(updated_at int), `v`(version), `etag`.
- **Manifest**: `id`, `type`, `v`(version), `layout`, `sc`(slot_count), `slots`(JSON array), `sections`(JSON object), `bo`(build_options JSON), `ca`(created_at), `ua`(updated_at). The Lua functions return the full names (`version, slot_count, build_options, created_at, updated_at`); the Rust handlers pass the Lua JSON through unchanged.

### 3.4 `GNODE_CACHE_SET` / `GNODE_CACHE_GET` response
JSON string `{ok:bool, ...}`, or an error on parse failure.

### 3.5 Command parameter encoding (JSON)
Template `variables` as objects; `manifest` as object with nested arrays/objects (JSON-encoded into Lua HASH fields); `format_definition` as nested JSON.

---

## 4. Public types

| Type | Shape | Evidence |
|---|---|---|
| `CommandResult` | `{success(Value)->Self, error(String)->Self, success_json(String)->Self}` | gNode `integration/handlers/types.rs` |
| `CommandDescriptor` | `{lane:Lane, name:&str, category:&str, description:&str, params_schema:Value, returns_schema:Value, example:&str, async_capable:bool}` | `register()` in each handler |
| `Lane` (enum) | `Concurrent` (default, all CMS commands) or `Ordered` | gNode `integration/handlers/types.rs` |
| `Command` (from `crate::daemon`) | `{id:string, parameters:Value (Map)}` | `src/handlers/*.rs` |

---

## 5. Example

```jsonc
// Store a compressed CSS asset (asset_store)
{ "id": "asset_store",
  "parameters": { "key": "main.css", "content": "<css>",
                  "content_type": "text/css", "minify": true, "gzip": true,
                  "version": "2" } }
// -> {ok:true, asset_id:"main.css", size:..., content_type:"text/css", etag:"..."}

// Define a bundle manifest (manifest_set)
{ "id": "manifest_set",
  "parameters": { "manifest_id": "home", "manifest": {
                  "layout": "cube", "type": "inline", "version": "1.0.0",
                  "slot_count": 6, "slots": [], "sections": {} } } }
// -> {ok:true, manifest_id:"home", updated:false, layout:"cube", slot_count:6, stored_at:...}
```

---

## 6. Adherence (known mismatches / limitations)

- **Signed-extension scheme.** `extension.sig` is 64 raw Ed25519 bytes over a canonical text of `extension.yaml` (hash) + the sorted `handler_files` + `lua_libraries`; it verifies against `AUTHOR_PUBKEY` (fingerprint `2ff9966fcad06b6d`; gNode `ext_verify.rs`). A build that fails verification skips the extension with a `cargo:warning`.
- **`GNODE_ASSET_*` FCALL names.** Every function the Rust handlers invoke (STORE, GET, DELETE, LIST, MANIFEST_SET/GET/DELETE/LIST) is registered in `gnode_asset.lua`.

Limitations:

1. **Template ids are site-scoped (resolved 2026-12-01).** Both `template_fragment` and `render_template` pass the daemon-stamped `site_id` to `template_renderer::*_for_site`, isolating Tera entries, `TEMPLATE_DEPS`, `include`/`extends`/`import` references, and `{site_id}:template:{template_id}` ValKey keys per site. Non-literal include/extends/import tags (lists or variables) are refused. Changing the CMS handlers requires re-signing `extension.sig` and rebuilding `gNode`.
2. **Key construction.** `gnode_asset.lua` builds its keys inline (its `build_key` helper is unused). `content_store`, `template_fragment` and `asset_bundle` go through gNode's `GNODE_CACHE_*`, whose `build_key` prefixes `{site_id}:cache:`.
3. **No template_id / bundle_id collision check.** `template_fragment` and `asset_bundle` both store through the cache functions; nothing prevents a clash with a `content_store` key.
4. **No asset size validation** in Lua or in the Rust call site before the FCALL.
5. **`site_id` is not enforced in Lua.** Scope isolation is the caller's responsibility.
6. **No transaction across multi-asset or manifest operations**; `manifest_delete` does not check bundle references.
7. **`compressed` may not reflect storage** on the sync `content_store` (`compress_smart` may skip).
8. **Handler divergence.** Sync and async handlers of the content commands return different shapes (§1.2); callers receive the async shape.
9. **Config keys unread** (§2a).
10. **Errors** are user-facing messages without structured retry codes.
11. **Format commands** have one deterministic native path (no ValKey fallback, no feature gate); an uninitialized processor is a hard error.
