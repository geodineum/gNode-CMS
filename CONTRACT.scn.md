# gNode-CMS :: CONTRACT primer (SCN)
> one-line: SCN primer — TRUTH = code on disk, this file is a point-in-time compression. Companion: CONTRACT.md (authoritative).

## ::ROLE
Signed Rust extension compiled INTO gNode daemon (gNode=Sun, ValKey=backend); Lua library loaded into ValKey. The CMS organ: template render + content store/cache + asset bundle + message-format registry. Stateless command dispatcher; state in ValKey (asset/manifest/cache/bundle keys site-scoped; template engine daemon-global). `name:cms` `version:2.0.0` `feature:cms` `enabled:true` (no `tier:` field — daemon resolves tier) (extension.yaml). Discovery = gNode build.rs over `GNODE_EXT_DIR` (one subdir per extension); `GNODE_EXT_CMS_PATH` only re-triggers a build. Check: `gnode-daemon verify-extension <dir>`. Reference impl for the gNode extension system. 19 commands, 4 handler families. Daemon prefers ASYNC handlers: replies below are the async shapes (+`async:true` on template/content replies); every command also registered upper-case (`CONTENT_STORE` …).

## ::ANCHOR
- handlers: `src/handlers/{template,content,asset,format}.rs`; each exposes `register()` → daemon dispatcher.
- types: `CommandResult{success|error|success_json}` · `CommandDescriptor{lane,name,category,description,params_schema,returns_schema,example,async_capable}` · `Lane::{Concurrent(default, all CMS cmds),Ordered}` · `Command{id,parameters:Map}`.
- 19 cmds: template[render_template,render_string,serve_fragment] + content[content_store,content_retrieve,template_fragment,asset_bundle] + asset[asset_store,asset_get,asset_delete,asset_list,manifest_set,manifest_get,manifest_delete,manifest_list] + format[register_format,list_formats,detect_format,convert_format] (extension.yaml). render_string=ad-hoc Tera string→{status,html}, no pre-register.
- config_schema (`config_schema.yaml`, component `gnode_cms`): CMS_TEMPLATE_CACHE_SIZE(int 256) · CMS_MANIFEST_REBUILD_INTERVAL_SECS(int 30) · CMS_COMPRESSION_LEVEL(enum off|fast|balanced|max=balanced) · CMS_MINIFY(bool true); declared mutable; published only with `GEODINEUM_EXT_SCHEMAS_DIR`; READ BY NOTHING (asset builder fixed 300 s; minify/compress are per-command params).
- lua lib: `functions/gnode_asset.lua` (GNODE_ASSET_*).
- fcall in (handlers): `GNODE_ASSET_{STORE,GET,DELETE,LIST,MANIFEST_SET/GET/DELETE/LIST}` · `GNODE_CACHE_{SET,GET}` (core lua). Registered, uncalled by handlers: `GNODE_ASSET_{EXISTS,BUILD_STATUS}`.
- keyspace: `{site}:asset:{id}` `{site}:asset:{id}:meta` `{site}:asset:manifests` `{site}:asset:manifest:{id}` `{site}:gnode:bundle:{id}(+:meta)` (daemon builder, from manifests) · cache-backed via GNODE_CACHE_*: `{site}:cache:{key}(+:meta)` `{site}:cache:bundle:{id}(+:meta)` `{site}:cache:template:{id}(+:meta,:output)` · daemon renderer copy `template:{id}(+:meta)` NOT site-scoped · `{site}:metrics:asset` `{site}:metrics:cache`.
- sig: `extension.sig` (64B Ed25519 over canonical text of extension.yaml hash + handler_files + lua_libraries) + `AUTHOR_PUBKEY` fp `2ff9966fcad06b6d` (gNode ext_verify.rs, ext_author.rs). config_schema.yaml + docs NOT signed.

## ::ARCHITECTURE
Rust orchestration + Lua atomicity. Build-time Ed25519-signed extension (verify_strict vs AUTHOR_PUBKEY; failure → extension skipped with cargo:warning). Daemon core calls `register()` at startup → installs `CommandHandlerFn`/`AsyncCommandHandlerFn` into `HashMap<String,_>` + `Vec<CommandDescriptor>`. Dispatch: async preferred → FCALL via `crate::integration::valkey_functions::execute_function(_async)`; async asset/manifest handlers delegate to the sync ones over a pooled connection. Design: stateless-dispatcher; ValKey = single source of truth; metadata in separate `:meta` keys; Rust=validate/orchestrate, Lua=atomic key ops; format = BASE capability: four format commands served SOLELY by native FormatProcessor (persists to ValKey under the topology namespace; no premium gNode-BROKER dependency, no fallback, no feature gate); uninitialized processor → hard error.

## ::IO
- IN: `Command{id,parameters:JSON Map}` from daemon dispatcher. `crate::integration` {minify_safe, compress_smart, decode_and_decompress, template_renderer (Tera), current_timestamp}; `crate::config::GNodeSettings`.
- OUT: ValKey via FCALL → GNODE_ASSET_* (asset/manifest CRUD+index) and GNODE_CACHE_{SET,GET} (content/template/bundle cache; TTL 0→3600 s default, cap 30 d). Returns `CommandResult` JSON.
- wire: FCALL `<fn> numkeys [keys] args…`; `site_id` passed as ARG (not enforced in Lua). Lua stores HASH fields abbreviated (`v,sc,bo,ca,ua,ct,sz,cmp,sa,etag`) and returns full names; Rust passes Lua JSON through. GNODE_CACHE response = JSON string `{ok,...}`. Manifest `layout` required (conventionally cube|tesseract|grid|custom), `type` default inline (inline|reference|hybrid); neither validated.

## ::CONTRACT
- PROVIDES: 19 daemon commands (signatures+defaults in CONTRACT.md §1) + config_schema (gnode_cms, unread). Key schema §3.2. GNODE_ASSET_* fcall surface for the daemon background builder (bundle keys).
- CONSUMES: ValKey GNODE_ASSET_* + GNODE_CACHE_* (FCALL); `Command` struct; `crate::integration` content procs + Tera renderer; `crate::config::GNodeSettings`; `crate::daemon::GNodeDaemon::get_format_processor_ref`.

## ::USECASES
render+cache HTML (Tera, var substitution) · serve HTML fragments (HTMX headers + ETag) · store/retrieve minified content (gzip: sync handler only) · template_fragment w/ include-dependency extraction + cycle refusal (`registered_in_topology` always true, legacy field) · cache-key bundling (asset_bundle: js/css/mixed) · asset CRUD+list (version+compress+etag) · manifest CRUD (bg builder; manifest_delete also deletes built bundle) · register/list/detect/convert message formats.

## ::LIMITATIONS
- template engine + ids daemon-global (not per site): two sites with same template_id share one template; prefix ids with site (tenant isolation).
- sync vs async shapes differ (content_store gzip/headers/compressed; asset_bundle ttl 3600 vs 14400 + fields; content_retrieve headers); callers get async.
- async asset handlers delegate to sync via connection pool.
- manifest/asset `version` optional; NO schema versioning.
- compress optional + heuristic → sync `compressed` flag may not reflect storage.
- NO asset size validation (Lua + Rust call site).
- NO transaction across multi asset/manifest ops; manifest_delete doesn't verify bundle refs.
- asset_list SCAN cursor = string; no pagination consistency under mutation.
- template_id vs bundle_id vs content key: no collision check.
- `gnode_asset.lua` builds keys inline (its build_key is unused); cache paths use gNode's `GNODE_CACHE_*` build_key (`{site}:cache:` prefix).
- `site_id` NOT enforced at Lua layer — caller owns scope isolation.
- config keys unread.
- errors = user-facing JSON, no structured retry codes.

## ::GRAPH
DEPENDS_ON: ValKey(gnode_asset.lua + core GNODE_CACHE_*) · gNode daemon{dispatcher, Command, GNodeSettings, format_processor} · crate::integration{Tera, minify/compress/decompress}.
PROVIDES_TO: gNode daemon command dispatcher (19 cmds) · daemon background bundle builder (reads `{site}:gnode:bundle:*`, written from manifests).
ADHERES_TO: Ed25519 signed-extension scheme of gNode verifier · GNODE_ASSET_* fcall-name contract of gnode_asset.lua (every called fn registered).

## ::LATENT
- "19 CMS commands (incl. render_string), four handler families, register() into the daemon dispatcher at init"
- "stateless dispatcher — ValKey is the single source of truth; asset/cache keys hash-tagged {site_id}; template engine daemon-global"
- "daemon prefers async handlers: callers get async shapes"
- "signed extension, Ed25519 fingerprint 2ff9966fcad06b6d, canonical hash over yaml+handlers+lua"
- "format = BASE capability: sole native FormatProcessor path, one deterministic shape per command"
- "site_id is an FCALL arg, not enforced in Lua — caller owns scope isolation"
