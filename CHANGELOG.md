# Changelog

All notable changes to this project are documented here. The format follows Keep a Changelog.

## [2.0.0] — 2026-10-17

### Breaking: the one topology

- Handlers ported to the topology-free handler signature; the four topology discovery commands are retired.
- `template_fragment` still returns `registered_in_topology` (always `true`) for wire compatibility.

### Changed (2026-11-28)

- Command descriptors match the handlers: `content_store` takes `gzip`; `content_retrieve` takes `key` only; `asset_bundle` requires `bundle_id` and `assets`; `render_template` returns `html` and takes `cache_output`; `serve_fragment` takes `key`, `hx_trigger`, `cache_control`. Extension re-signed.
- `GNODE_ASSET_STORE` sets the TTL after writing the metadata hash: the hash expires with its content (EXPIRE on the not-yet-written key did nothing, so metadata outlived content); `ttl` 0 keeps both. Extension re-signed.
