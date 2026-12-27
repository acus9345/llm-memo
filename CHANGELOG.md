# Changelog

All notable changes to this project are documented here. This project follows [Semantic Versioning](https://semver.org/).

## [0.1.3] - 2026-12-27

### Fixed

- Files in a request are part of the key. Two `audio.transcriptions.create` calls with different files shared one entry, so the second got the first one's transcript. Recordings of requests with files have to be made again.
- Audio and other non-JSON responses are passed through instead of being saved as `{}`, which broke the second `audio.speech.create` call. If you have such entries, clear the cache.
- `URLSearchParams`, `FormData`, `RegExp` and `ArrayBuffer` arguments are hashed by value.
- `ignoreKeys: ["args"]` or `["method"]` no longer makes unrelated calls share an entry.
- `clear()` on the disk store deletes cache entries only, not everything else in the folder.

## [0.1.2] - 2026-12-07

### Fixed
- Validate memoryStore maxEntries, reject corrupt chunks/TTL entries, leave WebIDL/built-in leaf objects unwrapped, and clean up orphan .tmp files on failed disk writes.

## [0.1.1] - 2026-11-25

### Fixed
- Fix Windows rename EPERM retries, ignoreKeys wrapper stripping, ttl:0 expiry, cycle-safe JSON serialization, and stableStringify edge cases.

## [0.1.2] - 2026-12-07

### Fixed
- Validate memoryStore maxEntries, reject corrupt chunks/TTL entries, leave WebIDL/built-in leaf objects unwrapped, and clean up orphan .tmp files on failed disk writes.

## [0.1.0] - 2026-10-18

### Added

- `cachedClient(client, options)` caches `create`, `parse`, `generateContent`, `generateContentStream` and `embedContent` calls on OpenAI, Anthropic and Gemini SDK clients.
- Streamed responses are recorded chunk by chunk and replayed in order. Streams the caller stops reading early are not saved.
- Modes `read-write`, `read-only`, `replay`, `refresh` and `off`, set in code or with `LLM_MEMO`.
- `CacheMissError` in replay mode, so CI fails loudly instead of calling the API.
- `createCache()` with `wrap()`, `call()`, `key()`, `stats()` and `clear()` for caching any async function.
- Disk store (one readable JSON file per call, atomic writes) and in-memory LRU store; custom stores supported.
- Options: `ttl`, `namespace`, `ignoreKeys`, `storeRequest`, `methods`, `keyAllArgs`, `revive`.
- Overlapping identical calls share one request.

[0.1.0]: https://github.com/acus9345/llm-memo/releases/tag/v0.1.0
