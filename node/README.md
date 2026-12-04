# @avifen/speedkey

Valkey/Redis client with direct NAPI bindings based on [valkey-glide](https://github.com/valkey-io/valkey-glide) core. No IPC socket - Rust talks directly to Node.js via NAPI.

From the next npm release this package is `@avifen/speedkey`. The old name, `@glidemq/speedkey`, stays on npm at 0.4.2, its last published version.

Interim package - will be replaced by the official valkey-glide Node.js client once it ships formal Search, JSON, and Bloom module support.

## Modules

- **Search** (GlideFt): 6 commands - CREATE, DROPINDEX, _LIST, INFO, SEARCH, AGGREGATE
- **JSON** (GlideJson): 23 commands - full JSON manipulation
- **Bloom Filter** (GlideBf): 9 commands - RESERVE, ADD, MADD, EXISTS, MEXISTS, INFO, INSERT, CARD, LOADCHUNK

See [github.com/avifenesh/speedkey](https://github.com/avifenesh/speedkey) for full documentation.

## License

Apache-2.0
