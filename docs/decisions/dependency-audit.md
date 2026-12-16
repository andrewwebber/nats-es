# Dependency audit follow-up

On this checkout, `cargo audit --db <temporary workspace directory>/advisory-db` reported 21 vulnerabilities and five warnings. These are unresolved, not accepted fixes. No dependency or lockfile change is part of the replay fix. Re-audit and review compatible updates before release; limit NATS access to trusted clients and servers, use authenticated encrypted connections where applicable, and avoid logging TLS session internals. These controls do not eliminate the advisories.

- `crossbeam-epoch` RUSTSEC-2026-0204 comes through criterion's rayon/deque (benchmark tooling); avoid formatting invalid atomic pointers.
- `curve25519-dalek` RUSTSEC-2026-0620 comes through async-nats/nkeys/ed25519-dalek, potentially affecting NATS key operations on the affected backend. Review upstream's compatible dependency upgrade and affected CPU targets.
- `rustls` RUSTSEC-2026-0285, -0346, -0348, -0349 and `rustls-webpki` RUSTSEC-2026-0049, -0098, -0099, -0104, -0382 are reached through async-nats and tokio-rustls (webpki 0.102 is also directly used by async-nats). They affect TLS handshakes, certificate validation, or exposure of session secrets. Trust and restrict NATS endpoints; upgrade the client chain after compatibility testing.
- `serde_json` RUSTSEC-2026-0649, -0650, -0659 is direct and via async-nats/cqrs-es; hostile JSON can trigger the documented parser issues. Restrict event publishers and upgrade after compatibility testing.
- `url` RUSTSEC-2026-0592 via async-nats: avoid untrusted nested blob URLs.
- `webpki-roots` RUSTSEC-2026-0381 via async-nats/tokio-websockets: review trust roots for TLS deployments.
- Warnings: `pin-utils` RUSTSEC-2026-0441 via futures; `rustls-pemfile` RUSTSEC-2025-0134 via async-nats/rustls-native-certs; `rand` RUSTSEC-2026-0097 via async-nats/nkeys/nuid (avoid reentrant random-number use in a custom logger); `tokio` RUSTSEC-2026-0386 through runtime users (avoid affected AsyncFd constructors until updated); and yanked `pin-project-lite` through futures/tokio.

An earlier compatible `cargo update` attempt in a temporary copy ran out of Cargo cache space while unpacking `portable-atomic`. A subsequent `cargo update --offline` in a temporary copy failed resolution because cached `pin-project-lite` 0.2.16 is yanked. Neither attempt verified or applied an update. Revisit with a complete writable registry cache and network access, then rerun audit and tests. Do not interpret these operational precautions as a security fix.
