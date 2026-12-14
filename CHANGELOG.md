# Changelog

## v0.2.1 — 2026-12-14

- Handle termination during service restarts. Allow active requests up to six seconds to finish. Long-lived connections can close at the deadline.

## v0.1.2

Ports moved to block 20250 (20240 is shop-core).

## v0.1.1

Erasure also accepts the shared `ACCOUNT_ERASE_KEY` as a bearer token (the website finaliser's key).

## v0.1.0

First release: sessions (rooms and lobbies), members, typed attributes, search, owner migration,
heartbeat reaping, endpoints and signal relay over a Watch stream, account erasure.
