# Changelog

## v1.0.0 — Unified Pure Rust OmniSwarm
- **Pure Rust `omni-swarm` Crate**: Full migration of Swarm Board, async Tokio SSE workers, P2P `@mention` mesh, Workspace Explorer, Git Diff & Revert, Async Terminal, and Scheduled Automations into Rust with zero Python runtime dependency.
- **Single Unified Binary (`omniswarm`)**: Serves Swarm Board UI (`:8765`), API Gateway (`:8081`), MCP Server (`:8767`), and Admin API (`:8768`) inside one process.
- **Standalone Desktop App (`OmniSwarm.exe`)**: Frameless Electron shell spawning only the bundled Rust binary.
- **External Harness Full Compatibility**: Lossless compact tool signatures (30–50+ tools), real incremental `/v1/responses` SSE streaming for Codex CLI, Hermes/Claude/OpenCode/Cursor connectors, and Custom Provider routing with live `/models` scanning.
