# Changelog

## v1.1.0 — Official Gemini MCP Connector, Task Mode (Remy) & Live Progress Timeline
- **Portable Desktop Release**: Standalone Windows x64 `OmniSwarm.exe` published on [GitHub Releases v1.1.0](https://github.com/iqsanazhr/omniswarm/releases/tag/v1.1.0).
- **Official Gemini MCP Connector (`mcp_connector`)**: Dynamic `@connector` `toolMentions` discovery directly from the live Gemini Relay store (zero hardcoded IDs, multi-account compatible), standard `SAPISIDHASH` WebChannel auth, and clean `x-goog-ext-525005358-bin` framing.
- **Gemini Task Mode (`FEATURE_MODE_REMY`)**: Task Mode toggle in the model picker + `/task` slash command, automatically locking `THINKING_LEVEL_STANDARD` for Fast/Task models for 1:1 Gemini Web parity.
- **Interactive Allow / Deny Confirmation Cards**: Parses `RemyConfirmationActionCardVariant` from WebChannel streams, renders interactive Allow/Deny cards with collapsible tool details in Swarm UI, and dispatches `isConfirmationResponse: true` via `POST /api/swarms/{sid}/confirm`.
- **Real-Time Task & MCP Progress Timeline**: Streams `remyProcessingState` live steps (`Checking...`, `Listing...`, MCP connector tool badges, `Verified...`, `Selesai`) directly into Swarm's activity timeline.
- **Dual Tool Execution Mode & Ngrok Anti-Collision Guard**: Switch between Local Tools (`<omni_call>`) and Official Gemini MCP Connector in Settings, with Auto-Gateway Ngrok MCP (`:8767`, optional password) and static-domain collision protection.
- **Per-Agent Task Checklists & Zero-Leak Tool Parser**: Dedicated task checklists per sub-agent with clickable progress bars and zero raw `<omni_call_*>` token leaks.

## v1.0.0 — Unified Pure Rust OmniSwarm
- **Pure Rust `omni-swarm` Crate**: Full migration of Swarm Board, async Tokio SSE workers, P2P `@mention` mesh, Workspace Explorer, Git Diff & Revert, Async Terminal, and Scheduled Automations into Rust with zero Python runtime dependency.
- **Single Unified Binary (`omniswarm`)**: Serves Swarm Board UI (`:8765`), API Gateway (`:8081`), MCP Server (`:8767`), and Admin API (`:8768`) inside one process.
- **Standalone Desktop App (`OmniSwarm.exe`)**: Frameless Electron shell spawning only the bundled Rust binary.
- **External Harness Full Compatibility**: Lossless compact tool signatures (30–50+ tools), real incremental `/v1/responses` SSE streaming for Codex CLI, Hermes/Claude/OpenCode/Cursor connectors, and Custom Provider routing with live `/models` scanning.
