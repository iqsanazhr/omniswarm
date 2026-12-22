# OmniSwarm

**OmniSwarm** is a unified **100% Pure Rust** Multi-Agent Swarm Board, GraphQL/WebChannel Gemini Gateway, Custom OpenAI-Compatible Provider Router, and Zero-Trust Local MCP Runtime — compiled into a **single ~10.5 MB native binary (`omniswarm`)** and packaged inside a frameless Electron desktop application (`OmniSwarm.exe`) with **zero Python runtime dependencies** and **zero browser extensions**.

---

## Why OmniSwarm? (Engineering Comparison)

Most open-source Gemini Web2API wrappers, multi-agent boards, and local proxies rely on fragile DOM scraping (Playwright/Puppeteer), Chrome MV3 extensions that sleep/disconnect, or heavyweight Python servers that truncate tool schemas and break modern agent harnesses.

OmniSwarm is engineered from the ground up in Rust across the transport, protocol, tool-codec, and orchestration layers:

| Engineering Dimension | Typical Web2API / Agent Wrappers | **OmniSwarm (v1.0.0 Pure Rust)** |
| :--- | :--- | :--- |
| **Upstream Transport** | DOM clicking/scraping (Playwright/Selenium) or legacy `batchexecute` HTTP only (breaks on Google DBSC) | **Google GraphQL Subscriptions + WebChannel RPC** (`graphql_chat.rs`) with **Binary Protobuf wire header encoding** (`x-goog-ext-525001261-bin` & JSPB) + legacy fallback |
| **Browser / DBSC Handling** | Requires external Chrome/Edge MV3 Extension (suffers from MV3 Service Worker sleep & Sleeping Tabs throttling) | **Built-in `NativeBrowserEngine`** (`cdp_transport.rs`): persistent warm headless Chromium/Edge per profile with anti-throttling flags, multiplexed CDP WebSocket (`Runtime.addBinding`, `< 1 ms` chunk emit), and **zero extensions** |
| **Cancellation & Early Finish** | Waits for full HTTP timeout or leaves orphan tabs/generations running | **RAII `NativeJobGuard` + `AbortController.abort()`** inside Chromium + Tokio `CancellationToken` for instant early completion on `is_final` and instant client stop |
| **Runtime & Packaging** | Python + FastAPI/Uvicorn + Node + Chrome Extension + multiple terminals (`300–600 MB+` RAM) | **1 Single Pure Rust Binary (`omniswarm.exe`, ~10.5 MB)** serving Swarm UI (`:8765`), Gateway (`:8081`), MCP (`:8767`), & Admin (`:8768`), wrapped in 1 standalone `OmniSwarm.exe` |
| **API Protocol Coverage** | Basic `/v1/chat/completions` only (often non-streaming or fake-chunked) | **Real Incremental SSE Streaming** across `/v1/chat/completions`, **`/v1/responses` (OpenAI Codex CLI native wire API)**, `/v1/messages` (Anthropic), & `/v1beta/...:streamGenerateContent` |
| **External Harness Tool Calling** | Truncates tool schemas > 5–10 tools, leaks XML/JSON in prose, double-encodes stringified arguments | **Lossless Compact Tool Signatures** (30–50+ tools intact), **Nonce-Delimited Zero-Leak Streaming Parser**, and **Anti-Double-Encode Normalization** verified live on Hermes & Codex CLI |
| **Multi-Provider Routing** | Hardcoded single upstream | **Multi-Account Tier-Aware Pool** (Pro/Plus/Free quota rotation + auto cookie refresh) **+** **Custom Provider Router** with live `/models` scanner & byte-for-byte SSE passthrough |
| **Multi-Agent Swarm** | Linear chat or coordinator-bottlenecked Python polling | **Pure Rust Swarm Engine (`omni-swarm`)**: Tokio broadcast `< 2 ms` SSE, direct **P2P `@mention` mesh**, advisory file locks, 4-stage live activity + inline diffs, Workspace/Git/Terminal/Scheduler |
| **Security & Isolation** | Plaintext tokens, unvalidated paths, no egress/process guard | **Zero-Trust Auth** (HMAC TTL tokens + JWT + Fail2Ban), `SecretScrubber`, SSRF Egress Policy (`omni-egress`), Win32 Job Objects (`omni-proc`), atomic file I/O + Undo Snapshots |

---

## System Architecture (7 Engineering Layers)

```mermaid
flowchart TB
    subgraph L1["Layer 1 — Desktop & External Clients"]
        ELECTRON["OmniSwarm Desktop (Frameless Electron Shell)"]
        HARNESS["External Harnesses (Codex CLI · Hermes · Claude Code · OpenCode · Cursor)"]
    end

    subgraph L2["Layer 2 — Pure Rust Swarm Engine (:8765 · crates/omni-swarm)"]
        UI["Embedded SPA + Avatars (rust-embed)"]
        BOARD["SwarmBoardStore + Tokio Broadcast SSE (< 2 ms) + P2P Mesh"]
        WORKERS["In-Process Async SSE Workers + CancellationToken"]
        TOOLS_H["Workspace Explorer · Git Diff/Revert · Async Terminal · Automations Scheduler"]
    end

    subgraph L3["Layer 3 — Multi-Protocol API Gateway (:8081 · crates/omni-server)"]
        ROUTES["/v1/responses · /v1/chat/completions · /v1/messages · /v1beta"]
        CUSTOM["Custom Provider Router + Live /models Scanner (SSE Passthrough)"]
    end

    subgraph L4["Layer 4 — Lossless Tool Codec & Stream Parser (crates/omni-gemini)"]
        CODEC["Lossless Compact Signatures (30-50+ tools) + Anti-Double-Encode"]
        PARSER["Nonce-Delimited Zero-Leak Streaming Parser + Reasoning Extractor"]
    end

    subgraph L5["Layer 5 — GraphQL, WebChannel & Protobuf Wire Layer"]
        GQL["GraphQL Subscriptions + WebChannel RPC (graphql_chat.rs)"]
        PROTO["Binary Protobuf Header Encoder (x-goog-ext-525001261-bin / JSPB)"]
        POOL["Multi-Account Tier-Aware Pool + Proactive Cookie Rotation"]
    end

    subgraph L6["Layer 6 — NativeBrowserEngine (cdp_transport.rs)"]
        CDP["Persistent Warm Chromium/Edge CDP Multiplexer (Runtime.addBinding < 1 ms)"]
        GUARD["RAII NativeJobGuard (AbortController Early-Finish & Cancel)"]
    end

    subgraph L7["Layer 7 — Zero-Trust MCP, Skills & OS Supervision (:8767 / :8768)"]
        MCP["Hardened Local MCP + External MCP Hub (omni-tools)"]
        SKILLS["SQLite FTS5 + Trigram RRF Skill Index (omni-skills)"]
        SEC["HMAC/JWT · Fail2Ban · SecretScrubber · SSRF Egress · Win32 Job Objects"]
    end

    ELECTRON -->|"HTTP + SSE"| UI
    ELECTRON -->|"IPC"| BOARD
    UI --> BOARD
    BOARD --> WORKERS
    BOARD --> TOOLS_H
    WORKERS -->|"SSE"| ROUTES
    HARNESS -->|"OpenAI / Responses / Anthropic / Gemini"| ROUTES
    HARNESS -->|"Zero-Trust MCP"| MCP
    ROUTES --> CUSTOM
    ROUTES --> CODEC
    CODEC --> PARSER
    PARSER --> GQL
    GQL --> PROTO
    PROTO --> POOL
    POOL --> CDP
    CDP --> GUARD
    WORKERS --> MCP
    MCP --> SKILLS
    MCP --> SEC
```

### Detailed Breakdown of Engineering Layers

1. **Layer 1 — Frameless Desktop Shell (`desktop/`)**
   - Thin Electron shell with **zero Python spawning** and **zero external web admin tabs**.
   - Launches and supervises the single bundled `omniswarm.exe` binary, exposes native folder picker (`dialog:pick-folder`), window controls, and local account login bridge.
2. **Layer 2 — Pure Rust Swarm Engine (`crates/omni-swarm`)**
   - **Board & Real-Time Bus (`board.rs`)**: Atomic JSON/JSONL persistence, advisory file locks (`swarm_lock`/`swarm_unlock`), worker liveness reconciliation, and `tokio::sync::broadcast` event push (`< 2 ms` UI updates).
   - **In-Process Async Workers (`worker.rs`)**: Zero cold-start async Tokio workers streaming SSE directly from the local Gateway with 4-stage live progress (`connecting` → `waiting_upstream` → `thinking` → `running_tool` → `writing`), inline unified diffs on file edits, session compaction, and instant `CancellationToken` stop.
   - **P2P `@mention` Mesh**: Agents can address each other directly (`@writer`, `@verifier`, `@all`) with anti-loop hop limiting — no forced coordinator bottleneck.
   - **Developer Harness (`harness.rs`)**: Scoped workspace tree/file reader with strict path-traversal defense, Git status/diff/single-file revert, async PowerShell/shell terminal with ring buffer, and a local-timezone background **Automations Scheduler** (`daily`, `weekdays`, `weekly`, `hourly`, `interval`).
   - **Zero-Runtime Embedded UI (`routes.rs`)**: Entire dashboard SPA (`assets/dashboard.html`) and avatars (`assets/avatars/*`) compiled directly into the binary via `rust-embed`.
3. **Layer 3 — Multi-Protocol API Gateway (`crates/omni-server/src/gateway.rs`)**
   - Full protocol compatibility:
     - `POST /v1/responses` — **Real incremental SSE** (`response.created`, `response.reasoning_summary_text.delta`, `response.output_text.delta`, `response.function_call_arguments.delta`, `response.completed` + token usage) tailored for **OpenAI Codex CLI** (`apply_patch`, `local_shell`, `namespace`, multimodal `input_image`).
     - `POST /v1/chat/completions` — Streaming & non-streaming with `reasoning_content`, `reasoning_effort`, `stream_options.include_usage`, and `tool_calls`.
     - `POST /v1/messages` — Anthropic Messages API compatibility for Claude Code.
     - `POST /v1beta/models/{model}:generateContent` & `:streamGenerateContent` — Native Gemini API format.
   - **Custom Provider Router + Model Scanner**: Configure any OpenAI-compatible provider URL + API key (or `env:VAR_NAME`), scan `/models` live from the System panel, toggle specific models, and stream responses byte-for-byte with automatic upstream routing.
4. **Layer 4 — Lossless Tool Codec & Zero-Leak Parser (`crates/omni-gemini/src/tools_codec.rs`)**
   - Compiles 30–50+ complex JSON Schema tool definitions into **Lossless Compact Signatures** preserving every parameter name, type, enum, required flag, and description without blowing context budgets.
   - Wraps calls in per-session cryptographic **nonces** so the streaming state machine emits prose incrementally while guaranteeing **zero tool-tag leakage** to the user.
   - Automatically unwraps double-encoded JSON strings (`normalize_tool_args`) and correlates `tool_call_id` → `tool_name` across multi-turn tool loops.
5. **Layer 5 — GraphQL Subscription, WebChannel & Binary Protobuf Wire Layer (`crates/omni-gemini`)**
   - **`graphql_chat.rs` & `remy_protocol.rs`**: Native GraphQL chat query/subscription and Google WebChannel RPC framing with deduplicated thought-trace streaming and canned-error detection.
   - **`header_525001261.rs`**: Encodes `BardApplicationMetadata` directly into **binary protobuf wire format** (`x-goog-ext-525001261-bin`) and JSPB headers for accurate model mode, thinking level (`low`/`medium`/`high`), and temporary-chat control.
   - **`cookies.rs` & `catalog.rs`**: Multi-account pool (Pro/Plus/Free) with live quota-aware routing, adaptive cooldown, and background `RotateCookies` keep-alive every 5 minutes.
6. **Layer 6 — `NativeBrowserEngine` Persistent Warm CDP Multiplexer (`crates/omni-gemini/src/cdp_transport.rs`)**
   - Maintains a single persistent headless Chromium/Edge process per profile directory with anti-throttling flags (`--headless=new`, `--disable-background-timer-throttling`, `--disable-renderer-backgrounding`).
   - Pre-warms up to 4 active account slots (`auth_user`) in parallel on daemon startup so switching between Pro/Plus accounts or running parallel swarm workers has **zero cold-start latency**.
   - Streams `fetch().body.getReader()` chunks directly over CDP `Runtime.addBinding` (`__omniStreamEmit`) into Tokio `mpsc` channels in `< 1 ms`, with RAII `NativeJobGuard` triggering `AbortController.abort()` immediately on completion or cancellation.
7. **Layer 7 — Zero-Trust MCP, Skills & System Hardening (`omni-core`, `omni-egress`, `omni-proc`, `omni-skills`, `omni-tools`)**
   - **SQLite FTS5 + Trigram RRF** (`omni-skills`) for instant local skill discovery.
   - **External MCP Hub** (`omni-tools`) pooling stdio and HTTP/SSE MCP servers with automated secret scrubbing.
   - **Hardened Security**: Loopback-only binding (`127.0.0.1`), stateless HMAC TTL tokens (`omni1.*`), JWT admin sessions, Fail2Ban, SSRF egress filtering (`omni-egress`), atomic file writes + Undo snapshots, and OS-level Win32 Job Objects (`omni-proc`).

---

## Repository Structure

```text
omniswarm/
├── Cargo.toml                  # Unified Rust workspace (edition 2024)
├── src/main.rs                 # Single binary entrypoint (`omniswarm`)
├── crates/
│   ├── omni-core/              # Config, SQLite DB, atomic file I/O, security, SecretScrubber
│   ├── omni-egress/            # SSRF & URL egress policy enforcement
│   ├── omni-gemini/            # GraphQL/WebChannel transport, Protobuf headers, NativeBrowserEngine CDP, Tool Codec
│   ├── omni-proc/              # OS process supervisor & Win32 Job Objects
│   ├── omni-skills/            # SQLite FTS5 + Trigram skill indexer & compaction
│   ├── omni-tools/             # Local tools, undo snapshots, plugin discovery, External MCP Hub
│   ├── omni-swarm/             # Pure Rust Swarm Board, async SSE workers, Git/Terminal/Automations, embedded UI
│   └── omni-server/            # Unified Axum daemon (Gateway :8081, MCP :8767, Admin :8768, Swarm :8765)
├── desktop/                    # Frameless Electron desktop shell (`OmniSwarm.exe`)
│   ├── main.js                 # Spawns bundled `omniswarm.exe` only (zero Python)
│   ├── preload.js              # Context-isolated IPC bridge
│   └── package.json            # Portable Windows build config (`electron-builder`)
├── web/                        # Embedded fallback admin assets
├── CHANGELOG.md
└── LICENSE
```

---

## Quick Start

### Prerequisites
- **Rust** (`rustup` / Cargo, edition 2024)
- **Node.js 20+** (only required to build or run the Electron desktop app)
- **Chromium / Microsoft Edge** installed locally (used automatically by `NativeBrowserEngine`)

### 1. Build & Run the Unified Rust Daemon
```bash
cargo build --release --bin omniswarm
./target/release/omniswarm serve --data-dir ./data
```

All four services start inside **one process** bound strictly to `127.0.0.1`:
- **Swarm Board UI**: `http://127.0.0.1:8765/`
- **API Gateway**: `http://127.0.0.1:8081/v1`
- **MCP Server**: `http://127.0.0.1:8767/mcp`
- **Admin API**: `http://127.0.0.1:8768/`

### 2. Package the Standalone Desktop App (`OmniSwarm.exe`)
```powershell
# 1. Compile release Rust daemon and stage into desktop/bin/
cargo build --release --bin omniswarm
New-Item -ItemType Directory -Force desktop\bin
Copy-Item target\release\omniswarm.exe desktop\bin\omniswarm.exe

# 2. Install Electron dependencies and build portable .exe
cd desktop
npm install
npm run build:exe
# Output: desktop/dist/OmniSwarm.exe
```

### 3. Run Verification Tests
```bash
cargo test --workspace
```

---

## Connecting External AI Harnesses

Generate ready-to-use configurations for **Codex CLI**, **Hermes**, **Claude Code**, **OpenCode**, or **Cursor**:
```bash
omniswarm connect all --data-dir ./data
```

Or point any OpenAI / Responses / Anthropic-compatible client directly to:
- **Base URL**: `http://127.0.0.1:8081/v1`
- **API Key**: Your local gateway key (managed in **System → Gateway** or `config.json`)
- **Custom Providers**: Add external OpenAI-compatible endpoints under **System → Custom Provider**, click **Scan Model dari API Key**, select models, and route them transparently through `:8081/v1`.

---

## Security & Privacy Model
- **Loopback-First**: Swarm UI, API Gateway, MCP, and Admin API bind to `127.0.0.1` by default.
- **Zero Repo Secrets**: Runtime tokens (`admin-token.txt`, `secret-token.txt`), SQLite databases (`omni.db`), browser profiles (`cdp-profiles/`), cookies, and swarm logs live strictly in your local data directory and are ignored by `.gitignore`.
- **Environment Variable Key References**: Custom providers support `env:YOUR_API_KEY_VAR` so upstream API keys never need to be saved in plaintext configuration files.

---

## License
MIT — see [LICENSE](LICENSE).
