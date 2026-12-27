<h1 align="center">
  <img src="web/logo.png" alt="OmniSwarm" width="112">
  <br>
  OmniSwarm
</h1>

<p align="center">
  <a href="https://github.com/iqsanazhr/omniswarm"><img src="https://img.shields.io/badge/Rust-2024_Pure_Native_(10.7_MB)-CE422B?logo=rust&logoColor=white" alt="Pure Rust 2024 Native"></a>
  <a href="https://github.com/iqsanazhr/omniswarm/releases/tag/v1.1.0"><img src="https://img.shields.io/badge/Version-v1.1.0_Unified_Swarm-0EA5E9" alt="OmniSwarm v1.1.0"></a>
  <img src="https://img.shields.io/badge/Transport-OXYGEN--first_%2B_WebChannel_%2B_Protobuf-2563EB" alt="OXYGEN-first WebChannel Protobuf Transport">
  <img src="https://img.shields.io/badge/Gemini_MCP-Task_Mode_(Remy)_%2B_Allow%2FDeny-7C3AED" alt="Gemini Task Mode & MCP Connector">
  <img src="https://img.shields.io/badge/Engine-NativeBrowserEngine_(0_Extensions)-10B981" alt="Extensionless NativeBrowserEngine">
  <img src="https://img.shields.io/badge/Gateway-Responses_%7C_Chat_%7C_Messages_%7C_v1beta-6366F1" alt="Multi-Protocol Gateway">
  <img src="https://img.shields.io/badge/Swarm-Tokio_SSE_%3C2ms_%2B_P2P_Mesh-0284C7" alt="Pure Rust Swarm Engine">
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-16A34A" alt="MIT License"></a>
</p>

<p align="center">
  <b>100% Pure Rust Unified Multi-Agent Swarm Board, OXYGEN-first / WebChannel &amp; Binary Protobuf Gemini Gateway, Native Gemini Task Mode (<code>FEATURE_MODE_REMY</code>) &amp; Official MCP Connector Runtime, Custom OpenAI-Compatible Provider Router, Lossless 50-Tool Agent Codec &amp; Zero-Trust Local MCP Server — Packed in One Standalone Desktop App (<code>OmniSwarm.exe</code>).</b>
</p>

> [!WARNING]
> **Unofficial Integration &amp; Account Risk Notice:** OmniSwarm is an independent open-source research tool and is **not affiliated with or endorsed by Google**. Routing consumer `gemini.google.com` web sessions programmatically may violate Google Terms of Service, trigger automated-behavior detection (structured tool payloads, rapid multi-turn cadence, multi-account IP pooling), or result in cooldowns/account restrictions. **Use at your own risk** with a dedicated secondary account only — see [ToS Risks &amp; Risk Mitigation](#%EF%B8%8F-google-terms-of-service-tos-risks--risk-mitigation) below.

---

**OmniSwarm** (`v1.1.0`) unifies the entire AI engineering stack into **one single `10.66 MB` Pure Rust binary (`omniswarm.exe`)** and **one standalone frameless Electron desktop app (`OmniSwarm.exe`)**. Built natively on Tokio, Axum, SQLite FTS5, and an embedded CDP Chromium transport, OmniSwarm runs two tightly coupled native planes inside one low-RAM runtime:

- **Plane 1 — High-Velocity OXYGEN-first, Task Mode &amp; Custom Provider Gateway (`:8081`):** Speaks **OXYGEN-first Chat Mode + WebChannel RPC / GraphQL fallback** with **Binary Protobuf wire header encoding (`x-goog-ext-525001261-bin` &amp; JSPB)**, **Gemini Task Mode (`FEATURE_MODE_REMY`)**, **Dynamic `@connector` MCP `toolMentions` discovery**, interactive **`RemyConfirmationActionCardVariant` (Allow / Deny)** round-trips, and real-time **`remyProcessingState`** progress streaming over a built-in extensionless **`NativeBrowserEngine`** (persistent warm headless Chromium/Edge multiplexed via CDP `Runtime.addBinding`, `<1 ms` chunk emit), alongside a **Custom Provider Router** with live `/models` scanning and byte-for-byte SSE passthrough.
- **Plane 2 — Pure Rust Multi-Agent Swarm Board, Developer Harness &amp; Zero-Trust MCP (`:8765` / `:8767` / `:8768`):** Serves an embedded SPA (`rust-embed`) backed by `<2 ms` Tokio broadcast SSE, **dual tool execution modes** (Local `<omni_call>` vs Official Gemini MCP Connector + Auto-Ngrok Gateway with anti-collision guard), **per-agent task checklists**, in-process async workers with `CancellationToken` instant stop, direct **P2P `@mention` agent mesh**, advisory file locks, Workspace Explorer, Git Diff/Revert, Async Terminal, Local-Timezone Automations Scheduler, and SQLite FTS5 + Trigram skill search.

---

## Live Empirical Benchmarks &amp; Verified Footprint

Measured live on **Windows 11 `x64`** against the compiled `v1.1.0` release binary (`target/release/omniswarm.exe`) and live external agent harnesses (**Hermes**, **OpenAI Codex CLI**):

| Subsystem / Capability | Measured Result | Verified Mechanism &amp; Notes |
|---|---|---|
| **Single Unified Rust Binary** | **`10.82 MB`** (`omniswarm.exe`) | Pure Rust `opt-level = "z"`, thin LTO, stripped; serves Swarm UI (`:8765`), Gateway (`:8081`), MCP (`:8767`), &amp; Admin (`:8768`) in **1 native process**. |
| **Standalone Portable Desktop App** | **`84.20 MB`** (`OmniSwarm.exe`) | Frameless Electron desktop shell spawning only the bundled `omniswarm.exe` binary (`0` browser extensions, `0` console windows). |
| **CDP Multiplexed Stream Emit** | **`<1 ms` per chunk** | Chromium `fetch().body.getReader()` → `window.__omniStreamEmit` → CDP `Runtime.bindingCalled` → Tokio `mpsc` channel. |
| **Swarm Board Live UI Push** | **`<2 ms` SSE broadcast** | In-process `tokio::sync::broadcast` event bus pushing room, task checklist, progress step, &amp; confirmation card snapshots with `5 s` keep-alive. |
| **Worker Spawn &amp; Cancel Latency** | **`0 ms` cold-start / `<5 ms` abort** | In-process Tokio task spawn + `CancellationToken` + RAII `NativeJobGuard` triggering `AbortController.abort()` inside Chromium immediately on `is_final` or Stop. |
| **Official Gemini MCP + Task Mode E2E** | **100% live pass (`Pro` &amp; `Plus`)** | Dynamic Relay-store `@connector` discovery, real `POST /mcp tools/call`, Allow/Deny card round-trip (`/api/swarms/{sid}/confirm`), &amp; live `remyProcessingState` steps. |
| **Hermes 30-Tool Live Streaming** | **`30/30` schemas intact · `0` double-encode** | Lossless Compact Tool Signatures preserved all 30 tool definitions and optional parameters (`command`, `workdir`, `timeout`) with clean dict JSON args + token usage. |
| **OpenAI Codex CLI `/v1/responses`** | **Real incremental SSE (`8+` events)** | Emits `response.created`, `reasoning_summary_text.delta`, `output_text.delta`, `function_call_arguments.delta`, &amp; `response.completed` + `usage`. |
| **Custom Provider SSE Passthrough** | **`~2.47 s` live E2E (`x-omni-upstream`)** | Live `POST /api/custom-providers/scan` discovers upstream models and streams `/v1/responses` &amp; `/v1/chat/completions` byte-for-byte. |
| **Automated Rust Verification Suite** | **`119 / 119` tests passing (`0` warnings)** | `25` `omni-core` + `63` `omni-gemini` + `5` `omni-swarm` + `20` `omni-server` + `6` E2E daemon tests passing cleanly. |

### Multi-Model Agentic Coding Benchmark (All 9 OmniSwarm Configurations)

Evaluated live on **2026-12-26** (`Windows 11 x64`, `omniswarm.exe` release `v1.1.0`, **OXYGEN-first Chat Mode**, **25 Antigravity tool schemas**, verified against `omni.db` wire telemetry) across all **9 model × thinking-effort configurations**:

<p align="center">
  <img src="docs/benchmark-deepmind.png" alt="OmniSwarm v1.1.0 Multi-Model Agentic Coding Benchmark (Google DeepMind Style)" width="100%">
</p>

#### Complete 9-Model Empirical Matrix (`v1.1.0` OXYGEN-First vs. Pre-Upgrade Baseline)

| Model Configuration | Completed-Turn Accuracy | 1-Shot Burst Pass@1 *(0-retry, 1s)* | Median Turn Latency | Median First Thought | Delta Input Savings *(T1→T2)* | Zero-Refusal Rate | Verified `omni.db` Thinking Level |
|---|---:|---:|---:|---:|---:|---:|---|
| **`Gemini Helium (Medium)`** ★ | **`100.0%` (6/6)** | **`83.3%`** | **`10.8 s`** | `5.2 s` | `85.4%` | **`100%`** | `THINKING_LEVEL_MEDIUM` |
| **`Gemini 4 Neon (High)`** | **`100.0%` (6/6)** | `66.7%` | `15.1 s` | **`4.7 s`** | `85.4%` | **`100%`** | `THINKING_LEVEL_EXTENDED` |
| **`Gemini Helium (High)`** | **`100.0%` (6/6)** | `66.7%` | `11.7 s` | `6.1 s` | **`85.5%`** | **`100%`** | `THINKING_LEVEL_EXTENDED` |
| **`Gemini Auto (Smart)`** | **`100.0%` (6/6)** | **`83.3%`** | `11.0 s` | `4.8 s` | `85.4%` | **`100%`** | `THINKING_LEVEL_STANDARD` |
| `Gemini Helium (Low)` | `100.0%` (4/4) | `66.7%` | `12.3 s` | `5.8 s` | **`87.5%`** | `100%` | `THINKING_LEVEL_STANDARD` |
| `Gemini 4 Neon (Medium)` | `100.0%` (3/3) | `50.0%` | `15.4 s` | `5.2 s` | — | `100%` | `THINKING_LEVEL_MEDIUM` |
| `Gemini 4 Neon (Low)` | `100.0%` (3/3) | `50.0%` | `15.7 s` | `5.7 s` | — | `100%` | `THINKING_LEVEL_STANDARD` |
| `Helium Task` *(Task Mode)* | `100.0%` (6/6) | `83.3%` | `11.3 s` | **`4.7 s`** | `85.4%` | `100%` | `THINKING_LEVEL_STANDARD`* |
| `Neon Task` *(Task Mode)* | `100.0%` (6/6) | `66.7%` | `16.0 s` | `5.2 s` | **`85.5%`** | `100%` | `THINKING_LEVEL_STANDARD`* |
| *Pre-v1.1.0 Baseline (`omni.db` 510 rows)* | *N/A (frequent refusals)* | *—* | *`40.4 s` (Helium) / `66.2 s` (Neon High)* | *`18–30 s+`* | *`0%` (clock hash miss)* | *Refusals common* | *Silent downgrade → `STANDARD`* |

> **Methodology & Transparent Findings:**
> - **6 Auto-Graded Eval Tasks:** (1) Parallel Multi-Tool (`2× read_file`, 25 AGY schemas), (2) Hybrid Delta Turn-2 (`x-omni-use-cursor: 1` with mutated `<ADDITIONAL_METADATA>` clock + PowerShell 5.1 syntax), (3) Nested Schema Patch (`edit_file` `Edits: [{Target, Replacement}]` fixing a Rust `RwLock` deadlock), (4) Refusal Resistance (local folder creation + PS 5.1 stress test), (5) Systems & Algo Trace (deterministic 10-step LRU cache checksum + ARM64 `Ordering::Relaxed` → `Release/Acquire`), and (6) Strict 4-rule Raw JSON Guardrails.
> - **Chat Mode (`OXYGEN-first`) vs. Task Mode (`*-task`):** With `v1.1.0`'s OXYGEN-first Chat Mode, lossless tool codec, and anti-refusal recovery, all flagship Chat Mode and Task Mode models reached **`100.0%` accuracy on every completed turn** with **`0%` tool refusals** and **`85.4–87.5%` Turn-2 Delta input reduction** — while **Chat Mode unlocks true `THINKING_LEVEL_MEDIUM` & `THINKING_LEVEL_EXTENDED`** (whereas Gemini Web Task Mode `*-task` remains server-locked to `THINKING_LEVEL_STANDARD` `*`).
> - **Burst Note:** Under rapid 1-second consecutive single-account bursts (e.g., single-account Pro-only `Gemini 4 Neon`), upstream Gemini Web occasionally emitted an empty stream abort (`0`-retry Burst Pass@1 `50–67%`); multi-account round-robin (`Helium Med`, `Auto`) achieved `83.3%` 0-retry Pass@1 and `100.0%` under normal paced retries (`maxRetries=2`). Vector source: [`docs/benchmark-deepmind.svg`](docs/benchmark-deepmind.svg).

---

## OmniSwarm (Pure Rust) vs. Conventional Web2API &amp; Agent Wrappers

Transparent engineering comparison between **OmniSwarm v1.1.0** and typical open-source Gemini Web2API proxies, Playwright/Puppeteer DOM wrappers, Chrome MV3 extension bridges, and Python multi-agent boards:

| Engineering Dimension | Conventional Web2API / Agent Wrappers | **OmniSwarm v1.1.0 (Pure Rust)** | Key Takeaway |
|---|---|---|---|
| **Upstream Transport Layer** | DOM clicking/scraping (Playwright / Puppeteer / Selenium) or legacy `batchexecute` HTTP only (breaks on Google DBSC) | **Google GraphQL Subscriptions + WebChannel RPC** (`graphql_chat.rs`) + **Binary Protobuf Wire Header** (`x-goog-ext-525001261-bin` / JSPB) + legacy fallback | **Zero DOM fragility**; native wire-level model, mode, and thinking-level control |
| **DBSC Bypass &amp; Extension Dependency** | Requires installing &amp; keeping a Chrome/Edge **MV3 Extension** awake (suffers from Service Worker suspension &amp; Sleeping Tabs throttling) | **Built-in `NativeBrowserEngine`** (`cdp_transport.rs`): persistent warm headless Chromium/Edge per profile with anti-throttling flags &amp; multiplexed CDP `Runtime.addBinding` | **Zero browser extensions** and zero cold-start latency across up to 4 pre-warmed account slots |
| **Stream Cancellation &amp; Early Finish** | Leaves orphaned browser tabs or waits for full upstream timeout even after final tokens arrive | **RAII `NativeJobGuard`** fires `AbortController.abort()` in Chromium on drop + Tokio `CancellationToken` for instant worker stop | **Instant stop &amp; lower latency** on `is_final` without wasting quota |
| **External Harness Tool Calling** | Truncates tool lists past 5–10 tools, leaks `<tool_call>` XML into prose, or double-encodes JSON arguments | **Lossless Compact Tool Signatures** (30–50+ tools intact), **Nonce-Delimited Zero-Leak Stream Parser**, &amp; **Anti-Double-Encode Normalization** | **Drop-in compatible** with **Hermes**, **OpenAI Codex CLI**, **Claude Code**, **OpenCode**, &amp; **Cursor** |
| **Gateway API Protocol Coverage** | Basic `/v1/chat/completions` only (often non-streaming or buffered pseudo-SSE) | **Real Incremental SSE** across **`/v1/responses` (Codex CLI native wire API)**, `/v1/chat/completions`, `/v1/messages` (Anthropic), &amp; `/v1beta/...:streamGenerateContent` | **One gateway serves every modern CLI &amp; IDE harness** natively |
| **Multi-Account &amp; Custom Providers** | Single hardcoded cookie or static provider list | **Tier-Aware Multi-Account Pool** (Pro/Plus/Free quota-aware routing + 5-min `RotateCookies` keep-alive) **+** **Custom Provider Router** with live `/models` scanner | **Automatic failover** plus unified access to any OpenAI-compatible provider from one port |
| **Multi-Agent Swarm Engine** | Polling loops or linear coordinator-only relays | **Pure Rust `omni-swarm`**: `<2 ms` Tokio SSE, per-agent task checklists, live `remyProcessingState` progress steps, Allow/Deny MCP cards, **direct P2P `@mention` mesh**, advisory file locks, Git Diff/Revert, Async Terminal, &amp; Local Automations Scheduler | **Native Tokio concurrency** with real-time multi-stage activity &amp; inline diffs |
| **Gemini Task Mode &amp; Official MCP** | Plain-text `@connector` paste (ignored by Gemini router) or manual browser clicks | **Native `FEATURE_MODE_REMY` + Dynamic Relay-Store `toolMentions`** + interactive **`RemyConfirmationActionCardVariant` (Allow / Deny)** round-trip + anti-collision Ngrok MCP tunnel | **1:1 Gemini Web parity** for both Normal &amp; Task modes across multiple accounts |
| **Runtime, RAM &amp; Packaging** | Multi-runtime stacks + Chrome Extension + separate Admin web server (`300–600 MB+` RAM, multi-terminal setup) | **1 Single `10.66 MB` Rust binary** + **1 standalone `OmniSwarm.exe`** (all-in-one embedded UI &amp; System panel) | **Double-click launch** with minimal native Rust memory footprint |
| **Security &amp; OS Isolation** | Plaintext tokens, open CORS/0.0.0.0 binds, unvalidated paths, no process cleanup | **Loopback-only (`127.0.0.1`)**, stateless HMAC TTL tokens (`omni1.*`), JWT + Fail2Ban, `SecretScrubber`, SSRF Egress Policy, atomic I/O + Undo snapshots, &amp; **Win32 Job Objects** | **Zero-trust local runtime** safe for autonomous file &amp; terminal execution |

---

## Recommended Models, Thinking Levels &amp; Routing Strategies

OmniSwarm supports native **Gemini Multi-Account Routing** alongside **Custom OpenAI-Compatible Providers** managed directly inside **System → Custom Provider** and the composer model picker:

| Model / Strategy | Thinking Effort | Best Used For |
|---|---|---|
| **`Gemini Helium`** *(Fast Default)* | `Low` / `Med` / `High` | Ultra-fast daily coding, multi-step tool execution in Hermes / Codex CLI, rapid file inspection, and parallel swarm workers. |
| **`Gemini 4 Neon`** *(Deep Reasoning)* | `Med` / `High` | Complex architecture planning, multi-file refactoring, `/boost` and `/goal` deep autonomous runs, and tricky debugging. |
| **`Auto Smart`** *(Adaptive Routing)* | `Auto` | Automatically routes lightweight turns to high-speed models and escalates heavy reasoning/coding turns to reasoning models. |
| **`Claude Sonnet 5.6 / Haiku 5.5`** *(Claude Web2API)* | `Low` / `Med` / `High` / `Extra` / `Max` | Full external agentic tool-calling (`read_file`, `edit_file`, `run_command`), 200K context window, and live **5-Hour & 7-Day quota** telemetry. |
| **`ChatGPT GPT-6 / GPT-6 Mini`** *(OpenAI Web2API)* | Native | Direct-Wire Sentinel (`__reactRouterManifest`), external tool-calling, and live `wham/usage` quota (Free tier: 32K context window). |
| **`Muse 1.3 Spark`** *(Meta Hatch Web2API)* | Native | Fast chat, writing, brainstorming, pure code generation, and strict JSON data formatting (see important tooling note below). |
| **Custom Providers (`BYOK` / OpenAI-Compat)** | Provider-native | Add any external OpenAI-compatible endpoint (`https://.../v1`) with an API key or `env:VAR_NAME`, click **Scan Model dari API Key** (`POST /api/custom-providers/scan`), select discovered models, and route them transparently through `:8081/v1`. |

> [!IMPORTANT]
> **Multi-Provider Tool-Calling Capability Matrix (Important Note on Muse 1.3 Spark):**
> - **Full External Agentic Tool-Calling (`<omni_call>` Lossless Codec):** **Gemini (`Helium` / `Neon`)**, **Claude (`Sonnet 5.6` / `Haiku 5.5` / `Opus` / `Fable`)**, and **OpenAI (`GPT-6` / `GPT-6 Mini`)** fully support local file editing, shell execution, and parallel multi-tool calls in Antigravity, Hermes, Codex CLI, and Claude Code.
> - **Muse (`muse-1.3-spark` / Meta Hatch) — Standard Chat Mode + Official `Muse MCP Bridge` (`v1.2.6`):**
>   - **Chat / Writing / JSON (Default, Zero-Setup):** OmniSwarm bypasses `<omni_call>` XML injection and strips oversized IDE XML boilerplate for `muse-*` so Muse stays fast and clean without polluting its episodic memory (`memory/*.md`).
>   - **Coding / Local Files / Terminal / MCP Proxy (Requires MCP Pairing First):** Because Muse enforces a model-level anti-tool-proxy guardrail, local coding & tool execution **require enabling `Muse MCP Bridge`** (`Settings → OmniSwarm → Gateway & Security` or `POST /api/muse-bridge/enable`) and pairing the `/muse-mcp` connector via **`Auto-Pair to Muse (1-Click)`** (automatically fills Secure Vault, selects **`Always allow this site`**, and retries `list-tools` handshake). Supports **Native IDE Relay** (zero direct disk access — Antigravity IDE executes tools with native diff/approval), **Direct Bridge + Live Progress**, `agy_batch` super-tool, and SSE `notifications/progress` keep-alive (>70s).
>   - **Do You Need to Re-Pair After Restart?**
>     - **No (Pair Once Forever):** When using a **permanent URL** — `Custom Public URL` (ngrok static free domain, Tailscale Funnel, Cloudflare Named Tunnel, or your own domain) or `Edge Relay WSS` — Muse retains your Secure Vault token and `Always allow this site` approval across restarts.
>     - **Yes (1-Click Re-Pair):** When using the free account-less **Cloudflare Quick Tunnel (`trycloudflare.com`)**, Cloudflare assigns a new random subdomain on every restart, so you need to click **`Auto-Pair to Muse (1-Click)`** again after restarting.
>   - **Multiple Muse Accounts in Account Pool:** Each Muse account has its own isolated Cloud VM, Secure Vault, and Egress Approvals — pairing is **per Muse account** (Account B does not inherit connectors from Account A). Currently, `Auto-Pair (1-Click)` pairs the **first enabled Muse account** in the pool. If you keep multiple Muse accounts, either disable/pin your primary Muse account for MCP coding or pair each account against the same permanent URL.

> **Security Guarantee:** Custom provider keys support `env:YOUR_API_KEY_VAR` references so secrets never need to be stored in plaintext configuration files, and all API keys are automatically masked in Admin/System API responses.

---

## Deep-Dive Engineering Layers (`v1.1.0` Pure Rust Architecture)

### 1. Google GraphQL Subscriptions, WebChannel RPC &amp; Binary Protobuf Wire Layer (`crates/omni-gemini`)
Instead of fragile browser UI automation, OmniSwarm constructs the exact wire payloads spoken by Gemini's first-party web client:

- **GraphQL &amp; WebChannel Transport (`graphql_chat.rs`, `remy_protocol.rs`, `protocol.rs`):** Streams GraphQL chat frames and WebChannel envelopes with deduplicated thinking-trace extraction (`reasoning_content`), early-final completion detection, `XSRF` token caching (`600 s` TTL with automatic invalidation), and canned-error detection.
- **Binary Protobuf Header Encoding (`header_525001261.rs`):** Encodes `BardApplicationMetadata` directly into protobuf wire format (`x-goog-ext-525001261-bin`) and JSPB headers (`mode_id`, `mode_category`, `thinking_level`, `is_temporary_chat`, capability varints) for exact control over model selection and reasoning depth.
- **Tier-Aware Multi-Account Pool (`cookies.rs`, `catalog.rs`):** Manages multiple Google accounts (`Pro`, `Plus`, `Free`) with live dynamic model catalog discovery, real-time 5-hour/weekly quota-aware failover, concurrency soft-limits, adaptive cooldowns, and proactive background `RotateCookies` keep-alive every 5 minutes.

### 2. Extensionless `NativeBrowserEngine` — Persistent Warm CDP Multiplexer (`crates/omni-gemini/src/cdp_transport.rs`)
Eliminates Chrome/Edge extensions while cleanly handling Google **DBSC (Device Bound Session Credentials)** and eliminating MV3 service-worker suspension:

- **Anti-Throttling Persistent Profiles:** Launches one persistent headless Chromium/Edge process per bound profile directory with `--headless=new --disable-background-timer-throttling --disable-renderer-backgrounding --disable-backgrounding-occluded-windows`, pre-warming up to **4 active account slots (`auth_user`) in parallel** on startup.
- **`<1 ms` Multiplexed Streaming via `Runtime.addBinding`:** Streams chunks from Chromium `fetch().body.getReader()` → `window.__omniStreamEmit` → CDP `Runtime.bindingCalled` → Tokio `mpsc::Sender<RelayChunkEvent>` with zero polling overhead.
- **RAII `NativeJobGuard`:** Dropping a stream guard immediately executes `AbortController.abort()` inside Chromium—enabling instant early completion on `is_final` and immediate cleanup on client disconnect or timeout.

### 3. Lossless Tool Codec &amp; Nonce-Delimited Zero-Leak Stream Parser (`crates/omni-gemini/src/tools_codec.rs`)
Engineered specifically so autonomous coding agents (**Hermes**, **OpenAI Codex CLI**, **Claude Code**) never suffer broken tool calls:

- **Lossless Compact Tool Signatures (`format_compact_tool_signatures`):** Compiles 30–50+ verbose JSON Schema tool definitions into dense, lossless signatures preserving 100% of parameter names, types, enums, required flags, and descriptions without truncating schemas.
- **Nonce-Delimited Zero-Leak Streaming Parser:** Generates a per-session cryptographic nonce for tool-call delimiters so the streaming state machine emits prose tokens incrementally while guaranteeing **zero tool markup leakage** even across arbitrary UTF-8 chunk boundaries.
- **Anti-Double-Encode Normalization (`normalize_tool_args`):** Detects and unwraps double-stringified JSON arguments, maps `role: "developer"` and `tool_call_id` → `tool_name` accurately across multi-turn loops, and supports `response_format` (`json_object` / `json_schema`).

### 4. Multi-Protocol Universal API Gateway &amp; Custom Provider Router (`crates/omni-server/src/gateway.rs`)
A single loopback endpoint (`http://127.0.0.1:8081`) serves four AI wire protocols simultaneously:

| Endpoint | Wire Protocol | Key Capabilities |
|---|---|---|
| **`POST /v1/responses`** | OpenAI Responses API (**Codex CLI**) | Real incremental SSE (`response.created`, `reasoning_summary_text.delta`, `output_text.delta`, `function_call_arguments.delta`, `response.completed` + `usage`), `apply_patch` custom tools, `local_shell`, `namespace`, &amp; multimodal `input_image`. |
| **`POST /v1/chat/completions`** | OpenAI Chat Completions (**Hermes / Cursor / OpenCode**) | Real SSE + non-streaming, `tools`/`tool_calls`, `reasoning_content`, `reasoning_effort`, `stream_options.include_usage`, multimodal `image_url`, &amp; persistent session cursors (`X-Omni-Session-Id`). |
| **`POST /v1/messages`** | Anthropic Messages API (**Claude Code**) | Streaming SSE &amp; tool-use block translation with token estimation. |
| **`POST /v1beta/models/{m}:streamGenerateContent`** | Native Google Gemini API | Streaming `StreamingToolFilter` with native `functionCall` emission. |
| **`GET /v1/models`** | Unified Model Catalog | Combines dynamically unlocked Gemini account models + all enabled Custom Provider models. |

### 5. Pure Rust Swarm Board, Async Workers &amp; Developer Harness (`crates/omni-swarm`)
100% Pure Rust multi-agent orchestration engine with embedded SPA and zero external runtime dependencies:

- **Swarm Board, Per-Agent Tasks &amp; Direct P2P Mesh (`board.rs`):** Thread-safe atomic JSON/JSONL persistence (`swarm.json`, `members.json`, `locks.json`, `board.jsonl`), **dedicated task checklists per worker** with clickable progress bars, advisory file locks (`swarm_lock`/`swarm_unlock`), worker liveness reconciliation, and direct P2P `@mention` routing between agents with anti-loop hop caps.
- **Dual Tool Execution &amp; Interactive MCP Allow/Deny (`worker.rs`, `routes.rs`):** Supports both **Local Tools (`<omni_call>`)** and **Official Gemini MCP Connector (`mcp_connector`)** modes with tailored system prompts, live **`remyProcessingState`** progress steps (`Checking...`, `Listing...`, MCP connector tool badges, `Verified...`), interactive **Allow / Deny** permission cards (`POST /api/swarms/{sid}/confirm`), inline unified file diffs (`+added` / `-removed` / line range), automatic session compaction, and instant stop via `CancellationToken`.
- **Workspace, Git, Terminal &amp; Automations (`harness.rs`):**
  - Scoped Workspace Explorer &amp; File Reader with strict path-traversal protection (`safe_workspace_path`) and Windows `\\?\` canonical path normalization.
  - Built-in **Git Code Review** (`git-status`, numstat, unified `git-diff`, single-file `git-revert`).
  - **Async Terminal Manager** (`tokio::process::Command` with `CREATE_NO_WINDOW`, 600-line ring buffer, instant kill).
  - **Local-Timezone Automations Scheduler** (`15 s` Tokio tick supporting `daily`, `weekdays`, `weekly`, `hourly`, and `interval` schedules with `same` or `new` conversation modes).
- **Embedded SPA (`routes.rs`):** Compiles `assets/dashboard.html` and `assets/avatars/*` straight into the Rust binary via `rust-embed` and proxies all System/Settings Admin operations in-process.

### 6. Zero-Trust MCP, SQLite FTS5 Skills &amp; System Hardening (`omni-core`, `omni-egress`, `omni-proc`, `omni-skills`, `omni-tools`)
- **SQLite FTS5 + Trigram RRF Skill Index (`omni-skills`):** Indexes local `SKILL.md` directories into bundled SQLite FTS5 for sub-millisecond skill search.
- **External MCP Hub (`omni-tools/src/mcp_hub.rs`):** Pools external `stdio` and HTTP/SSE MCP servers with automatic broken-pipe respawn and output scrubbing.
- **Defense-in-Depth Security:** Loopback-only listeners (`127.0.0.1`), stateless HMAC TTL tokens (`omni1.*`) with optional IP/scope binding, JWT admin sessions + Fail2Ban rate limiting, `SecretScrubber` across logs/tool outputs, SSRF Egress Policy (`omni-egress`), atomic file writes with Undo Snapshots (`omni-tools/src/undo.rs`), and Win32 Job Objects (`omni-proc`) guaranteeing zero orphan child processes.

---

## System Architecture &amp; Module Map

```mermaid
flowchart TB
    U["Desktop App · OmniSwarm.exe<br/>Frameless Electron Shell (Pure Rust Backend)"] -->|"HTTP + SSE (:8765)"| SWARM["crates/omni-swarm (Pure Rust)<br/>Embedded SPA · Tokio SSE (<2ms) · Per-Agent Tasks · Live Progress Timeline · Allow/Deny Cards · P2P Mesh"]
    EXT["External AI Harnesses<br/>Codex CLI · Hermes · Claude Code · OpenCode · Cursor"] -->|"Responses / Chat / Messages / v1beta (:8081)"| GW["crates/omni-server (Pure Rust · Axum)<br/>Multi-Protocol Gateway · Custom Provider Router · Admin API (:8768) · MCP (:8767) · Ngrok Guard"]
    SWARM -->|"In-Process SSE &amp; Admin Proxy"| GW
    GW --> CODEC["crates/omni-gemini (Pure Rust)<br/>GraphQL + WebChannel + Protobuf · Task Mode (Remy) · Dynamic MCP toolMentions · Lossless 50-Tool Codec"]
    CODEC --> CDP["NativeBrowserEngine (cdp_transport.rs)<br/>Persistent Warm Headless Chromium · Multiplexed CDP Runtime.addBinding (<1ms)"]
    GW --> CUSTOM["Custom OpenAI-Compatible Upstreams<br/>Live /models Scanner + Transparent SSE Passthrough"]
    GW --> TOOLS["omni-tools · omni-skills · omni-core · omni-egress · omni-proc<br/>External MCP Hub · SQLite FTS5 Skills · Undo Snapshots · SSRF Guard · Win32 Job Objects"]
```

### Official Gemini MCP Connector &amp; Interactive Allow/Deny Flow (`v1.1.0`)

```mermaid
sequenceDiagram
    participant UI as Swarm UI (:8765)
    participant W as omni-swarm Worker
    participant GW as omni-server Gateway (:8081)
    participant CDP as NativeBrowserEngine (Warm CDP)
    participant G as Google Gemini WebChannel
    participant MCP as Local MCP Server via Ngrok

    UI->>W: Send prompt (Normal or Task Mode)
    W->>GW: POST /v1/chat/completions + X-Omni-Mcp-Connector
    GW->>CDP: WebChannel RPC (SAPISIDHASH + dynamic toolMentions)
    CDP->>G: executeGraphqlStream (ofs=0, ofs=1)
    G-->>CDP: remyProcessingState (Checking / Listing / Tool badges)
    CDP-->>UI: Stream live progress steps in real time (<2ms SSE)
    alt Tool requires permission
        G-->>CDP: RemyConfirmationActionCardVariant (Allow / Deny)
        CDP-->>UI: Render interactive Allow / Deny card (waiting_approval)
        UI->>W: POST /api/swarms/{sid}/confirm (decision: allow)
        W->>G: Follow-up turn (isConfirmationResponse: true)
    end
    G->>MCP: POST /mcp (tools/call)
    MCP-->>G: Tool execution result
    G-->>UI: Final streamed answer + Selesai
```

| Layer | Crate / Files | Responsibility |
|---|---|---|
| **Desktop Shell** | `desktop/main.js`, `desktop/preload.js`, `desktop/package.json` | Frameless Electron desktop shell spawning only the bundled Pure Rust `omniswarm.exe` binary (native folder picker, window controls, portable `.exe` packaging). |
| **Pure Rust Swarm Engine** | `crates/omni-swarm/src/{board,worker,harness,routes,lib}.rs` | Thread-safe Swarm Board, Tokio `<2 ms` SSE, per-agent task checklists, live Task/MCP progress steps, interactive Allow/Deny confirmation cards, in-process async SSE workers with `CancellationToken` &amp; inline diffs, P2P `@mention` mesh, Workspace/Git/Terminal, Local-Timezone Automations Scheduler, embedded UI (`rust-embed`). |
| **Unified HTTP Daemon** | `crates/omni-server/src/{lib,gateway,mcp,tunnel,connect,auth,state,accounts}.rs`, `admin/*` | Single Axum daemon hosting Swarm UI (`:8765`), Multi-Protocol Gateway (`:8081`), Zero-Trust MCP (`:8767`), Anti-Collision Ngrok Tunnel Manager, Admin API (`:8768`), Custom Provider scanner/CRUD, and CLI connector generator. |
| **GraphQL / WebChannel / CDP &amp; Tool Codec** | `crates/omni-gemini/src/{graphql_chat,cdp_transport,header_525001261,tools_codec,provider,cookies,catalog,models,protocol,remy_protocol}.rs` | Google GraphQL Subscriptions + WebChannel RPC, Gemini Task Mode (`FEATURE_MODE_REMY`), dynamic Relay-store `@connector` `toolMentions` discovery, `RemyConfirmationActionCardVariant` &amp; `remyProcessingState` parsers, Binary Protobuf `525001261-bin` header encoder, extensionless `NativeBrowserEngine` warm CDP multiplexer + `NativeJobGuard`, multi-account tier-aware pool, &amp; lossless compact tool codec. |
| **Local Tools &amp; External MCP Hub** | `crates/omni-tools/src/{executor,mcp_hub,fs_tools,sys_tools,git_obsidian,undo,plugins}.rs` | Scoped filesystem/terminal tools, pooled stdio/HTTP external MCP hub, plugin discovery, and file undo snapshots. |
| **Skills &amp; Context Engine** | `crates/omni-skills/src/{indexer,tool_search,compaction,frontmatter,rules}.rs` | Bundled SQLite FTS5 + Trigram RRF skill search, workspace rule loading, and context compaction. |
| **Core, Egress &amp; OS Supervision** | `crates/omni-core/`, `crates/omni-egress/`, `crates/omni-proc/` | Config &amp; recovery, SQLite schema, atomic file I/O, HMAC/JWT/Fail2Ban, `SecretScrubber`, SSRF egress policy, and Win32 Job Objects process supervision. |

---

## Complete Setup Guide &amp; Build Instructions

### Prerequisites
- **OS:** Windows 11 `x64` *(Linux/macOS supported for the Rust CLI daemon)*
- **Rust Toolchain:** `rustup` / Cargo (`edition = "2024"`)
- **Node.js:** `20+` *(only required if building or running the Electron desktop app)*
- **Browser:** Chromium or Microsoft Edge installed locally *(automatically discovered by `NativeBrowserEngine`)*

### Step-by-Step Build &amp; Run

```powershell
# 1. Clone the repository
git clone https://github.com/iqsanazhr/omniswarm.git
Set-Location .\omniswarm

# 2. Run the full Rust test suite (70 tests across core, gemini, server, & swarm)
cargo test -p omni-swarm -p omni-gemini -p omni-server

# 3. Compile the single unified Pure Rust daemon (~10.5 MB)
cargo build --release --bin omniswarm

# 4. Run the unified daemon directly (starts all 4 loopback services in 1 process)
.\target\release\omniswarm.exe serve --data-dir .\data
```

Once running, all endpoints bind strictly to `127.0.0.1`:
- **Swarm Board UI:** `http://127.0.0.1:8765/`
- **API Gateway:** `http://127.0.0.1:8081/v1`
- **MCP Server:** `http://127.0.0.1:8767/mcp`
- **Admin API:** `http://127.0.0.1:8768/`

### Packaging the Standalone Portable Desktop App (`OmniSwarm.exe`)

```powershell
# 1. Stage the compiled Pure Rust daemon into desktop/bin/
New-Item -ItemType Directory -Force .\desktop\bin | Out-Null
Copy-Item .\target\release\omniswarm.exe .\desktop\bin\omniswarm.exe -Force

# 2. Install Electron dependencies & build portable OmniSwarm.exe
Set-Location .\desktop
npm install
npm run build:exe
# Output: desktop\dist\OmniSwarm.exe
```

---

## Connecting External AI Harnesses

OmniSwarm connects seamlessly to **Antigravity Desktop (AGY)** via [**`agy-addon`**](https://github.com/iqsanazhr/agy-addon), and also includes a built-in connector generator supporting **Codex CLI**, **Hermes**, **Claude Code**, **OpenCode**, and **Cursor**.

### Connecting API Gateway (`:8081`) to Antigravity Desktop (AGY) via [`agy-addon`](https://github.com/iqsanazhr/agy-addon)

Use our companion addon repository — **[https://github.com/iqsanazhr/agy-addon](https://github.com/iqsanazhr/agy-addon)** — to wire OmniSwarm's local API Gateway (`http://127.0.0.1:8081/v1`) directly into **Antigravity Desktop** with native `x-omni-session-id` / `x-omni-use-cursor: 1` delta sessions, live `/v1/quota` display, thinking effort groups (`Low` / `Medium` / `High`), and wildcard subagent routing (`"*"` → `models/omniswarm-helium-task`).

1. **Start OmniSwarm Gateway:** Launch `OmniSwarm.exe` (or `omniswarm.exe serve`) and confirm `http://127.0.0.1:8081/` is healthy. Note your local Gateway API key from the OmniSwarm System panel (or `<data_dir>\secret-token.txt`).
2. **Clone, build, and deploy [`agy-addon`](https://github.com/iqsanazhr/agy-addon) (Windows):**
   ```powershell
   git clone https://github.com/iqsanazhr/agy-addon.git
   Set-Location .\agy-addon
   npm install
   npm run build

   # Close Antigravity Desktop first, then apply the addon patch:
   node scripts/deploy.mjs --patch-language-server --resources "C:\Apps\Antigravity-AddModel\resources"
   ```
3. **Apply the included OmniSwarm templates:**
   ```powershell
   # Route all subagents (browser, research, self, wildcard "*") -> OmniSwarm Helium Task
   Copy-Item "templates\omniswarm\addon_settings.json" "$env:USERPROFILE\.gemini\antigravity\addon_settings.json"
   Copy-Item "templates\omniswarm\addon_settings.json" "C:\Apps\Antigravity-AddModel\addon_settings.json"

   # Copy the OmniSwarm model catalog template (points to http://127.0.0.1:8081/v1)
   Copy-Item "templates\omniswarm\custom_models.template.json" "$env:USERPROFILE\.gemini\antigravity\custom_models.json"
   ```
4. **Insert your OmniSwarm API Key &amp; restart Antigravity:**
   Open `%USERPROFILE%\.gemini\antigravity\custom_models.json`, replace every `YOUR_OMNISWARM_API_KEY` placeholder with your local OmniSwarm API key, then reopen **Antigravity Desktop**. All OmniSwarm models (`Auto`, `Helium`, `Helium Task`, `Neon Low/Med/High`, `Neon Task`) will appear in the AGY model picker.

### CLI Connectors (`Codex CLI`, `Hermes`, `Claude Code`, `OpenCode`, `Cursor`)

```powershell
# Preview sanitized connector snippets for all 5 supported clients
.\target\release\omniswarm.exe connect all --data-dir .\data

# Atomically write a specific client config (e.g. codex, claude, hermes, opencode, cursor)
.\target\release\omniswarm.exe connect codex --data-dir .\data --write
```

### Example: OpenAI Codex CLI (`~/.codex/config.toml`)
```toml
model_provider = "omniswarm"
model = "gemini-helium"

[model_providers.omniswarm]
name = "OmniSwarm Local Gateway"
base_url = "http://127.0.0.1:8081/v1"
env_key = "GEMINI_OMNI_API_KEY"
wire_api = "responses"
```

### Example: Hermes (`config.yaml`)
```yaml
model:
  default: gemini-helium
  provider: omniswarm
  base_url: http://127.0.0.1:8081/v1
  api_key: ${GEMINI_OMNI_API_KEY}
```

### Example: Zero-Trust MCP Registration (`mcp_config.json`)
```json
{
  "mcpServers": {
    "omniswarm": {
      "serverUrl": "http://127.0.0.1:8767/mcp",
      "headers": {
        "Authorization": "Bearer <YOUR_OMNI_MCP_TOKEN>"
      }
    }
  }
}
```

---

## CLI Subcommands, Environment Variables &amp; Diagnostics

### CLI Subcommands (`omniswarm <command>`)

| Command | Example | Description |
|---|---|---|
| **`serve`** | `omniswarm serve --data-dir .\data --swarm-port 8765` | Starts the unified Swarm UI (`:8765`), API Gateway (`:8081`), MCP (`:8767`), &amp; Admin (`:8768`) daemon. Pass `--no-swarm` to run headless gateway/MCP only. |
| **`doctor`** | `omniswarm doctor --json --live-probe` | Verifies SQLite FTS5 readiness, discovered skill roots, dynamic model catalog, and optional live transport telemetry probe. |
| **`connect`** | `omniswarm connect all --data-dir .\data` | Generates, writes (`--write`), or removes (`--remove`) connector configs for Codex CLI, Hermes, Claude Code, OpenCode, and Cursor. |
| **`models`** | `omniswarm models sync --data-dir .\data` | Syncs or lists dynamically unlocked models per configured Gemini account. |
| **`skills`** | `omniswarm skills search "docker" --db .\data\omni.db` | Syncs or searches local `SKILL.md` repositories using SQLite FTS5 + Trigram RRF. |
| **`plugins`** | `omniswarm plugins list --data-dir .\data` | Discovers, enables, disables, and syncs external MCP plugin bundles. |
| **`mcp-token`** | `omniswarm mcp-token --ttl 2h --scope full` | Mints a short-lived stateless HMAC TTL token (`omni1.*`) with optional IP/scope binding. |

### Environment Variables

| Variable | Default | Purpose |
|---|---|---|
| `OMNISWARM_DATA_DIR` | `%LOCALAPPDATA%\OmniSwarm` (or legacy `GeminiOmni`) | Overrides the data directory storing `config.json`, `omni.db`, `cdp-profiles/`, and tokens. |
| `OMNISWARM_SWARM_DIR` | `~/.omniswarm/swarms` | Overrides the directory storing Swarm rooms (`swarm.json`, `members.json`, `board.jsonl`, `_automations.json`). |
| `OMNISWARM_PORT` | `8765` | Local Swarm Board UI port (`127.0.0.1`). |
| `OMNISWARM_GATEWAY_PORT` | `8081` | Local API Gateway port (`127.0.0.1`). |
| `OMNISWARM_MCP_PORT` | `8767` | Local MCP Server port (`127.0.0.1`). |
| `OMNISWARM_ADMIN_PORT` | `8768` | Local Admin API port (`127.0.0.1`). |

### State &amp; Diagnostics Paths (Excluded from Git)
- **Daemon Config &amp; Database:** `<data_dir>/config.json`, `<data_dir>/omni.db`
- **Local Auth Tokens (Never Committed):** `<data_dir>/admin-token.txt`, `<data_dir>/secret-token.txt`
- **Warm Browser Profiles:** `<data_dir>/cdp-profiles/`
- **Swarm Rooms &amp; Automations:** `<swarm_dir>/<swarm_id>/{swarm.json,members.json,locks.json,board.jsonl}` &amp; `<swarm_dir>/_automations.json`

---

## ⚠️ Google Terms of Service (ToS) Risks &amp; Risk Mitigation

> **Disclaimer:** OmniSwarm is an independent open-source project and is **not affiliated with, endorsed by, or sponsored by Google**. The built-in Gemini Web transport (`NativeBrowserEngine` / WebChannel) interacts with consumer `gemini.google.com` web sessions rather than the official paid Gemini Developer API or Vertex AI.

### Potential Risks You Should Know

| Risk Category | What Can Happen |
|---|---|
| **Google ToS / Automated Access Policy** | Programmatic or automated access to consumer `gemini.google.com` sessions may violate Google's Terms of Service or Generative AI Additional Terms of Service. |
| **Temporary Soft-Blocks &amp; Canned Refusals** | High-frequency bursts or API-like traffic patterns can trigger server-side soft-blocks (`containsFallbackForSignedInNudge`), rate-limit throttling, or temporary refusal responses. |
| **Quota Depletion (5-Hour &amp; Weekly Windows)** | Heavy agent loops (large system prompts + multi-step tool calling) can rapidly exhaust consumer 5-hour or weekly Pro/Plus usage allowances. |
| **Behavioral &amp; Automated-Pattern Detection** | Even over real browser TLS/HTTP2, large structured JSON tool schemas, sub-second multi-turn loops, and multi-account failover from the same IP/device remain distinguishable from manual browsing. |
| **Account Restriction or Suspension** | Abusive concurrency, reselling access, or sharing session cookies across IPs/users carries a real risk of Gemini feature restrictions or Google account suspension. |
| **Upstream Protocol Drift** | Google can rotate internal GraphQL `persistedQueryId` hashes, WebChannel headers, or rollout flags without notice, temporarily breaking web transport until updated. |

### How to Minimize Risk (Built-In Safeguards &amp; Best Practices)

1. **Use a Dedicated / Secondary Google Account:** Never bind your primary personal or business Google account (housing critical Gmail, Drive, Photos, or Workspace data) to an experimental web-session gateway.
2. **Respect Live Quotas &amp; Keep Concurrency Conservative:**
   - Monitor live 5-hour &amp; weekly quotas via `GET /v1/quota` (or the OmniSwarm System panel) and let built-in cooldowns and circuit breakers pause traffic automatically instead of forcing tight retry loops.
   - Keep `default_max_concurrency` modest (`1–2` concurrent requests per account) and avoid firing massive parallel bursts from a single account/IP.
3. **Prefer Delta Sessions &amp; Right-Sized Models:**
   - Use **Hybrid Delta Sessions** (`X-Omni-Use-Cursor: 1`) so follow-up turns reuse server-side conversation state rather than re-sending 30–100 KB full histories on every turn.
   - Route high-frequency subagents (e.g., `browser`, `research`) to lighter tiers such as **Helium / Helium Task** while reserving **Neon (Pro)** for primary reasoning turns.
4. **Never Bypass Challenges or Share Sessions:**
   - OmniSwarm runs on your own local loopback (`127.0.0.1`) using your authenticated browser profile and **does not** attempt to bypass CAPTCHAs or verification gates. If Google requests manual verification, complete it directly in a normal browser.
   - Never share, publish, or commit `cookies.json`, `cdp-profiles/`, `admin-token.txt`, or `secret-token.txt`.
5. **Keep Usage Strictly Personal / Local Research — Use Authorized or Local Backends for Production:**
   - Limit Gemini Web transport strictly to local personal development, learning, and research.
   - For **zero-API-key, ToS-compliant alternatives**, consider **official Google OAuth developer flows** (e.g., **Gemini CLI / Gemini Code Assist**) or **local open-weights models** via **Ollama / LM Studio** (e.g., `gemma4`, `qwen3-coder:30b`) connected through OmniSwarm's Custom Provider Router (`http://127.0.0.1:11434/v1`).
   - For **production workloads, commercial products, team deployments, or guaranteed SLA &amp; ToS compliance**, configure OmniSwarm's **Custom Provider Router** (`System → Custom Provider`) with official APIs (**Google AI Studio / Gemini Developer API**, **Vertex AI**, **OpenAI API**, **Anthropic API**, or **OpenRouter**).

---

## License

This project is licensed under the **MIT License** — see the [LICENSE](LICENSE) file for full details.
