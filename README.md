# OmniSwarm

**OmniSwarm** is a unified **100% Pure Rust** multi-agent Swarm Board, OpenAI/Anthropic/Gemini-compatible API Gateway, Custom Provider Router, and Hardened Local MCP Server — packaged into a single frameless Electron desktop application (`OmniSwarm.exe`) with **zero Python runtime dependencies**.

---

## Architecture

```mermaid
flowchart LR
    UI["Electron Desktop App (OmniSwarm.exe)"] -->|"HTTP + SSE (:8765)"| SWARM["omni-swarm (Pure Rust Board, Workers, Harness, Scheduler)"]
    CLI["External Harnesses (Hermes, Codex CLI, Claude Code, OpenCode, Cursor)"] -->|"OpenAI / Responses / Gemini API (:8081)"| GW["omni-server Gateway"]
    SWARM -->|"In-process Async SSE Workers"| GW
    SWARM -->|"Direct Admin API (:8768)"| ADM["System & Settings API"]
    GW -->|"Native Browser Engine / Multi-Account Pool"| GEM["Gemini Web"]
    GW -->|"Transparent Streaming Passthrough"| CUSTOM["Custom OpenAI-Compatible Providers"]
    CLI -->|"Zero-Trust MCP (:8767)"| MCP["omni-tools + SQLite FTS5 Skills"]
```

### Core Capabilities

- **Single Unified Rust Binary (`omniswarm`)**: Runs the Swarm Board UI (`:8765`), API Gateway (`:8081`), MCP Server (`:8767`), and Admin API (`:8768`) in one low-RAM native binary.
- **Multi-Agent Swarm Board (`crates/omni-swarm`)**:
  - Real-time Tokio broadcast SSE (`<2ms` updates) with 4-stage live worker activity (`connecting`, `waiting_upstream`, `thinking`, `running_tool`, `writing`), inline file edit diffs, and `CancellationToken` instant stop.
  - Direct **P2P `@mention` mesh** between agents without mandatory coordinator hops, plus advisory file locks (`swarm_lock`/`swarm_unlock`).
  - Built-in **Workspace Explorer**, **Git Diff & Revert**, **Async PowerShell/Shell Terminal**, and **Scheduled Automations** (`daily`, `weekdays`, `weekly`, `hourly`, `interval` with local timezone execution).
- **Universal API Gateway (`crates/omni-gemini` & `crates/omni-server`)**:
  - Supports `/v1/chat/completions`, `/v1/responses` (real incremental SSE for Codex CLI), `/v1/messages` (Anthropic), and `/v1beta/models/...:streamGenerateContent`.
  - Lossless compact tool signatures (30–50+ tools without schema loss) with anti-double-encoding normalization.
  - **Custom Providers + Live Model Scanner**: Add any OpenAI-compatible upstream URL + API key (or `env:VAR`), scan `/models` live, select models, and route seamlessly through the same gateway.
- **Hardened Local MCP & Skills (`crates/omni-tools`, `crates/omni-skills`)**:
  - SQLite FTS5 + Trigram skill search, undo file snapshots, process supervision, and external MCP server hub.

---

## Quick Start

### Prerequisites
- **Rust** (`rustup` / Cargo, edition 2024)
- **Node.js** 20+ (only for building/running the Electron desktop shell)

### 1. Build & Run the Unified Rust Daemon
```bash
cargo build --release --bin omniswarm
./target/release/omniswarm serve --data-dir ./data
```
Endpoints started automatically on loopback (`127.0.0.1`):
- **Swarm Board UI**: `http://127.0.0.1:8765/`
- **API Gateway**: `http://127.0.0.1:8081/v1`
- **MCP Server**: `http://127.0.0.1:8767/mcp`
- **Admin API**: `http://127.0.0.1:8768/`

### 2. Build the Standalone Desktop App (`OmniSwarm.exe`)
```powershell
# 1. Build release Rust daemon and stage it for Electron
cargo build --release --bin omniswarm
New-Item -ItemType Directory -Force desktop\bin
Copy-Item target\release\omniswarm.exe desktop\bin\omniswarm.exe

# 2. Install Electron dependencies and package portable .exe
cd desktop
npm install
npm run build:exe
# Output: desktop/dist/OmniSwarm.exe
```

### 3. Connect External AI Harnesses
Generate ready-to-paste client configs for **Codex CLI**, **Hermes**, **Claude Code**, **OpenCode**, or **Cursor**:
```bash
omniswarm connect all --data-dir ./data
```
Or point any OpenAI-compatible client to:
- **Base URL**: `http://127.0.0.1:8081/v1`
- **API Key**: Your local gateway key (configured in **System → Gateway** or `config.json`)

---

## Workspace Crates

| Crate | Purpose |
| :--- | :--- |
| `crates/omni-core` | Configuration, SQLite storage, security policies, secret scrubbing |
| `crates/omni-egress` | SSRF and egress URL protection |
| `crates/omni-skills` | SQLite FTS5 + Trigram skill indexing and retrieval |
| `crates/omni-gemini` | Native Browser Engine, multi-account pool, model catalog, lossless tool codec |
| `crates/omni-proc` | OS-level process supervision and job objects |
| `crates/omni-tools` | Local filesystem/terminal tools, undo snapshots, plugin & external MCP hub |
| `crates/omni-swarm` | Pure Rust Swarm Board, async SSE workers, workspace/git/terminal harness, automations scheduler, embedded UI |
| `crates/omni-server` | Unified HTTP daemon tying Gateway, MCP, Admin API, and Swarm Board together |
| `desktop/` | Frameless Electron desktop shell spawning only the bundled `omniswarm` Rust binary |

---

## Security & Privacy
- All dashboard, gateway, and admin listeners bind strictly to **`127.0.0.1`** by default.
- Runtime tokens (`admin-token.txt`, `secret-token.txt`), cookies, databases (`omni.db`), and API keys are stored strictly in your local app data directory and excluded via `.gitignore`.
- Custom provider API keys support `env:VAR_NAME` references so secrets never need to be stored in plaintext config files.

---

## License
MIT — see [LICENSE](LICENSE).
