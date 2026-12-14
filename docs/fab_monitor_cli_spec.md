# Fabric CLI (`fab`) — Event Monitoring & VFS Extensions Spec

**Branch:** `niallegan-microsoft-add-for-to-fab-monitor-create`  
**Scope:** High-level specification of all commands added or extended in `microsoft/fabric-cli` to enable event-driven AI agents and terminal workflows on Microsoft Fabric.

---

## 1. Overview & Design Principles

This change introduces a first-class **`fab monitor`** command group and extends existing **`fab` virtual filesystem (VFS)** verbs so humans and AI coding agents can create, discover, subscribe to, and manage Fabric Activator monitors using one consistent CLI surface.

Key design principles:

- **Uniformity with `fab` paths & verbs:** Monitors, rules, and local cursors plug directly into standard `fab` path syntax (`/<workspace>.Workspace/[<folder>.Folder/]<item>.<Type>/...`) and existing verbs (`ls`, `get`, `set`, `cp`, `rm`, `exists`, `cd`).
- **Agent-native execution:** Default `subscribe` semantics work cleanly with async/background shells (e.g., GitHub Copilot CLI), while `-f` / `--follow` supports streaming monitor hosts (e.g., Claude Code's Monitor tool) and interactive tailing.
- **Zero-gap durability:** Consumer cursors are persisted locally per `(workspace, item, rule, consumer)` so restarts, turn boundaries, and session handoffs never drop events.
- **Safety by default:** Rules are validated locally before write, expired cursors are never silently reset, and `--push` is reserved cleanly for future webhook delivery.

---

## 2. Summary of Added & Changed Commands

| Area | Command(s) | Status | Purpose |
|---|---|---|---|
| **Event delivery** | `fab monitor subscribe` | **Added** | Subscribe to alert activations (wait-for-next-batch by default, or `-f` streaming). |
| **Teardown** | `fab monitor unsubscribe` | **Added** | Cleanly stop an active local subscriber and delete its saved cursor. |
| **Monitor lifecycle** | `fab monitor create` | **Added** | Create and immediately start an Activator monitor rule from a Fabric source. |
| **`.Reflex` VFS** | `fab ls`, `ls -l`, `ls -a`, `cd`, `exists` | **Changed** | Browse rules inside `.Reflex` items (with `id`, `state`, `monitor_path`) and hidden `.cursors`. |
| **Cursor VFS** | `fab ls`, `get`, `exists`, `set`, `cp`, `rm` | **Added** | Inspect, rewind, reset, export, restore, and clone local consumer cursors at `<rule>/.cursor` and `<rule>/.cursors/<consumer>`. |

---

## 3. New Command Group: `fab monitor`

### 3.1 `fab monitor subscribe`

Subscribes to activations for a specific Activator rule (`<ws>.Workspace/[<folder>.Folder/]<item>.Reflex/<rule-name-or-id>`).

```bash
fab monitor subscribe <rule-path> [-f | --follow] [--consumer <name>] [--max-events <n>] [--start-from <utc-iso>] [--no-cursor] [--raw]
```

#### Execution Modes

| Mode | Invocation | Behavior | Intended Host |
|---|---|---|---|
| **Wait-for-next-batch (default)** | `fab monitor subscribe "<path>"` | Persists initial baseline cursor (if none exists), waits until alerts arrive, emits them to `stdout`, persists the updated cursor, and **exits `0`**. Re-run the same command to continue monitoring with zero gaps. | Async/background shell hosts that notify on process exit (e.g., GitHub Copilot CLI). |
| **Follow / streaming** | `fab monitor subscribe "<path>" -f` | Stays running continuously (`tail -f` semantics), flushing each alert batch to `stdout` and updating the local cursor without exiting. | Interactive terminals or hosts with streaming stdout monitors (e.g., Claude Code's Monitor tool). |

#### Key Semantics

- **Delivery transport:** `--poll` is the default delivery transport (polls Activator on an adaptive server-guided interval with transient backoff). `--push` is reserved for future webhook delivery and currently fails fast with exit code `2` (`NotSupported`). `-f` cannot be combined with `--push`.
- **Event presentation:** Events are normalized by default to concise alert records (stripping internal plumbing and empty fields); `--raw` emits verbatim server rows. All logs, retries, and diagnostics go to `stderr` so `stdout` stays clean for automation.
- **Cursor & concurrency:**
  - Each `(workspace, item, rule, consumer)` gets an isolated local cursor (`--consumer`, default `default`) protected by an OS file lock to prevent two processes from racing on the same consumer.
  - `--start-from <utc-iso>` enables historical replay only when no saved cursor exists; omit to start from *now*.
  - `--no-cursor` runs an ephemeral check without reading or writing local cursor state.
  - **No silent data loss:** If server event history has expired past a saved cursor (`HistoryExpired`), `subscribe` exits `2` rather than silently skipping missed events; the user/agent must explicitly reset or rewind the cursor via VFS commands.
- **Exit codes:**
  - `0` — Success (batch delivered in default mode, or clean external unsubscribe).
  - `2` — Terminal error (invalid path, `--push` unsupported, `403`/`404`, consumer lock conflict, or expired cursor history).
  - `4` — Authentication expired/failed (run `fab auth login`).
  - `130` — Interrupted (`SIGINT` / `Ctrl+C`; preserves saved cursor).

---

### 3.2 `fab monitor unsubscribe`

Performs full teardown of a local subscription for `(workspace, item, rule, consumer)`.

```bash
fab monitor unsubscribe <rule-path> [--consumer <name>] [--poll | --push] [--json]
```

- **Pause vs. unsubscribe:** Stopping a `subscribe` process (`Ctrl+C` or killing the shell) only **pauses** monitoring and preserves the local cursor for zero-gap resume. `fab monitor unsubscribe` **tears down** the subscription:
  1. Signals any running local `subscribe` poller for that rule and consumer to exit cleanly (without emitting a spurious alert).
  2. Deletes the persisted local cursor file and cleans up poller metadata.
- **Idempotent:** Exits `0` even if no poller is running and no saved cursor exists.
- **Delivery flag:** `--poll` (default) tears down local polling state; `--push` is reserved and exits `2` (`NotSupported`).

---

### 3.3 `fab monitor create`

Creates **one started (`shouldRun: true`)** Activator monitor rule on a supported source, validates all bindings locally before writing, verifies the persisted definition, and prints the canonical `monitor_path` ready for `fab monitor subscribe`.

```bash
fab monitor create <source-path> [flags]
fab monitor create <source-path> '<entities-json>' [source-flags]   # advanced
```

#### Supported Sources

| Source Path Type | Key Source Flags | Notes |
|---|---|---|
| `<ws>.Workspace` | `--event-type` (repeatable), `--event-group-type` | Real-Time Hub workspace events (default group: `Microsoft.Fabric.WorkspaceEvents`). |
| `*.KQLDatabase` | `--query`, `--interval` (`60–86400`s), `--time-field` or `--snapshot`, `--ingestion-delay`, `--query-parameters` | Defaults to a 1-hour UTC window when `--time-field` is set. |
| `*.Eventstream` | `--eventstream-stream` (optional) | Auto-selects the stream when unambiguous; required when multiple output streams exist. |
| `*.Report` | `--visual-id`, `--measure-name`, `--interval` (optional: `--page-id`, `--dataset-id`, `--powerbi-query`, `--metric-definition`, `--dimension-value`, `--time-axis-filter-template`) | Auto-derives `datasetId`, `pageId`, query, and metric definition directly from the report's PBIR definition when `--powerbi-query` is omitted. |

#### Rule Authoring Modes & Semantics

1. **Shorthand mode (recommended):** Supply `--name` plus either `--when` or `--on-each-event`:
   - **Numeric threshold:** `--when '<field> <op> <value>'` (or `'<op> <value>'` for `.Report` using `--measure-name`), supporting `<`, `<=`, `>`, `>=`, `==`, `!=`.
   - **Sustained duration:** `--for <duration>` (e.g., `30s`, `20m`, `1h30m`, `2d`, `PT20M`) requires a threshold condition to stay true continuously before firing. *(Cannot be combined with trend conditions.)*
   - **Trend detection:** `--when '[<field>] decreases|increases|changes by <N>[%]'` for absolute or percentage deltas.
   - **Per-entity tracking:** `--split-by <field>` splits incoming events by an entity key so Activator evaluates and alerts per entity independently.
   - **Extra alert context:** `--include-field <field>` (repeatable) attaches additional event columns to alerts. The monitored metric and `--split-by` field are attached automatically.
   - **Every matching event:** `--on-each-event` fires without a numeric threshold (ideal for Real-Time Hub / Eventstream events).
   - **Notifications & overrides:** `--notify <email>` (repeatable; defaults to the signed-in user's email), plus optional `--subject`, `--headline`, and `--message`.
2. **Advanced mode:** Pass an inline `<entities-json>` array referencing `$sourceEvent` for custom multi-entity rule/action graphs. *(Mutually exclusive with shorthand flags.)*

#### Target Activator & Dry Run

- `--activator <path>.Reflex`: Reuses an existing Activator or creates one at that path. When omitted, creates a new Activator named after the rule in the source workspace.
- `--dry-run`: Runs full source resolution and local validation and previews the resolved monitor without creating or modifying any Fabric item.

---

## 4. Extended VFS Commands

### 4.1 `.Reflex` Items & Rules

Existing `fab` filesystem commands now navigate into `.Reflex` items and their rules:

| Command | Path | Semantics |
|---|---|---|
| `fab ls` | `<ws>.Workspace/<item>.Reflex` | Lists rule names inside the Activator. |
| `fab ls -l` | `<ws>.Workspace/<item>.Reflex` | Detailed view with `name`, `id`, `state` (`Running`/`Stopped`), and canonical `monitor_path`. |
| `fab ls -a` | `<ws>.Workspace/<item>.Reflex/<rule>` | Reveals the hidden `.cursors` virtual container (with a note that cursors are local-only). |
| `fab cd` / `fab exists` | `<ws>.Workspace/<item>.Reflex[/<rule>]` | Supports relative navigation and existence checks by rule name or rule ID. |

---

### 4.2 Local Consumer Cursors (`.cursor` and `.cursors/<consumer>`)

Persisted locally on disk under `~/.config/fab/monitor/<workspaceId>/<artifactId>/<ruleId>/<consumer>.json` (**never written remotely to Fabric**), and exposed as first-class virtual paths:

- **Default consumer shortcut:** `<rule-path>/.cursor` (alias for `<rule-path>/.cursors/default`)
- **Named consumers:** `<rule-path>/.cursors/<consumer>`

| Command | Target Path(s) | Semantics |
|---|---|---|
| `fab ls [-l]` | `<rule-path>/.cursors` | Lists saved local consumers (detailed view shows `name`, `cursor`, `updated_at`, `storage: local`). |
| `fab exists` | `<rule-path>/.cursor` or `.cursors/<name>` | Returns `true` if a local cursor record exists, `false` otherwise. |
| `fab get` | `<rule-path>/.cursor` or `.cursors/<name>` | Displays the saved cursor metadata (`cursor`, `previous_cursor`, `updated_at`, `storage: local`). Supports `-q` JMESPath and `--json`. |
| `fab set -q cursor -i <value>` | `<rule-path>/.cursor` or `.cursors/<name>` | Explicitly sets the saved cursor to `<value>` (storing the old cursor as `previous_cursor`). |
| `fab set -q cursor -i previous` | `<rule-path>/.cursor` or `.cursors/<name>` | Rewinds the cursor one step back to `previous_cursor` to replay the last batch. |
| `fab rm [-f]` | `<rule-path>/.cursor` or `.cursors/<name>` | Deletes the saved local cursor (e.g., to recover explicitly from `HistoryExpired` or restart from now). |
| `fab cp <cursor> <local-file-or-dir>` | Cursor → local disk | Exports a cursor record as JSON for backup or handoff to another machine/session. |
| `fab cp <local-file> <cursor>` | Local disk → cursor | Restores a cursor record from a local JSON file (validates schema before write). |
| `fab cp <cursor-a> <cursor-b>` | Cursor → cursor | Clones a cursor position between consumers (or rules). |

---

## 5. Path & Formatting Conventions

- **Canonical `monitor_path` formatting:** Uses the human-readable rule name when path-safe and unique within the `.Reflex` item, falling back to the rule GUID otherwise — ensuring `monitor create` and `fab ls -l` always agree on the exact path to pass to `monitor subscribe`.
- **Path validation (`fabric_path`):** Rejects ambiguous unescaped backslashes in `fab monitor` path arguments (prompting users to use `/` between Fabric path segments and `\/` for literal slashes).

---

## 6. Explicit Non-Goals / Future Work

- **Webhook push delivery (`--push`):** Flag surface is reserved on `monitor subscribe` and `monitor unsubscribe`, returning exit code `2` (`NotSupported`) until webhook push endpoints are enabled.
- **`.EventSchemaSet` / Business Events support:** Excluded from this change; all monitor creation flows explicitly through `fab monitor create` on the four supported source types.
