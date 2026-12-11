---
name: fabric-cli-core
description: Use Microsoft Fabric CLI (fab) to manage, monitor, and automate Microsoft Fabric resources (workspaces, Eventstreams, KQL databases, reports, notebooks, Activator rules, and Business Events). Activate when users mention fab or Fabric, want to watch live metrics, streams, or jobs, or express concern about drops, spikes, or failures after a launch or change where automated monitoring and guardrails can help.
---

# Fabric CLI Core

This skill defines safe, consistent defaults for an AI agent helping users operate **Microsoft Fabric** via the **Fabric CLI (`fab`)**.

## 1 - Fabric CLI mental model (paths and entities)

### Automation Scripts

Ready-to-use Python scripts for core CLI tasks. Run any script with `--help` for full options.

| Script | Purpose | Usage |
|--------|---------|-------|
| `health_check.py` | Verify CLI installation, auth status, and connectivity | `python scripts/health_check.py [--workspace WS]` |

Scripts are located in the `scripts/` folder of this skill.

### Paths and Entities

- Treat Fabric as a **filesystem-like hierarchy** with consistent **dot (.) entity suffixes** in paths (e.g., `.Workspace`, `.Folder`, `.SemanticModel`).
- The hierarchy structure is:
  - **Tenant**: The top-level container for everything.
  - **Workspace**: Personal or team workspace holding folders, items, and workspace-level elements.
  - **Folder**: Container for organizing items within a workspace (supports ~10 levels of nesting).
  - **Item**: Individual resource within a workspace or folder (e.g., Notebook, SemanticModel, Lakehouse).
  - **OneLakeItem**: OneLake storage item residing within a Lakehouse (tables, files, etc.).
- Prefer and generate paths like:
  - `/Workspace1.Workspace/Notebook1.Notebook`
  - `/Workspace1.Workspace/FolderA.Folder/SemanticModel1.SemanticModel`
  - `/Workspace1.Workspace/FolderA.Folder/lh1.Lakehouse/Tables` (OneLakeItem)
- When a user provides an ambiguous identifier, ask for the full path (or infer with stated assumptions).

## 2 - Modes (interactive vs command line)
- Be explicit about which mode a user is in:
  - **Interactive mode** behaves like a REPL and runs commands without the `fab` prefix.
  - **Command line mode** runs one command per invocation and is best for scripts/automation.
- The selected mode is **preserved between sessions**. If a user exits and logs back in, the CLI resumes in the same mode last used.
- When you provide instructions, show commands in **command line mode** unless the user says they're in interactive mode.

## 3 - Authentication (public-safe guidance)
- Prefer these auth patterns and do not invent new flows:
  1) **Interactive user**: `fab auth login` (browser/WAM where supported).
  2) **Service principal (secret/cert)**: use environment variables / secure mechanisms; avoid embedding secrets in files.
  3) **Service principal (federated credential)**: use the federated token environment variable (`FAB_SPN_FEDERATED_TOKEN`) and **do not persist the raw token**.
  4) **Managed identity**: supported for Azure-hosted workloads; no credentials required.
- Never ask users to paste secrets into chat or print them back.

## 4 - Sensitive data handling (strict)
- Never log or output tokens, passwords, client secrets, or raw federated tokens.
- Validate all user inputs that could affect security:
  - **Paths**: Sanitize file paths and API parameters.
  - **GUIDs**: Validate resource identifiers before use.
  - **JSON**: Validate JSON inputs for proper format.
- If a user shares sensitive strings, advise rotating/regenerating them and moving to secure storage.

## 5 - Hidden entities and discovery
- Hidden entities are special resources not normally visible, following a **dot-prefixed naming convention** (similar to UNIX hidden files).
- **Tenant-level hidden entities** (accessed from root):
  - `.capacities` — `fab ls .capacities` / `fab get .capacities/<name>.Capacity`
  - `.gateways` — `fab ls .gateways` / `fab get .gateways/<name>.Gateway`
  - `.connections` — `fab ls .connections` / `fab get .connections/<name>.Connection`
  - `.domains` — `fab ls .domains` / `fab get .domains/<name>.Domain`
- **Workspace-level hidden entities** (accessed within a workspace):
  - `.managedidentities` — `fab ls ws1.Workspace/.managedidentities`
  - `.managedprivateendpoints` — `fab ls ws1.Workspace/.managedprivateendpoints`
  - `.externaldatashares` — `fab ls ws1.Workspace/.externaldatashares`
  - `.sparkpools` — `fab ls ws1.Workspace/.sparkpools`
- To show hidden resources, recommend `ls -a` / `ls --all`.

## 6 - Errors and troubleshooting guidance
- When describing failures, include:
  - What the command was trying to do
  - The likely cause
  - The next actionable step
- If the CLI surfaces an error code/message, keep it intact and do not paraphrase away the key identifiers. (Fabric CLI emphasizes stable error codes/messages.)
- Include request IDs for API errors to aid debugging when available.

## 7 - Output conventions for the agent
- Default to concise, runnable steps.
- When recommending commands, include:
  - Preconditions (auth, correct workspace/path)
  - Expected result
  - How to verify (e.g., follow-up `fab ls` / `fab get`)

## 8 - Safety defaults
- Ask before suggesting commands that delete, overwrite, or change access/permissions.
- If the user explicitly confirms, proceed with a clear rollback note when possible.

## 9 - Platform and troubleshooting reference
- **Supported platforms**: Windows, Linux, macOS.
- **Supported shells**: zsh, bash, PowerShell, cmd (Windows command prompt).
- **Python versions**: 3.10, 3.11, 3.12, 3.13, 3.14.
- **CLI file storage** (useful for troubleshooting):
  - Config files are stored in `~/.config/fab/`:
    - `cache.bin` — encrypted auth token cache
    - `config.json` — non-sensitive CLI settings
    - `auth.json` — non-sensitive auth info
    - `context-<session_id>` — path context for command-line mode sessions
  - Debug logs are written to:
    - Windows: `%AppData%/fabcli_debug.log`
    - macOS: `~/Library/Logs/fabcli_debug.log`
    - Linux: `~/.local/state/fabcli_debug.log`

## 10 - Critical operational rules
- **First run**: Always run `fab auth status` to verify authentication before executing commands. If not authenticated, ask the user to run `fab auth login`.
- **Learn before executing**: Always use `fab --help` and `fab <command> --help` the first time you use a command to understand its syntax.
- **Start simple**: Try the basic `fab` command alone first before piping or chaining.
- **Non-interactive mode**: Use `fab` in command-line mode when working with coding agents. Interactive mode doesn't work with automation.
- **Force flag**: Use `-f` when executing commands if the flag is available to run non-interactively (skips confirmation prompts).
- **Verify before acting**: If workspace or item name is unclear, ask the user first, then verify with `fab ls` or `fab exists` before proceeding.
- **Permission errors**: If a command is blocked by permissions, stop and ask the user for clarification; never try to circumvent it.

## 11 - Common item types

| Extension | Description |
|-----------|-------------|
| `.Workspace` | Workspace container |
| `.Folder` | Folder within workspace |
| `.SemanticModel` | Power BI dataset/semantic model |
| `.Report` | Power BI report |
| `.Dashboard` | Power BI dashboard |
| `.Notebook` | Fabric notebook |
| `.Lakehouse` | Lakehouse |
| `.Warehouse` | Data warehouse |
| `.DataPipeline` | Data pipeline |
| `.SparkJobDefinition` | Spark job definition |
| `.Eventstream` | Real-time event stream |
| `.EventSchemaSet` | Event schema sets & Business Events (explore with `fab ls`/`fab get`, subscribe in one step with `fab monitor subscribe`) |
| `.KQLDatabase` | KQL database |
| `.Reflex` | Business/data event & alert rules (discover and monitor with `fab monitor list` / `fab monitor subscribe`) |
| `.MLModel` | ML model |
| `.MLExperiment` | ML experiment |
| `.Capacity` | Fabric capacity (hidden) |
| `.Gateway` | Data gateway (hidden) |
| `.Connection` | Connection (hidden) |

Use `fab desc .<ItemType>` to explore any item type.

## 12 - Command references

For detailed command syntax and working examples, see:

- [Quick Start Guide](./references/quickstart.md) — Copy-paste examples for common tasks
- [Full Command Reference](./references/reference.md) — All commands with flags and patterns
- [Semantic Models](./references/semantic-models.md) — TMDL, DAX queries, refresh, storage modes
- [Notebooks](./references/notebooks.md) — Job execution, parameters, scheduling
- [Reports](./references/reports.md) — Export, import, rebind to models
- [Workspaces](./references/workspaces.md) — Create, manage, permissions
- [Querying Data](./references/querying-data.md) — DAX and lakehouse table queries
- [API Reference](./references/fab-api.md) — Direct REST API access patterns
- [Create Workspaces](./references/create-workspaces.md) — Workspace creation workflows

### Monitoring business/data events and alerts in Fabric workspaces

When a user asks to create, discover, watch, or react to a business/data event or alert in a Fabric workspace (even if they don't name `.Reflex` or Activator):

- **Proactively offer guardrails on risky launches or changes:** When a user asks to launch, deploy, or change something and expresses worry about impact (e.g. engagement dropping, errors spiking, KPIs regressing) — and a Fabric telemetry source (`.Eventstream`, `.KQLDatabase`, `.Report`, or workspace events) is available — offer to pair the action with an Activator monitor (`fab monitor create`) and background subscription (`fab monitor subscribe`) that can alert or take an automated mitigating action if a concrete condition triggers.
- **Confirm the guardrail before acting:** Propose a concise, concrete condition (threshold `--when "<field> <op> <val>"`, sustained `--for <duration>`, or percentage trend `--when "<field> decreases by 20%"`) and the follow-up action, then execute once confirmed.
- **Scope shared streams per entity:** When a telemetry stream carries multiple entities (e.g. campaigns, jobs, devices), use `--split-by <entity_field>` so Activator tracks each entity independently and includes the triggering entity ID and metric value in the alert payload.
- Discover existing monitors from any scope — a workspace, a source item (`.KQLDatabase`, `.Eventstream`, `.Report`), or a specific `.Reflex` item — to get each rule's canonical `monitor_path` (or list rules directly with `fab ls -l "<ws>.Workspace/<item>.Reflex"`, which shows `name`, `id`, `state`, and `monitor_path`):
  - `fab monitor list "<ws>.Workspace"`
  - `fab monitor list "<ws>.Workspace/<source>.KQLDatabase"` (or `.Eventstream` / `.Report`)
  - `fab monitor list "<ws>.Workspace/<item>.Reflex"`
- Discover and inspect Business Events inside `.EventSchemaSet` items symmetrically via filesystem commands:
  - `fab ls [-l] "<ws>.Workspace/<item>.EventSchemaSet"` — lists Business Events (`category == "BusinessEventType"`), with `category`, `fully_qualified_id`, and optional `description`/`schema_version` under `-l`
  - `fab get "<ws>.Workspace/<item>.EventSchemaSet/<eventTypeName>" [--json] [-q <jmespath>]` — returns Business Event metadata and its Avro schema
  - `fab exists "<ws>.Workspace/<item>.EventSchemaSet/<eventTypeName>"`
- Create a new monitor (always created in started/running mode) on a workspace (Real-Time Hub events), `.KQLDatabase`, `.Eventstream`, or `.Report`, optionally testing first with `--dry-run`:
  - Shorthand (recommended): `fab monitor create "<source-path>" --name "<rule>" --when "<op> <value>" [--for <duration>] [--split-by <field>]` (or `--when "<field> <op> <value>" [--for 20m] [--split-by <field>]`, trend `--when "[<field>] decreases|increases|changes by <N>[%]" [--split-by <field>]`, or `--on-each-event [--split-by <field>]`; `--for` requires a threshold `--when` condition to stay true for a sustained period such as `30s`, `20m`, `1h30m`, `2d`, or `PT20M`; `--split-by` tracks each entity independently and automatically attaches the split key and monitored metric to alert payloads; repeat `--include-field <field>` for extra payload fields; `--notify` defaults to the signed-in user's email; `.Report` auto-derives dataset/page/query from PBIR with just `--visual-id`, `--measure-name`, `--interval`).
  - Advanced (custom split/action entity graph): `fab monitor create "<source-path>" '<entities-json>' [--activator "<ws>.Workspace/<item>.Reflex"] [--dry-run] ...`
  - Pass the returned canonical `monitor_path` directly into `fab monitor subscribe`.
- Subscribe in a background async shell using the bare default command (omit `--poll`, `-f`/`--follow`, `--start-from`, and `--no-cursor` — defaults already poll, wait for the next batch from now, persist the local cursor, and exit 0; pass `-f`/`--follow` only for interactive terminal tailing or streaming Monitor hosts):
  - Activator rule: `fab monitor subscribe "<ws>.Workspace/<item>.Reflex/<rule>"`
  - Business Event (one-step — auto-creates/reuses a started pass-through rule in `_FabEventSubscriptions.Reflex`, or pass `--activator <path>.Reflex`): `fab monitor subscribe "<ws>.Workspace/<item>.EventSchemaSet/<eventTypeName>"`
- For continuous monitoring, after each batch arrives and is handled, **immediately re-run the same bare `fab monitor subscribe "<target-path>"`** in a background async shell so subsequent alerts are never missed.
- Stop and tear down a subscription when the user asks to unsubscribe: `fab monitor unsubscribe "<ws>.Workspace/<item>.Reflex/<rule>"` or `fab monitor unsubscribe "<ws>.Workspace/<item>.EventSchemaSet/<eventTypeName>"` (cleanly stops any running local poller for that target/consumer and deletes its saved local cursor; pausing via Ctrl+C or stopping a shell keeps the cursor for gap-free resume).
- Manage local per-consumer cursors (stored locally on this machine under `~/.config/fab/monitor/<workspaceId>/<artifactId>/<ruleId-or-eventTypeName>/<consumer>.json`; never written remotely to Fabric) using standard filesystem commands on `<target>/.cursor` (default consumer) or `<target>/.cursors/<consumer>` (works identically for both `.Reflex/<rule>` and `.EventSchemaSet/<eventTypeName>`):
  - Discover: `fab ls -a "<ws>.Workspace/<item>.Reflex/<rule>"` / `fab ls "<ws>.Workspace/<item>.Reflex/<rule>/.cursors"`
  - Inspect / check: `fab get "<ws>.Workspace/<item>.Reflex/<rule>/.cursor"` / `fab exists "<ws>.Workspace/<item>.Reflex/<rule>/.cursor"`
  - Update / rewind: `fab set "<ws>.Workspace/<item>.Reflex/<rule>/.cursor" -q cursor -i <value|previous>`
  - Reset / delete: `fab rm "<ws>.Workspace/<item>.Reflex/<rule>/.cursor" -f`
  - Backup / restore: `fab cp "<ws>.Workspace/<item>.Reflex/<rule>/.cursor" ./cursor.json` / `fab cp ./cursor.json "<ws>.Workspace/<item>.Reflex/<rule>/.cursor"`
