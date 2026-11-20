# Activator Trigger Examples

The trigger command group addresses a trigger through its source path and rule
ID. The complete inline JSON structure and supported-source status are
documented in [Activator Trigger Commands](../commands/trigger.md).

## Discover workspace event triggers

```powershell
fab trigger list Operations.Workspace

# Extend the default source-workspace search to another workspace.
fab trigger list Operations.Workspace `
  --search-workspace Shared.Workspace
```

Each result identifies the rule and its containing Activator. If a matching
rule ID exists in more than one Activator, choose one explicitly:

```powershell
fab trigger get Operations.Workspace `
  --id 11111111-2222-4333-8444-555555555555 `
  --activator Operations.Workspace/Alerts.Reflex `
  --json
```

## Create, update, and control a rule

Pass the downstream rule, views, and action dependencies as positional inline
JSON. For a workspace Real-Time Hub trigger, select one or more event types.
The CLI starts the rule after creation unless `--stopped` is used.

```powershell
$entities = Get-Content .\trigger-entities.json -Raw
fab trigger create Operations.Workspace $entities `
  --event-type Microsoft.Fabric.ItemCreateSucceeded `
  --activator Operations.Workspace/Alerts.Reflex `
  --stopped

fab trigger update Operations.Workspace `
  --id 11111111-2222-4333-8444-555555555555 `
  --input '[{"uniqueIdentifier":"11111111-2222-4333-8444-555555555555","payload":{"description":null}}]'

fab trigger start Operations.Workspace --id 11111111-2222-4333-8444-555555555555
fab trigger stop Operations.Workspace --id 11111111-2222-4333-8444-555555555555
fab trigger delete Operations.Workspace --id 11111111-2222-4333-8444-555555555555 --force
```

The `--input` flag itself accepts inline JSON; using `Get-Content -Raw` here
only captures the content for a PowerShell variable. Source-specific create
coverage and unverified provisioning blockers are listed in the
[command reference](../commands/trigger.md#source-coverage-and-known-blockers).
