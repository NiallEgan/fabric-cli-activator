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

Describe the rule as a SMAPI model (see the
[command reference](../commands/trigger.md#smapi-models)) and create it on a KQL
Database. Check it first with `--dry-run`; the rule starts after creation
unless `--stopped` is used.

```powershell
fab trigger create Plant.Workspace/Plant.KQLDatabase -i furnace.json `
  --source-query 'FurnaceReadings | project Timestamp, FurnaceId, TemperatureC' `
  --source-params interval=5m,timeField=Timestamp --dry-run

fab trigger create Plant.Workspace/Plant.KQLDatabase -i furnace.json `
  --source-query 'FurnaceReadings | project Timestamp, FurnaceId, TemperatureC' `
  --source-params interval=5m,timeField=Timestamp `
  --activator Plant.Workspace/Alerts.Reflex

fab trigger update Plant.Workspace/Plant.KQLDatabase `
  --id 11111111-2222-4333-8444-555555555555 `
  --input '[{"uniqueIdentifier":"11111111-2222-4333-8444-555555555555","payload":{"description":null}}]'

fab trigger stop Plant.Workspace/Plant.KQLDatabase --id 11111111-2222-4333-8444-555555555555
fab trigger start Plant.Workspace/Plant.KQLDatabase --id 11111111-2222-4333-8444-555555555555
fab trigger delete Plant.Workspace/Plant.KQLDatabase --id 11111111-2222-4333-8444-555555555555 --force
```

Create coverage is listed in the
[command reference](../commands/trigger.md#source-coverage).
