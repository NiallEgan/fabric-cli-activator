# Activator Trigger Examples

These examples address rules through their source path. The rule entity,
placeholders and source settings are described in
[Activator Trigger Commands](../commands/trigger.md).

## Event rule on a KQL database

`hot.json` references `$sourceEvent`, so every event is checked on its own.

```powershell
fab trigger create Plant.Workspace/Plant.KQLDatabase -i hot.json `
  --source-query 'FurnaceReadings | where Timestamp between (startTime .. endTime)' `
  -P interval=5m,timeField=Timestamp `
  --activator Plant.Workspace/Alerts.Reflex
```

## Split event rule: per furnace, and stays for 10 minutes

`hot-10m.json` references `$splitEvent` and uses `NumberBecomes` with a
`SustainedPeriodOption`. The same query and settings reuse the existing source.

```powershell
fab trigger create Plant.Workspace/Plant.KQLDatabase -i hot-10m.json `
  --split FurnaceId `
  --source-query 'FurnaceReadings | where Timestamp between (startTime .. endTime)' `
  -P interval=5m,timeField=Timestamp `
  --activator Plant.Workspace/Alerts.Reflex
```

## Run a pipeline from Fabric item events

`cooldown.json` has a `FabricItemBinding` whose
`fabricJobConnectionDocumentId` is `$action`.

```powershell
fab trigger create Operations.Workspace -i cooldown.json `
  -P eventTypes=Microsoft.Fabric.ItemCreateSucceeded `
  --action-item "Operations.Workspace/Furnace Cooldown.DataPipeline" `
  --activator Operations.Workspace/Alerts.Reflex --stopped
```

## Eventstream

```powershell
fab trigger create Plant.Workspace/Bikes.Eventstream -i low-bikes.json `
  --split BikepointID -P output=Bikes-stream
```

## Manage rules

```powershell
fab trigger list Plant.Workspace/Plant.KQLDatabase
fab trigger get Plant.Workspace/Plant.KQLDatabase --id 11111111-2222-4333-8444-555555555555
fab trigger stop Plant.Workspace/Plant.KQLDatabase --id 11111111-2222-4333-8444-555555555555
fab trigger start Plant.Workspace/Plant.KQLDatabase --id 11111111-2222-4333-8444-555555555555
fab trigger rm Plant.Workspace/Plant.KQLDatabase --id 11111111-2222-4333-8444-555555555555 -f
```

If a rule ID is in more than one Activator, add
`--activator Plant.Workspace/Alerts.Reflex`.
