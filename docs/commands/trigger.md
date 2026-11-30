# Activator Trigger Commands

The `trigger` command group creates and manages Activator rules from the data
source they watch. You write one rule entity; the CLI adds the source, the
source's event view and, for split event rules, the object and split event view.
Use `/` between Fabric path segments, including on Windows.

## Commands

| Command | Description |
|---|---|
| `fab trigger create <source-path> -i <rule>` | Create one event rule, or one split event rule with `--split`. |
| `fab trigger list <source-path>` | List the rules on the source: Activator, rule ID, name, kind and state. |
| `fab trigger get <source-path> --id <rule-id>` | Print the rule entity. |
| `fab trigger rm <source-path> --id <rule-id> [-f]` | Delete the rule entity. |
| `fab trigger start <source-path> --id <rule-id>` | Start the rule. |
| `fab trigger stop <source-path> --id <rule-id>` | Stop the rule. |

There's no `update`: to change a rule, remove it and create it again.

## Create a rule

```powershell
fab trigger create Plant.Workspace/Plant.KQLDatabase -i furnace.json `
  --split FurnaceId `
  --source-query 'FurnaceReadings | where Timestamp between (startTime .. endTime)' `
  -P interval=5m,timeField=Timestamp
```

```text
Created trigger 'Furnace too hot' (ID 6f0c...) in 'Plant.Workspace/Alerts.Reflex' - running.
  Rule:          6f0c...
  Source:        1a2b... (reused)
  Container:     3c4d... (reused)
  Source event:  5e6f... (reused)
  Object:        7a8b...
  Identity part: 9c0d...
  Split event:   e1f2...
```

`create` prints the IDs it wrote; `(reused)` marks entities that were already in
the Activator. `--json` returns the same IDs under `entities` and the reused
keys under `reused`. The service validates the rule; the CLI doesn't check it or
read it back.

| Option | Description |
|---|---|
| `<source-path>` | KQL database, Power BI report, Eventstream, or workspace (for Fabric events). |
| `-i`, `--input` | The rule entity: inline JSON, a file path, or `@file`. Required. |
| `--split <column>` | Make a split event rule: events are split by `<column>` and the rule runs per object. |
| `--source-query` | The query, for KQL database and Power BI sources: inline, a file path, or `@file`. |
| `-P`, `--source-params` | Source settings as `key=value[,key=value]`, a JSON object, or `@file`. Repeatable. |
| `--activator <path>` | The Activator to use; created if it doesn't exist. |
| `--action-item <path>` | The pipeline, notebook or Spark job definition the rule runs (`$action`). |
| `--stopped` | Create the rule stopped. Rules run by default. |

Without `--activator`, the CLI uses the one Activator linked to the source, or
creates one named after the rule. If several Activators are linked, `create`
fails and asks for `--activator`.

### The rule entity

```json
{
  "type": "timeSeriesView-v1",
  "payload": {
    "name": "Furnace too hot",
    "definition": {
      "type": "Rule",
      "instance": {
        "templateId": "EventTrigger",
        "templateVersion": "1.2.4",
        "steps": [
          { "name": "FieldsDefaultsStep", "rows": [ { "name": "EventSelector", "kind": "Event", "arguments": [
            { "name": "event", "type": "complex", "kind": "EventReference",
              "arguments": [ { "name": "entityId", "type": "string", "value": "$splitEvent" } ] } ] } ] },
          { "name": "EventDetectStep", "rows": [
            { "name": "EventFieldSelector", "kind": "EventField", "arguments": [ { "name": "fieldName", "type": "string", "value": "TemperatureC" } ] },
            { "name": "NumberBecomes", "kind": "NumberBecomes", "arguments": [ { "name": "op", "type": "string", "value": "BecomesGreaterThan" }, { "name": "value", "type": "number", "value": 90 } ] },
            { "name": "SustainedPeriodOption", "kind": "SustainedPeriodOption", "arguments": [ { "name": "period", "type": "timeSpan", "value": 600000 } ] } ] },
          { "name": "ActStep", "rows": [ { "name": "TeamsBinding", "kind": "TeamsMessage", "arguments": [
            { "name": "messageLocale", "type": "string", "value": "" },
            { "name": "recipients", "type": "array", "values": [ { "type": "string", "value": "ops@contoso.com" } ] },
            { "name": "headline", "type": "array", "values": [ { "type": "string", "value": "Furnace hot" } ] },
            { "name": "optionalMessage", "type": "array", "values": [] },
            { "name": "additionalInformation", "type": "array", "values": [] } ] } ] }
        ]
      }
    }
  }
}
```

- `instance` can be a JSON object or its JSON string.
- `uniqueIdentifier`, `parentContainer` and step `id`s are optional; the CLI
  fills them in. For a split event rule, the CLI sets `parentObject`.
- `settings.shouldRun` is set from `--stopped`.

Placeholders stand for entities the CLI provides:

| Placeholder | Meaning |
|---|---|
| `$sourceEvent` | The source's event view. An **event rule** references it: each event is evaluated on its own. |
| `$splitEvent` | The split event view generated for `--split`. A **split event rule** references it: the rule is evaluated per object, so change conditions such as `NumberBecomes` and options such as `SustainedPeriodOption` (and stays) or `OccurrenceOption` (every Nth time) track each object. |
| `$action` | A generated `fabricItemAction-v1` entity for `--action-item`. Use it as the `FabricItemBinding` row's `fabricJobConnectionDocumentId`; the CLI fills that row's `workspaceId`, `itemId`, `itemType` and `jobType`. |

The rule must use `$sourceEvent` or `$splitEvent`; `$splitEvent` needs
`--split`, and `$action` needs `--action-item`. Email and Teams actions are
inline and need no placeholder.

### Generated entities

| Rule | Reused when the Activator already has it | Generated for each rule |
|---|---|---|
| Event rule | Container, source entity with the same settings, source event view | — |
| Split event rule | Container, source entity with the same settings, source event view | Object, identity part attribute and split event view keyed on `--split` |
| With `--action-item` | — | `fabricItemAction-v1` entity |

### Sources and `-P` keys

| Source | Path | `--source-query` | `-P` keys |
|---|---|---|---|
| KQL database | `ws.Workspace/db.KQLDatabase` | KQL, required | `interval` (default `5m`), `timeField`, `ingestionDelay`, `queryParameters` |
| Power BI report | `ws.Workspace/r.Report` | Power BI query JSON, required | `interval`, `datasetId`, `pageId`, `visualId`, `measureName`, `metricDefinition`, `dimensionValue`, `timeAxisFilterTemplate`, `ingestionDelay` |
| Eventstream | `ws.Workspace/es.Eventstream` | — | `output` (output stream; needed if there are several) |
| Fabric workspace, job and OneLake events | `ws.Workspace` | — | `eventTypes` (comma-separated, required), `eventGroupType` (default `Microsoft.Fabric.WorkspaceEvents`), `filter` (JSON array) |

- Durations take seconds or `30s`, `10m`, `1h30m`, `1d`.
- KQL: without `timeField` the query runs as written. With `timeField`, the CLI
  declares `startTime` and `endTime` (or uses the two datetime parameters the
  query declares), and the query must filter on both.
- Eventstream: the CLI reuses the Activator's existing source for the
  Eventstream. Otherwise, or with `-P output`, it adds an Activator destination
  to the Eventstream and waits for the Activator to create the source.

Warehouse, SQL database and Lakehouse SQL endpoint sources, item-scoped events
and Azure Blob Storage events aren't supported yet. Create Power BI rules on the
report path; semantic model paths work with `list`, `get`, `rm`, `start` and
`stop`.

## Find, inspect and manage rules

```powershell
fab trigger list Plant.Workspace/Plant.KQLDatabase
fab trigger get Plant.Workspace/Plant.KQLDatabase --id 6f0c... --json
fab trigger stop Plant.Workspace/Plant.KQLDatabase --id 6f0c...
fab trigger start Plant.Workspace/Plant.KQLDatabase --id 6f0c...
fab trigger rm Plant.Workspace/Plant.KQLDatabase --id 6f0c... -f
```

The CLI finds Activators through Fabric item lineage (`relations/downstream`,
beta), keeping the Activator items. For a report, it also follows the report's
semantic models. For a workspace, it checks the workspace's Activators.
`list` adds `--activator` to those; `get`, `rm`, `start` and `stop` use only
`--activator` when it's given. A rule ID found in more than one Activator is an
error that asks for `--activator`.

Inside an Activator, a rule is on the source when it references the source's
event view (event rule), a split event view over it (split event rule), or
reaches it through other views, as rules built in the Activator UI do.

## Limitations

- `rm` deletes only the rule entity. Generated objects, split event views,
  actions and Eventstream destinations stay.
- Writes replace the Activator definition with no ETag, so concurrent edits can
  overwrite each other.
- `getDefinition` and `updateDefinition` need read and write permissions on the
  Activator.

For more examples, see [Activator Trigger Examples](../examples/trigger_examples.md).
