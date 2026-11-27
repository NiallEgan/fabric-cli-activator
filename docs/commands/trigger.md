# Activator Trigger Commands

The `trigger` command group manages individual Activator rules stored in Reflex
item definitions. The source path is the primary address; use `--activator` only
to select a particular Activator when a rule ID is ambiguous.

## Create a KQL Database trigger

Use `/` between Fabric path segments, including on Windows. Check the source
table's columns before writing the query.

Supply the rule and actions in `$entities` as described below, then create the
trigger stopped:

```powershell
fab trigger create Operations.Workspace/Telemetry.KQLDatabase $entities `
  --query 'Telemetry | project Timestamp, Value' `
  --interval 300 --snapshot --stopped
```

The success response identifies the persisted trigger, source, and state. Use
`--json` for the resolved rule and source settings. Success confirms the
definition write; it does not establish that the rule has executed or delivered
an action.

## Commands

| Command | Description |
|---|---|
| `fab trigger create <source-path> <entities-json>` | Create one rule and its supporting entities. |
| `fab trigger list <source-path>` | List matching rules in the source workspace. |
| `fab trigger get <source-path> --id <trigger-id>` | Return the rule, source settings, and editable entities. |
| `fab trigger update <source-path> --id <trigger-id>` | Patch existing entities and/or source settings. |
| `fab trigger delete <source-path> --id <trigger-id>` | Delete the rule and its dedicated definition dependencies. |
| `fab trigger start <source-path> --id <trigger-id>` | Start rule evaluation. |
| `fab trigger stop <source-path> --id <trigger-id>` | Stop rule evaluation. |

Management commands accept `--activator <path>` to select an Activator and
repeated `--search-workspace <workspace-path>` options to include additional
workspaces. Without those options, lookup is limited to the source path's
workspace. A trigger ID that matches in multiple Activators is an error; the
CLI does not select the first result or mutate every match.

## Create a Real-Time Hub workspace trigger

The currently verified create flow uses a workspace path and the public
Real-Time Hub workspace-event definition contract. Pass a JSON array inline;
`definition.instance` values must be JSON objects (a JSON string of an object
is also accepted). At least one entity must contain an `EventReference` whose
`entityId` is the reserved `$sourceEvent` placeholder, and the Rule must reach
it directly or through its `EventReference`/`AttributeReference` chain. For a
per-object rule, point a `SplitEvent`'s `EventSelector` at `$sourceEvent` and
have the Rule (or an attribute it uses) reference the split event.
The CLI generates the source, `SourceEvent`, and dedicated container, then
resolves the placeholder before saving.
Supply valid email, Teams, or Fabric item invocation actions in the inline
entities; the CLI preserves their caller-provided IDs and action payloads but
does not create connector connections or infer action settings.

```powershell
$entities = @'
[
  {
    "uniqueIdentifier": "11111111-2222-4333-8444-555555555555",
    "type": "timeSeriesView-v1",
    "payload": {
      "name": "Run pipeline on item creation",
      "definition": {
        "type": "Rule",
        "instance": {
          "templateId": "EventTrigger",
          "templateVersion": "1.2.4",
          "steps": [
            {
              "name": "FieldsDefaultsStep",
              "id": "33333333-3333-4333-8333-333333333333",
              "rows": [{
                "name": "EventSelector",
                "kind": "Event",
                "arguments": [{
                  "name": "event",
                  "type": "complex",
                  "kind": "EventReference",
                  "arguments": [{
                    "name": "entityId",
                    "type": "string",
                    "value": "$sourceEvent"
                  }]
                }]
              }]
            },
            {
              "name": "EventDetectStep",
              "id": "44444444-4444-4444-8444-444444444444",
              "rows": [{"name": "OnEveryValue", "kind": "OnEveryValue", "arguments": []}]
            },
            {
              "name": "ActStep",
              "id": "55555555-5555-4555-8555-555555555555",
              "rows": [{
                "name": "FabricItemBinding",
                "kind": "FabricItemInvocation",
                "arguments": [
                  {"name": "workspaceId", "type": "string", "value": "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"},
                  {"name": "itemId", "type": "string", "value": "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff"},
                  {"name": "itemType", "type": "string", "value": "Pipeline"},
                  {"name": "jobType", "type": "string", "value": "Pipeline"},
                  {"name": "fabricJobConnectionDocumentId", "type": "string", "value": "22222222-3333-4444-8555-666666666666"},
                  {"name": "additionalInformation", "type": "array", "values": []},
                  {"name": "parameters", "type": "array", "values": []}
                ]
              }]
            }
          ]
        },
        "settings": {"shouldRun": false, "shouldApplyRuleOnUpdate": false}
      }
    }
  },
  {
    "uniqueIdentifier": "22222222-3333-4444-8555-666666666666",
    "type": "fabricItemAction-v1",
    "payload": {
      "name": "Run operations pipeline",
      "fabricItem": {
        "workspaceId": "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
        "itemId": "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff",
        "itemType": "Pipeline"
      },
      "jobType": "Pipeline"
    }
  }
]
'@

fab trigger create Operations.Workspace $entities `
  --event-type Microsoft.Fabric.ItemCreateSucceeded `
  --stopped
```

By default, the new rule starts immediately. `--stopped` creates it with
`shouldRun` disabled. An omitted `--activator` creates an Activator in the
source workspace using the rule name exactly; an existing item with that name
causes an error. An explicit `--activator` path reuses an existing `.Reflex`
item or creates it at that path when absent. Caller-supplied entity IDs are
preserved and collisions fail.

### Validation, dry run, and create output

Before writing, `create` checks the entities locally and names the fix:
missing `payload.name`, `definition.type`, `instance.templateId` or `steps`;
`EventReference`, `AttributeReference` and `parentObject` IDs that are not
supplied (or existing) entities of the right kind; an `EmailMessage` without a
`sentTo` recipient; and action fields that bind an `IdentityPartAttribute`
(the split ID). Action messages must bind a `BasicEventAttribute` that reads
the field from the split event. For KQL Database sources, `create` also checks
the query, `--time-field` and every entity `fieldName` against the query
output columns. A bad column fails with the table schema, for example:

```text
The KQL query failed validation against '/Operations.Workspace/Plant.KQLDatabase': 'project' operator: Failed to resolve scalar expression named 'Temp'
Table schema: FurnaceReadings(Timestamp:datetime, FurnaceId:string, TemperatureC:real)
```

The check compiles the query when the signed-in identity can get a Kusto
token. Otherwise it uses the database schema from the item definition and
tracks simple `project`/`extend` stages. If neither is reachable, a warning is
printed and the check is skipped.

`--dry-run` runs every check and prints the result without creating an
Activator, wiring an Eventstream, or writing a definition. A successful create
reads the persisted definition back and prints a compact summary:

```text
Created trigger 'Furnace stopped' (ID <rule>) on '/Operations.Workspace/Plant.KQLDatabase' - running.
  Activator: /Operations.Workspace/Furnace alerts.Reflex (ID <id>)
  Source:    kqlSource-v1, every 60s, time field Timestamp
  Columns:   Timestamp:datetime, FurnaceId:string, TemperatureC:real
  Split:     FurnaceId (object 'Furnace')
  Condition: NoHeartbeat(duration=10m)
  Action:    EmailMessage: sentTo ops@contoso.com; subject "Furnace alert"; headline "Furnace {Furnace ID} stopped"
  State:     Running (verified from persisted definition)
```

With `--output_format json`, the data has the `trigger get` fields plus
`summary` (`split`, `condition`, `actions`, `state`), `verified`, and
`queryColumns` for KQL sources; `--dry-run` adds `dryRun: true`.

## KQL Database source settings

Source-based listing and lookup follow split-event and attribute references as
well as direct event references. ID lookup also supports a container fallback
when that container has exactly one source and SourceEvent; ambiguous source
bindings are not inferred.

Use the KQL Database item path, not its containing Eventhouse path, so the
source is bound to an exact database. The query interval must be between 60 and
86,400 seconds.

Choose exactly one mode: `--snapshot` for current-state data without a
reasonable timestamp, or event-time ingestion with `--time-field`. The CLI
generates start and end parameters covering the previous hour in UTC. When the
query begins with a declaration, it must contain exactly two datetime
parameters in start, end order. Without a declaration, the CLI prepends one
for `startTime` and `endTime`. Pass `--query-parameters` to override the
defaults or use a different declaration.

```powershell
fab trigger create Operations.Workspace/Telemetry.KQLDatabase $entities `
  --query 'declare query_parameters(startTime:datetime, endTime:datetime); Telemetry | where Timestamp between (startTime .. endTime) | project Timestamp, Value' `
  --interval 300 `
  --time-field Timestamp `
  --ingestion-delay 120
```

`update` accepts the same query, interval, and event-time options.
`update --snapshot` removes event-time settings and query parameters. The CLI writes
the public Fabric Kusto Database reference (`itemId`, `workspaceId`, and
`itemType: KustoDatabase`). It omits `metadata`: the public source schema makes
metadata optional and describes it for Queryset/Dashboard lineage, while some
authoring guidance recommends empty metadata fields. An Eventhouse-only path
is rejected because it does not identify which KQL Database to query.

## Create a Power BI report trigger

Power BI creation requires the Activator source query and matching
`DatasetMetric` definition as inline JSON objects. The CLI validates their
dataset linkage and basic shape, then serializes them into the source's
string-valued `query.queryString` and `metricDefinition` fields. It does not
derive a query from the report visual or verify that measure and dimension
names exist in the semantic model; resolve those from the selected visual and
model before creating the trigger.

```powershell
$powerBiQuery = Get-Content .\activator-query.json -Raw
$metricDefinition = Get-Content .\metric-definition.json -Raw

fab trigger create Sales.Workspace/Revenue.Report $entities `
  --powerbi-query $powerBiQuery `
  --metric-definition $metricDefinition `
  --dataset-id 66666666-7777-4888-8999-aaaaaaaaaaaa `
  --page-id ReportSection `
  --visual-id 1234567890abcdef `
  --measure-name Revenue `
  --interval 300
```

The Power BI source is placed in a `pbiMetrics` container and includes report,
page, visual, dataset, and measure lineage. `--dimension-value` is accepted
only when that value appears in both query filters and the semantic-query
filter in `metricDefinition`. Optional event-time settings use
`--time-axis-filter-template` and `--ingestion-delay`.

The public Power BI source schema and the Skills for Fabric working example
support this payload shape, but report-visual query discovery is not part of
this command. Power BI Activator export/readback can also be unavailable when
PBI ALM export is disabled: a successful definition update is the persistence
signal, while later list/get/update/delete operations still require a readable
Activator definition and surface readback failures.

## Create an Eventstream trigger

The CLI adds an Activator destination to the Eventstream topology, then reads
the service-generated source and `SourceEvent` from the target Activator
definition. With exactly one output stream it is selected automatically; use
`--eventstream-stream` when the Eventstream has multiple output streams:

```powershell
fab trigger create Operations.Workspace/Events.Eventstream $entities `
  --eventstream-stream MainStream `
  --stopped
```

The submitted topology preserves the other definition parts and existing
destinations. An omitted destination ID is generated by the service during
`updateDefinition`; successful readback showed a corresponding
`eventstreamSource-v1` in the Activator. In isolated testing, that generated
destination ID matched the source entity ID and the new destination reached
`Running`. This ID relationship is observed behavior, not a documented
service guarantee: the CLI verifies the binding and refuses to continue if it
cannot establish the exact mapping. A failed or mismatched readback can leave
the destination in the Eventstream, so inspect the topology before retrying.

The Rule must include a supported action row. An isolated attempt with an empty
`ActStep` was rejected by the service, and event payload delivery was not
measured. `--stopped` leaves rule evaluation disabled; otherwise the Rule is
created enabled. No separate publish endpoint was found—the topology update
returned successfully and the destination reported `Running`.

Deleting an Eventstream trigger removes only the destination whose generated
ID and Activator target match the source entity. The CLI then removes its
dedicated source and `SourceEvent` entities while preserving the Eventstream,
Activator, unrelated destinations, and dependencies referenced by another
rule. If either definition update fails, the command reports the partial
operation; it does not claim rollback or atomicity.

## Inspect and update

```powershell
fab trigger list Operations.Workspace
fab trigger get Operations.Workspace --id 11111111-2222-4333-8444-555555555555 --json

fab trigger update Operations.Workspace `
  --id 11111111-2222-4333-8444-555555555555 `
  --input '[{"uniqueIdentifier":"11111111-2222-4333-8444-555555555555","payload":{"description":"Updated description."}}]'

fab trigger update Operations.Workspace `
  --id 11111111-2222-4333-8444-555555555555 `
  --event-type Microsoft.Fabric.ItemUpdateSucceeded

fab trigger start Operations.Workspace --id 11111111-2222-4333-8444-555555555555
fab trigger stop Operations.Workspace --id 11111111-2222-4333-8444-555555555555
fab trigger delete Operations.Workspace --id 11111111-2222-4333-8444-555555555555
```

`get` returns editable downstream entities with object-form
`definition.instance` and resolved SourceEvent IDs. Create input uses the
`$sourceEvent` placeholder; readback and update use the actual ID.
`update --input` accepts an inline JSON array of
partial entities matched by `uniqueIdentifier`. Within each entity, object
members use JSON Merge Patch semantics: omitted properties are unchanged,
`null` removes an object property, and supplied arrays replace the entire array.
Unknown IDs and attempts to add entities are errors. An update must retain a
valid rule-to-source-event reference.

Real-Time Hub event-setting updates accept repeated `--event-type` and optional
`--event-group-type` values only for workspace-scoped event sources. When event
filters change, the CLI rotates the generated source ID and updates its
SourceReference, as required by the public Activator authoring guidance.

## Lookup, permissions, and definition writes

Listing and management inspect the `ReflexEntities.json` definition part of
accessible Activator (`Reflex`) items. Fabric's `getDefinition` contract
requires definition read and write permissions; an authorization failure is
reported rather than treated as an empty result. `--json` uses the CLI's normal
output envelope.

Definition updates replace the complete item definition. The CLI preserves
other definition parts and unrelated entities while replacing the entity array.
There is no public definition ETag/If-Match guarantee used by this command, so
the CLI does not claim atomic protection from concurrent definition edits.
Deletion keeps the Activator item and protects dependencies still referenced
by another rule. `delete` prompts for confirmation unless `--force` is used.

## Source coverage and known blockers

The agreed all-source goal is not reduced to this first verified create path.
Creation is implemented for Real-Time Hub workspace events, KQL Databases, and
caller-configured Power BI reports. Unsupported source families fail
explicitly instead of creating guessed entities:

| Source family | Status | Current blocker |
|---|---|---|
| Real-Time Hub workspace events | Create and source-setting update supported; management uses the stored workspace identity. | Other Real-Time Hub scopes require source-specific connection and permission contracts. |
| Eventstream | Create and delete are supported through guarded topology readback; existing definition lookup and rule management are supported. | The generated destination-ID/source-ID match is observed, not a public guarantee, and event payload delivery was not measured. The command fails closed when readback cannot establish an exact destination-to-Activator mapping. |
| KQL Database / Eventhouse | KQL Database create and source-setting update supported; exact source-item definition management is supported. | An Eventhouse-only path does not identify a KQL Database. |
| Digital Twin Builder / Ontology | Existing definition management where an exact source-item ID is stored. | No verified public source entity payload is documented. |
| Power BI / Report | Create supported when the caller provides a matching query and `DatasetMetric` definition; source settings can be edited with `--input` when readback is available. | The command does not derive or validate query semantics from report visuals or semantic-model metadata. Power BI Activator readback may fail when PBI ALM export is disabled. |
| Queryset / Dashboard / Map | Existing definition management only when the source definition stores the exact artifact ID. | No verified Queryset/Dashboard/Map entity selector is documented; query text alone is not durable provenance. |
| SQL / Warehouse | Not provisioned. | A public programmable source definition contract is not documented. |
| Simulator | Not provisioned. | It has no ordinary backing artifact path. |

For general usage examples, see [Activator Trigger Examples](../examples/trigger_examples.md).
For the public event-consumption definition shape, see [Consume events with Activator REST APIs](https://learn.microsoft.com/en-us/fabric/real-time-hub/consume-events-activator-rest-api)
and [Automate event consumption with REST APIs](https://learn.microsoft.com/en-us/fabric/real-time-hub/automate-event-consumption-rest-api-cicd).
