# Property graphs and measurement history

A graph answers questions such as *Which meters did this feeder supply at noon?* or *Which temperature channels belonged to the living room when these samples arrived?* Store the links once and keep the readings in their existing measurement tables. Graphs, tables, Influx names and signal IDs belong to one native database.

## Try the two trees

From the repository root, build the debug binary and start the disposable demo. Use the same Node environment as the [test suite](testing.md). The server itself is Rust and embeds the dashboard.

```sh
cargo build --locked --bin monsterdb
npm ci --prefix api
npm --prefix api run demo:graphs
```

Open either printed dashboard link to preload its graph, UTC instant and chart range. The demo prints PostgreSQL and read-only loopback MCP addresses. Use database and user `lab`. Ctrl+C stops the process and removes the demo directory.

```text
home / House                          functions / Sensor groups
├─ Living Room                        ├─ Temperature-Sensors
│  ├─ t1  D1 temperature °C   ─────────┤  ├─ t1
│  ├─ h1  D1 humidity %               │  ├─ t2
│  └─ p3  D3 power W                  │  └─ t4
├─ Kitchen                            ├─ Humidity-Sensors
│  └─ t2  D2 temperature °C           │  └─ h1
└─ Bedroom                            └─ Power-Meters
   └─ t4  D4 temperature °C              └─ p3
```

This picture is accurate one second before the move. Both channels of D1 move to Kitchen at **2026-01-01 12:00:30 UTC**. The functional classification stays put.

1. Choose **Graphs**, `home`, and enter `2026-01-01T12:00:29Z` in **As of UTC**. Apply it and select **Living Room**. You should see three signals from two devices. Inspect a channel’s memberships, links and history. Add Living Room to the query.
2. Switch to `functions`, select **Temperature-Sensors**, then **Add to query**. Use **All groups**. The two roots survive navigation. Configure individual roots to restrict edge kinds, direction or depth.
3. Set the chart window to `2026-01-01T12:00:00Z` through `2026-01-01T12:01:00Z`. Choose one minute, mean and **At sample time**. **Resolve** shows inventory, paths and generated SQL. **Run query** gives one sample for t1 with mean **20 °C**. The next reading, 22 °C, belongs to Kitchen.
4. Choose **Freeze at browse time** and resolve again. The same minute now contains both samples for t1, mean **21 °C**. The frozen instant chooses group membership. Device and field bindings still follow sample time.
5. **Open SQL** carries the statement and typed parameters into the editor. Run, cancel, inspect the plan, page, chart or use the query log there. A change to a graph or catalog can invalidate an old template. Resolve again if prompted.

[Sources](../tests/graph/fixtures/sources.sql) include a wide climate table, a quoted table called `"Meter_Input.Watt"` and a shared events table. [Signals](../tests/graph/fixtures/signals.json), [locations](../tests/graph/fixtures/home.json), [classes](../tests/graph/fixtures/functions.json) and the [move](../tests/graph/fixtures/move.json) are separate, executable test inputs. See the [MCP guide](mcp.md#graph-tools) for creating both in two calls.

## Industrial examples

Run `node api/graph-industry.mjs` to build an equipment network and a separate measurement hierarchy in an isolated database. The [example client](../api/graph-industry.mjs) creates each graph with one MCP call over [synthetic plant telemetry](../tests/graph/fixtures/telemetry.sql). It verifies these answers for the 22:00–06:00 UTC shift starting January 1, 2026.

| Question | How the example answers it |
| --- | --- |
| Which bearing ran hottest on Line 2? | Intersect Line 2 with the bearing group at sample time. Order the raw readings by temperature and time. Pump A reached 84 °C at 23:15. It left the line at midnight, so the 120 °C sample at that instant is excluded. |
| Which downstream pressure signals changed around valve V7 closing? | Find the transition in the Boolean state channel. Follow only outgoing `FLOWS_TO` links and intersect with the pressure group. In the minutes on either side of midnight Pipe 1 changes from 42 to 30 bar, while Pipe 2 stays at 18 bar. An upstream change is excluded. Timing and connectivity alone cannot establish cause. |
| Which rooms served by AHU-1 exceeded 1,000 ppm while ventilation was off? | The [ventilation query](../tests/graph/fixtures/ventilation.sql) follows two different link types, joins the CO₂ series and uses `lead` to construct operating intervals. Only Lab at 00:00 qualifies. The reading at 00:30 is outside the off interval. |

For a real status signal, include the last state before the start of the window, or treat the period before the first event as unknown. The example has a known initial state. For power hierarchies, keep feeder readings and downstream meters in separate groups to avoid counting the same load twice. For silent gateways, compare the expected inventory against the last reading per series. The [network tests](../api/graph-network.mjs) exercise reverse traversal, redundant paths, outages and instrument replacement.

## Build a graph on existing data

Choose the correct database and **New graph**. A managed **Tree** supports one active parent at a time and requires one root. It rejects self-links, incoming root links, overlapping parents and cycles, including scheduled ones. Signals are leaves. A managed **Network** allows parallel links, multiple parents and cycles. A **Mapped** graph projects existing SQL rows. Its sources remain editable through SQL. The wizard shows the projection and validates keys, labels and column types before applying it.

- Use the locations, groups or plant template, or pick your own names and labels. IDs distinguish rooms with identical names. Add aliases for search. Optional properties are JSON objects. The UI displays names, properties and source labels literally.
- **Attach** from existing signals to reuse a channel across graphs. To register a new one, select the published source, individual field, tags, device, unit and quantity. A sensor with temperature and humidity has two scalar channels. Classifying temperature never automatically classifies humidity.
- Preview a binding before saving. Discovery does not scan the readings. The series count can be unknown. **Preview samples** runs a bounded query on demand. Check each selected field and review the exact tags and duplicate warnings. Sample previews show the ten latest points from the source on the specified UTC day. They can include times before the proposed attachment.
- **Links** lists current relationships. **History** includes scheduled and closed periods. Node search previews up to 16 incoming links. Use **Choose incoming link** for larger sets and select a particular link on any page.
- **Move** closes an old link and creates a new one. Select the related channels to move a whole device. Schedule the change using its UTC boundary. **Unlink** ends just that membership. **Retire** closes a node and its incident links. Remove future links first. Ending a link exactly at its start cancels it.
- **Rebind** changes where a shared signal reads its samples. End a binding without a replacement to leave a gap. Review affected graphs and confirm. Use a new signal ID for a different scalar type. Display-name edits apply to all history and never change sample identity.
- **Drop graph** removes the projection and its managed memberships. Other graphs, shared signals, bindings, Influx names and source tables remain. Referencing SQL views must be dropped first. Managed backing rows are protected from direct SQL changes. The generated DDL describes logical node and link projections. Use the managed wizard or batch API to recreate their policies and private registry. Only mapped DDL references directly selectable source tables.

### Explore a graph as a network

**Graphs** has three views. **Tree** shows one branch below another. **List** shows the same nodes without a diagram. **Network** draws nodes and links.

- **Network** layout places linked nodes close together, so groups become visible. **Layers** places each node by its shortest distance from the focused node: what leads to it on the left, what follows on the right. Use it for clear directions such as a power supply. Cycles and several parents are fine in both.
- The same nodes and links always get the same layout. Selecting a node moves nothing. A node you drag stays there until **Reset layout**. The positions also survive opening another graph. They live in the browser page and are gone after a browser reload.
- The symbol and its color follow from the kind of a node. Signals are diamonds. The legend below the drawing names the kinds.
- Names appear as far as there is room for them. Zoom in for more. Point at a node or move the keyboard focus to it for its full name. Point at a link for its kind, direction and validity. Link kinds also appear for the selected node and when you zoom in.
- Selecting a node highlights its links and direct neighbors. Click the background to end the highlight.

| Action | Mouse or touch | Keyboard |
| --- | --- | --- |
| Zoom | Ctrl + wheel, pinch, or the buttons. In full screen the wheel alone | `+` and `-` |
| Show everything | **Fit** | `0` |
| Move the view | Drag the background | Arrow keys on the drawing |
| Go to another node | | Tab into the drawing, then arrow keys |
| Select | Click | Enter |
| Load the neighbors | Double-click, or **Load neighbors** in the details | **Load neighbors** |
| Leave full screen | **Leave full screen** | Esc, which closes an open dialog first |

Full screen includes the search, the filters and the details. **Hide details** gives the drawing the whole width. If the browser refuses full screen, the drawing fills the window instead.

#### Load more nodes

The drawing starts with up to 250 nodes around the focused node. **More** adds the next ones. **Load neighbors** adds what is one step away from a node, also beyond the chosen depth. Direction, edge kinds and **As of UTC** apply to both. Nodes that are already there keep their place. Densely linked nodes can arrive in smaller pages. A search result opens in the drawing together with its neighbors.

The line below the drawing shows, for example, `250 of 1,221 nodes · 480 of 2,600 links`. The first numbers are what is drawn. The totals count everything stored in the graph, also ended and scheduled nodes and links, and do not depend on the filters. While more pages are left, the line also says how many more nodes match the filters.

At most 1,000 nodes and 2,000 links are drawn. A message says when a limit is reached. Links that connect a node to the rest come first. Focus on another node or use the filters to see a different part. See the [measurements](graph-validation.md#network-drawing).

If the graph changes before you load more, the page asks you to reload. The reload keeps the zoom and the place of each node that still exists.

### Choosing edge kinds

The dashboard, GraphQL and MCP follow **all edge kinds** by default in managed trees, managed networks and mapped graphs. Leave **Edge kinds** blank in the dashboard or omit `edgeKinds` or send `[]` on a selector. Direction, time and depth still apply. The graph's default kind fills in the kind of a new link when you omit it during creation.

For example, a house network might link to a sensor by room through `PLACEMENT` and by function through `CLASSIFICATION`. An unfiltered search reaches the sensor along either path and counts the signal once. Enter `PLACEMENT` to follow only room links. Enter `PLACEMENT, CLASSIFICATION` to allow either kind at each hop and exclude other kinds. In GraphQL or MCP the corresponding filter is `"edgeKinds": ["PLACEMENT", "CLASSIFICATION"]`.

Earlier builds restricted unfiltered managed queries to the graph's creation kind. To retain that behavior, specify the kind explicitly on each selector, for example `"edgeKinds": ["CONTAINS"]`. Existing graphs need no migration.

### What gets bound

| Source | Binding choice |
| --- | --- |
| Native or published measurement | Select a single field and every published tag by its exact name. Published column aliases resolve to the underlying roles. |
| One table per channel | Preserve dots, case and spaces. Use source `Meter_Input.Watt`, field `value`, tag `Type`. SQL quotes the whole table name. |
| Consolidated readings | Select `tag` and `type`. For all duplicate occurrences explicitly use `ANY` for `occurrence` and set `allowFanout`. |
| Shared Influx table | Select the external measurement name and all other tags, then the correct numeric, text or Boolean field. Table and database aliases resolve to the native source. |
| Lookup or SQL alias | Lookup tags reflect current joined values. Use dated links for history. A registered read-only Influx query retains its own identity and can cost more to scan. A source must never depend on the virtual sample relations, even through SQL views. |

Tag modes are `EXACT` with a nonempty string, `ABSENT` without a value and `ANY` with explicit fan-out consent. The full tag tuple distinguishes series. Two stored occurrences at one timestamp remain separate points. Multiple paths to the same point never multiply it in the generated charts. Overlapping bindings to one signal or to provably identical physical coverage are rejected. Two independent derived queries might describe the same physical data. Choose one canonical source in that case.

## SQL and time

MonsterDB implements a bounded subset of SQL/PGQ. `CREATE PROPERTY GRAPH` stores a mapping, `GRAPH_TABLE` is a relational FROM item, and `DROP PROPERTY GRAPH` removes the mapping. TREE and NETWORK are managed edit policies. They are separate from the SQL syntax. Use a dedicated edge relation per mapped graph. Inspect names and generated DDL with `SELECT * FROM monsterdb.property_graphs`.

For an existing plant, first run [plant.sql](../tests/graph/fixtures/plant.sql) and [plant-data.sql](../tests/graph/fixtures/plant-data.sql) in a fresh database. This query returns M at depth 2.

```sql
SELECT meter_id, min(hops) AS depth
FROM GRAPH_TABLE (plant
    MATCH (t IS asset)-[e IS plant_link WHERE e.kind = 'SUPPLIES']->{1,8}(m IS asset)
    WHERE t.id = 'T1' AND m.kind = 'METER' AND m.id <> t.id
    COLUMNS (m.id AS meter_id, count(e.id) AS hops,
             max(e.valid_from) AS lo, min(e.valid_to) AS hi)
) AS paths
WHERE lo <= TIMESTAMPTZ '2026-12-24 12:00:00+00'
  AND (hi IS NULL OR TIMESTAMPTZ '2026-12-24 12:00:00+00' < hi)
GROUP BY meter_id
ORDER BY depth, meter_id;
```

The [power query](../tests/graph/fixtures/power.sql) computes 10 W. A path is valid when **all** its links overlap at the sample instant. Start times are inclusive, end times exclusive. The link closes at :30. The 90 W reading at :30 is excluded. Ordinary SQL transactions can close and open mapped links together. The writer sees its own pending rows and concurrent readers see their own snapshots.

- Map one vertex and one edge relation with single TEXT primary keys and two TEXT endpoint references. Expose just the required properties. Project `signal_id` and the vertex key for managed-style resolution of mapped entities. Project both `valid_from` and `valid_to` for dated links. Both are timestamps, with NULL for an open end. Without a temporal mapping a link is always effective.
- Use `IS` for static labels and `WHERE e.kind = 'SUPPLIES'` for a per-edge property predicate. Walk outgoing `->`, incoming `<-`, or either way `-`. Chain edges or use bounded repeats such as `->{1,8}`. Use explicit output names in `COLUMNS`. Use `count`, `min` or `max` for a repeated edge property. Unsupported constructs and unbounded repetitions are errors.
- Raw SQL preserves walk multiplicity. Two paths can return two rows for one meter. Use `DISTINCT` for unique endpoints or `EXISTS` for sample eligibility. For a dated path use the latest start and earliest non-null end. Filter the resulting interval at the requested instant. Do not combine links that were active at different times.
- `monsterdb.signals`, `monsterdb.signal_bindings` and the typed sample relations such as `monsterdb.signal_samples_f64` are MonsterDB extensions. They read the same pinned snapshot. Use the [inventory](../tests/graph/fixtures/inventory.sql), [device](../tests/graph/fixtures/devices.sql) and [combined minute](../tests/graph/fixtures/minute.sql) examples for the demo. Bind `living`, `temp` and the chart bounds as parameters for the minute query.
- **ANY** combines membership intervals by union. **ALL** intersects them by signal ID and time. The query service builds SQL for the entire selector, independent of how many inventory pages a client has opened. Numeric output stays grouped by signal, series and unit. Text and Boolean channels support raw values, last seen and counts. The table retains full numeric text. The dashboard switches to table view when a chart could round a large integer or decimal. Convert power to energy using the actual sampling intervals.

### Grafana

Use the PostgreSQL data source and the same native database. Start with **Table** format and the displayed SQL. Grafana's SQL editor needs SQL expressions in place of driver parameters. For example, replace the two example root parameters with the fixed SQL literals `'living'` and `'temp'` and the start and end parameters with `$__timeFrom()` and `$__timeTo()` in the [minute example](../tests/graph/fixtures/minute.sql). Change its time alias to `time` and order by time for a time series panel. Preserve the exclusive upper bound. Never interpolate unchecked user input. For long-lived panels use a reviewed query with stable identifiers and explicit intervals. Generated templates include a revision guard intended for interactive replay. InfluxQL and PromQL keep their existing syntax.

## Inventory and diagnostics

The browser uses the [GraphQL operations](../api/examples/dashboard.graphql) against the serving node. Catalog grants reveal definitions. Topology, derived names, sources, binding previews and query results require data read access. Write controls require a writable node and the applicable grants. Passive nodes can serve a lagging snapshot. Check the node status and observation time.

| Symptom | Action |
| --- | --- |
| Empty selection | Check graph, time, direction, link kind and maximum depth. Search by ID for an unambiguous node. |
| UNBOUND | A signal exists with no binding for this period. Check history or provide a time-valid binding. |
| INVALID or a conflict warning | Inspect the listed IDs and ranges. Repair the underlying rows or close the conflicting link or binding by ID. Refresh and resolve again. |
| NO_DATA | A complete bounded query found no samples for a bound channel. Check the source, tags, time range and ingestion. A truncated page cannot establish silence. |
| Stale cursor or revision conflict | Reload the definition and membership. Reapply the intended patch against the new revision. A stale query must be resolved again. |
| Limit or cancellation | Narrow the selection or time span, split the request, or reduce depth. Do not report a partial aggregate as complete. |

The default all-descendants search fails if unseen intervals continue beyond 32 hops. An explicit depth requests that bounded neighborhood. Up to 16 roots and 16 kinds per selector are accepted. Topology reads allow 100,000 rows and 32 MiB of projected row data per source, including the shared registry. Traversal has a one-million-step work limit and at most 1,024 merged intervals per visited node. Discovery also bounds expanded results, including paths, to a 32 MiB accounting budget. Graph pages are limited to 4 MiB and neighborhoods to 2,048 returned links. SQL accepts up to 32 patterns and bounds raw traversal results. Typed scans accept at most 1,024 candidate bindings. See the [validation report](graph-validation.md) for measured costs and reproduction steps.

## Replication and upgrades

Graph definitions follow the catalog owner. Managed edits publish one replicated command containing the graph change, individual ordinary registry rows and a replayable receipt. Derived adjacency lists live for one query. No background graph service, YAML table list or new data directory is required. Checkpoints, snapshot transfer and backups carry the ordinary rows and definitions.

The SQL from **Open SQL** can travel between synchronized replicas. Its reserved `__mdb_at_…` aliases identify the projected nodes, links and relevant signal bindings, along with the catalog version. Keep those aliases intact for replay. A writer with a different projection rejects the selection until you resolve again or the writers agree. New readings remain visible under the normal SQL snapshot rules. Inventory cursors are specific to the node, caller and observation. Start a new page sequence after changing nodes.

In active/active, the connected owner creates and drops projections. Either writer can edit existing managed rows under the usual write policy. A revision prevents local lost updates. Disconnected edits to different keys can both survive. Same-key edits follow the existing row clock rule. After reconciliation, competing parents, cycles, dangling links and conflicting bindings can invalidate an interval. Consult both nodes’ warnings, close a conflicting link at the start of the overlap, or specify the exact binding ID in **Rebind**. Then verify agreement at instants on each side of the change. See [replication modes](replication-modes.md).

Older checkpoints load with an empty graph catalog. Before upgrading, take a verified backup and upgrade every writer, voter and recovery node before enabling graph edits. A version without graph support cannot replay the new operations. Use a pre-upgrade backup if a rollback is necessary.
