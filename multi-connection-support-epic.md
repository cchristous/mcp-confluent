# Epic: Multi-connection support

The successor epic that #151 deferred. #151 landed single-connection YAML, the
`ServerRuntime` + per-connection `clientManagers` map, predicate-based gating, and the
`handle(runtime, …)` signature — then bolted the door shut with `enforceSingleConnectionOnly()`.
This epic opens that door: let a single server hold multiple connections (the motivating case
being Confluent Cloud via OAuth **and** a local Apache Kafka broker side by side) and route each
tool call to the right one.

## Design spine (decided)

- **Routing policy.** A tool call targets a connection via an optional-at-the-protocol-level
  `connectionId`, resolved against the tool's own `enabledConnectionIds(runtime)`: exactly one
  candidate → auto-route, no arg needed; two or more → `connectionId` required.
- **Schema elegance.** The `connectionId` field appears in a tool's published input
  schema **iff** the tool routes to a connection (`predicate !== alwaysEnabled`) **and**
  `enabledConnectionIds(runtime).length > 1`. Single-connection servers see schemas
  byte-identical to today. A new final `BaseToolHandler.getRegisteredToolConfig(runtime)` wraps
  the handler-authored `getToolConfig()` and injects a required `z.enum([...ids])` when the rule
  fires; handlers stay untouched. (Overridable refinement hook documented as an escape hatch,
  not built.)
- **handle() symmetry.** A `resolveConnection(runtime, toolArguments)` helper reads
  `connectionId` off the raw arguments (the framework already validated it against the registered
  schema) and falls back to the sole enabled id — so handlers never carry `connectionId` in their
  local Zod schema; the base class owns the param on both the publish and consume sides.
- **Guard removal is the capstone, not the opener.** `enforceSingleConnectionOnly()`,
  `runtime.clientManager` (singular), and `getSoleConnection()`/`getSoleDirectConnection()` stay
  in place until every routing tool is migrated — otherwise an un-migrated handler silently
  grabs `[0]`.

## Existing orphan issues folded in

These open, parent-less issues are re-parented under this epic where noted below: #410,
#386, #364, #365, #367. The OAuth-upgrade epic (#319) stays a **sibling** — it answers
"does this tool work against an OAuth connection," orthogonal to "which connection." #366
(config-help) and #289 (configPath Proxy) trail as post-epic polish.

Two orphans are **already satisfied** and should be closed independently rather than carried here:

- **#318** (uniform `args → connection block → env → throw` resolution): `getEnsuredParam` was
  deleted in #363, no handler reads env vars, and every Flink/SR/Kafka handler already resolves
  `args → connection block → throw` through shared helpers.
- **#303** (drop the "must have a service block" refinement): removed in #408 ("Allow direct
  connections with no service blocks"), which is what enables the docs-only / no-service-block
  mode. Its deeper open question — whether an empty `connections: {}` map should boot — is a
  separate, still-open concern, not a blocker for this epic.

---

## 1. Foundation: `connectionId` schema augmentation + `resolveConnection`

The linchpin; everything downstream builds on it.
Adds the routing machinery with **no behavior change** — the guard is still up, so single-connection servers never trip the rule.

The whole approach hangs on one invariant: a tool's input schema is built **once, at registration time**, when `runtime` (and therefore the full set of configured connections) is already in hand.
So the schema can be parameterized by config without any call-time dynamism.

**The augmentation rule.** Inject `connectionId` into a tool's published schema iff the tool routes to a connection **and** it has a real choice:

```typescript
/**
 * The schema actually registered with MCP. Wraps the handler-authored
 * getToolConfig() and, on multi-connection servers, injects a required
 * connectionId enum for tools that route to a connection and have more
 * than one candidate. Single-connection servers (and tools with a single
 * viable connection) get the handler's schema verbatim. @final.
 */
getRegisteredToolConfig(runtime: ServerRuntime): ToolConfig {
  const config = this.getToolConfig();
  const ids = this.enabledConnectionIds(runtime);
  if (this.predicate === alwaysEnabled || ids.length <= 1) return config;
  return {
    ...config,
    inputSchema: {
      ...config.inputSchema, // ZodRawShape spread — no z.object reconstruction
      connectionId: z
        .enum(ids as [string, ...string[]])
        .describe(
          `Which configured connection to target. One of: ${ids.join(", ")}. ` +
            `Discover via list-connections.`,
        ),
    },
  };
}
```

- `predicate !== alwaysEnabled` excludes connection-agnostic tools (docs, the discovery tools from #4).
  Reuses the exact signal `mcp/server.ts` already uses to skip the OAuth login gate, so we don't invent a parallel flag.
- `ids.length <= 1` means a single-connection server **and** a multi-connection server where only one connection is viable for this tool both auto-route with no extra arg.
- The enum is required and constrained to exactly the valid ids, so the framework rejects a missing/bad `connectionId` **before** `handle()` runs.
- An overridable refinement hook is documented as an escape hatch in the issue, not built — no handler needs bespoke per-connection refinement today.

**The consume side.** A new `protected` helper on `BaseToolHandler`, mirroring today's `resolveSoleConnection` return shape so the migration is a drop-in:

```typescript
/**
 * Resolves which connection a tool call targets: the explicit `connectionId`
 * argument when present, else the sole connection enabled for this tool.
 * Throws a listing error when the id is unknown/not-enabled, or when omitted
 * while two or more connections are candidates (the augmented schema makes the
 * latter unreachable in normal MCP flow — this is the defensive backstop).
 */
protected resolveConnection(
  runtime: ServerRuntime,
  toolArguments: Record<string, unknown> | undefined,
): { connId: string; conn: ConnectionConfig; clientManager: BaseClientManager };
```

It reads `connectionId` off the **raw** `toolArguments` — the framework already validated it against the registered schema — rather than off the handler's locally-parsed object, whose `z.object` re-`parse()` would strip the unknown key.
So handlers never carry `connectionId` in their own Zod schema; the base class owns the param on both the publish and consume sides.

**Where a tool calls it.** First line of `handle()`, in place of today's sole-connection grab, before the handler's local `.parse()`:

```typescript
async handle(runtime: ServerRuntime, toolArguments: Record<string, unknown>) {
  const { connId, conn, clientManager } = this.resolveConnection(runtime, toolArguments);
  const args = listSchemasArguments.parse(toolArguments); // connectionId stripped here — harmless
  const registry = await clientManager.getSchemaRegistrySdkClient(/* … */);
  // … downstream resolvers already take connId (e.g. resolveKafkaClusterArgs(args, runtime, connId))
}
```

Per-handler migration is then a one-liner — `resolveSoleConnection(runtime)` (14 sites) and bare `runtime.clientManager` (44 sites) both become `resolveConnection(runtime, toolArguments)` — and `connId` flows into the existing connection-keyed resolvers unchanged.

**Wiring + tests.**

- `mcp/server.ts` registration switches `getToolConfig()` → `getRegisteredToolConfig(runtime)` (one line).
  `print:schema` and existing `getToolConfig()`-based tests are untouched.
- Unit tests pin each branch of the rule: single-conn omits the field; two-conn with a real choice requires it and constrains the enum; two-conn where only one is viable auto-routes; `alwaysEnabled` tools never get it; `resolveConnection` honors an explicit id, falls back to the sole id, and throws a listing error when ambiguous.

New issue.
Supersedes the generic "shared `connectionId` Zod fragment" sketch in #367.

## 2. Move sole-connection / env-arg helpers onto `ServerRuntime` (#410)

Pure refactor preceding the threading. `resolveSoleConnection` and `resolveEnvArg` migrate off
`BaseToolHandler`/free functions onto `ServerRuntime`, reshaped toward the
`resolveConnection(connectionId)` selector form from #1. Simplifies `resolveEnvArg`'s
anonymous-interface arg to a bare param.

Re-parent #410.

## 3. Integration tests gate via `handler.predicate` (#386)

Switch the ~45 `*.integration.test.ts` files from the `enabledConnectionIds(runtime).length === 0`
gate to `handler.predicate(integrationConnection())`. Integration fixtures only ever hold one
connection, so a predicate against that single connection is the right-sized tool — no need to
build a whole `ServerRuntime` to ask an enablement question — and the verdict's `ToolDisabledReason`
replaces each test's hardcoded skip string. Adds an `integrationConnection(): ConnectionConfig`
harness helper and drops the stale `enabledConnectionIds`-gating paragraph from
`tests/harness/runtime.ts`. Now unblocked: its dependency #385 (the `predicate` property) is merged.

This is test-debt cleanup adjacent to the epic rather than a hard multi-connection blocker, but it
lands the clean gating idiom that the §8 two-connection integration test should follow. Re-parent
#386 (or close as standalone test cleanup if you'd rather keep the epic strictly load-bearing).

## 4. Discovery tools: `list-connections` + `describe-connection` (#364, #365)

Ship the pair the routing UX leans on. `list-connections` (no args, `alwaysEnabled`) enumerates
connection ids + blocks-present; `describe-connection` (required `connectionId`) returns the
per-connection non-secret card + `enabled_tools`. These power both the LLM's routing decision and
the ambiguity error message from #1.

Re-parent #364 and #365 (sibling PR or thin stack).

## 5. Thread `connectionId` — P1 domains: Kafka, Schema Registry, Clusters/Environments

First migration wave, on the priority domains. Each handler swaps `resolveSoleConnection(runtime)`
/ `runtime.clientManager` for `resolveConnection(runtime, toolArguments)`; the registered schema
gains `connectionId` automatically via #1 on multi-connection servers. Mechanical per handler.

Child of #367.

## 6. Thread `connectionId` — P2 domains: Flink, Connect, Metrics, Tableflow, Catalog, Billing

Second migration wave, same mechanical change across the remaining domains. On completion, **every
connection-routing handler** resolves its connection explicitly and no caller reaches for a
"sole" accessor.

**The domain enumeration in §5/§6 is a snapshot, not a closed set.** It reflects the handler tree
at authoring time. New tool domains (or new handlers in existing domains) are likely to land before
these waves finish — each one gets its own threading issue cut in §6's mold: the same mechanical
`resolveSoleConnection`/`runtime.clientManager` → `resolveConnection(runtime, toolArguments)` swap,
contributing to the same completion bar below. The bar is measured against the whole tree as it
stands when §7 runs, not against this frozen list.

**Completion bar (grep-verifiable).** When this wave lands, the following sole-connection
accessors must have **zero remaining call sites** — they become dead code that §7 then deletes:

- `BaseToolHandler.resolveSoleConnection()` (and its §2 `ServerRuntime` successor, if it lands as
  a `soleConnection` getter)
- `ServerRuntime.clientManager` (the singular accessor)
- `MCPServerConfiguration.getSoleConnection()`
- `MCPServerConfiguration.getSoleDirectConnection()`

One sibling guard is deliberately **not** on that list yet: `enforceSingleConnectionOnly()` is the
config-parse refinement that still actively rejects a second connection, so it remains _called_ —
and load-bearing — right up until §7 removes it to flip the switch. Listing it here would be a lie:
it's the last thing standing, not the first thing dead. §7 deletes it alongside the now-orphaned
accessors above.

Child of #367.

## 7. Lift the single-connection guards (flip the switch)

The capstone, kept as its **own standalone cleanup phase** — never folded into the §5/§6 threading
waves. It runs only once the §6 completion bar reads clean **tree-wide**, including any domains that
landed late and got their own §6-mold threading issue. Gated behind #1, #5, #6 (and any such
spawned siblings). Remove `enforceSingleConnectionOnly()` (models.ts), the `runtime.clientManager`
singular accessor, and `getSoleConnection()`/`getSoleDirectConnection()`; grep-sweep every remaining
call site to confirm zero before deleting.

**The `fromConfig` multi-OAuth throw stays — by design, not as a stopgap.** The OAuth layer holds
a single token set at a time (one `OAuthHolder`), so at most one OAuth connection is supportable
regardless of how far multi-connection support otherwise advances. Keep the existing throw, but
re-message it from "not yet supported" framing to a permanent-constraint statement so it doesn't
read as a temporary limitation a future release lifts. The lifted ceiling is therefore: **any
number of `direct` connections, plus at most one `oauth` connection.** Add a parse/`fromConfig`
test pinning both halves — N direct connections validate; a second OAuth connection is rejected
with the constraint message.

New issue.

## 8. Multi-connection proof: docs, two-connection example, integration test

Make it real and demonstrated.

A genuine two-connection `config.example.yaml` and a CONFIGURATION.md section documenting the
multi-connection shape.

A new integration test suite that configures **two `direct` connections to two different
Confluent Cloud Kafka clusters**, where **only one of the two connections also carries a `flink:`
block**. The CICD Vault already holds the credentials for both clusters (two api-key/secret pairs,
two `bootstrap_servers`/`rest_endpoint`s, plus the Flink org/env/compute-pool/rest-endpoint for the
Flink-capable connection), so the fixture and harness wiring are the only new work.

Assertions the suite must pin:

- A Kafka tool (e.g. `list-topics`) **requires** `connectionId` — both connections are candidates
  — and routes to the addressed cluster: asserting against connection A returns A's topics, against
  B returns B's, and the two sets differ. Omitting `connectionId` returns the ambiguous-selection
  error listing both ids.
- A Flink tool (e.g. `list-flink-statements`) **auto-routes with no `connectionId`** because only
  the Flink-capable connection satisfies `hasFlink` — proving the §1 "single viable candidate →
  no arg needed" path against live infrastructure, not just unit fixtures.
- `list-connections` / `describe-connection` (from §4) report both connections and the correct
  per-connection `blocks_present` / `enabled_tools` (Flink tools enabled on one connection only).

New issue.

---

## Trailing follow-ons (out of epic sequence)

- **#366 `config-help`** — suggest YAML to unlock a tool. Builds on #6; ships any time after.
- **#289 configPath via Proxy** — predicate-message polish, independent of routing.
