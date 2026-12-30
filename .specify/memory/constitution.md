<!--
Sync Impact Report (remove before committing)
- Version change: 0.1.0 → 0.2.0 (draft)
- Changed: the language is Zig instead of Go (Technical Constraints); paths and tool names in
  principles II and IV follow. No principle changed in substance.
- TODO: RATIFICATION_DATE, to be set when the maintainer accepts this draft (then bump to 1.0.0)
-->
# Dagobert Constitution

## Core Principles

### I. Validate Before Running
A workflow MUST be fully validated before any node starts: its structure, dependencies, cycles,
node types and node configuration. Unknown fields MUST be errors. Validation MUST have no side
effects. Rationale: nodes cost money and change things, so a typo must not surface halfway through.

### II. Small Core, Pluggable Nodes
The engine MUST NOT contain logic specific to a node type or an LLM vendor. New capabilities MUST
be added as executors behind the `Executor` interface. `src/dag.zig` MUST NOT import other project
files. Rationale: providers change faster than scheduling does.

### III. Predictable Execution
A node MUST start only after all its dependencies succeed. A failure MUST skip its downstream nodes
and MUST NOT stop independent branches. Concurrency MUST be bounded, and cancellation MUST reach
running nodes. LLM output is non-deterministic; scheduling around it MUST NOT be.

### IV. Tests Without the Network (NON-NEGOTIABLE)
Every behaviour change MUST include tests, and they MUST pass under ThreadSanitizer. The default
test suite MUST NOT need network access, credentials or paid APIs. Tests against live providers MUST
be opt-in.

### V. Observable and Safe
Every node MUST log its start, outcome and duration. LLM nodes MUST also report model and token
usage. Secrets MUST come from the environment and MUST NOT appear in workflow files, logs or git.
Node output MUST be treated as untrusted data and MUST NOT be interpolated into shell commands.

## Technical Constraints

- The language is Zig; the minimum version is the one in `build.zig.zon`.
- The standard library is preferred. Each new dependency MUST be justified in the feature's plan.
  libyaml is used because Zig's standard library has no YAML parser.
- Workflows are declarative YAML. Results go to stdout as JSON and logs go to stderr.
- `dagobert run` MUST work as a single binary with no external services. Persistence or distributed
  execution MUST be optional.

## Development Workflow

- Features follow Spec Kit: specify, clarify when ambiguous, plan, tasks, implement. Bug fixes,
  documentation and refactors that keep behaviour unchanged may skip it.
- Feature artifacts live in `specs/<feature>/` and are committed with the code.
- `make check` MUST pass before merging.

## Governance

This constitution takes precedence over other project conventions. Amendments are made by pull
request, stating the reason and any migration needed. Versions follow semantic versioning: MAJOR
for removing or redefining a principle, MINOR for adding or materially expanding one, PATCH for
clarifications. Every plan MUST pass its Constitution Check, and any violation MUST be justified in
the plan's Complexity Tracking table.

**Version**: 0.2.0 | **Ratified**: TODO(RATIFICATION_DATE): pending maintainer review | **Last Amended**: 2026-12-22
