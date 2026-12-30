# Dagobert

An orchestration platform for LLM workflows, described as DAGs in YAML.

**Status: early.** The engine runs DAGs of shell commands. LLM nodes, persistence, an API and a UI
do not exist yet.

## Quick start

Requires Zig (version in `build.zig.zon`) on Linux or macOS. The first build downloads libyaml, which
is compiled into the binary.

```sh
make build
./bin/dagobert validate examples/diamond.yaml
./bin/dagobert run -concurrency 4 examples/diamond.yaml
```

Results are printed to stdout as JSON, and logs go to stderr.

## Workflows

```yaml
name: example
nodes:
  - id: fetch
    type: shell
    with:
      command: echo "raw data"
  - id: shout
    type: shell
    depends_on: [fetch]
    with:
      command: tr '[:lower:]' '[:upper:]'
```

- Nodes run in parallel as soon as their dependencies succeed.
- A failed node skips everything downstream; independent branches continue.
- A `shell` node receives its direct dependencies' outputs on stdin as JSON: `{"fetch": "raw data"}`.

Workflows run commands with your permissions, so only run files you trust.

## Layout

| Path | Purpose |
| --- | --- |
| `src/main.zig` | CLI and node type registration |
| `src/dag.zig` | Graph validation and ordering |
| `src/yaml.zig` | YAML parsing, on top of libyaml |
| `src/workflow.zig` | Workflow format |
| `src/Engine.zig` | Scheduler |
| `src/Executor.zig` | The interface node types implement |
| `src/executor/*` | Node types |
| `src/Logger.zig` | Structured logs |
| `.specify` | Spec Kit templates, scripts and [constitution](.specify/memory/constitution.md) |
| `specs` | Feature specs, created by Spec Kit |

To add a node type, implement `Executor` and register it in `src/main.zig`.

## Developing features

This project uses [Spec Kit](https://github.com/github/spec-kit). In Claude Code, run
`/speckit-specify <what you want>`, then `/speckit-plan`, `/speckit-tasks` and `/speckit-implement`.
Run `make check` before merging.
