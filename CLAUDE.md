# Dagobert

LLM/DAG orchestration platform in Zig 0.16. See `README.md` for the layout and workflow format.

- Follow `.specify/memory/constitution.md`; new features go through the `/speckit-*` skills.
- Run `make check` before calling work done; `zig build test -Dtest-filter="part of its name"` runs one test.
- Tests run under ThreadSanitizer, which only works with `use_llvm = true` in `build.zig`; keep it.
- In `Engine.run`, one task owns all scheduling state (`src/Scheduler.zig`, sans-I/O). Node tasks only send results.
- Cancelation is `std.Io`'s: return `error.Canceled` or clean up, never swallow it.
- Zig errors carry no text, so functions that reject user input explain it through a `diag` argument.
- New node types go in `src/executor/<type>.zig` and are registered in `src/main.zig` (and `src/wasm.zig` if portable in-WASM).
