.PHONY: build wasm test test-web check

build:
	zig build -Doptimize=ReleaseSafe --prefix .
	zig build wasm -Doptimize=ReleaseSmall --prefix .

wasm:
	zig build wasm -Doptimize=ReleaseSmall --prefix .

test:
	zig build test --summary all

test-web: build
	node web/test.mjs

check: test wasm
	zig fmt --check build.zig build.zig.zon src
