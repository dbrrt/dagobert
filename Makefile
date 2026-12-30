.PHONY: build test check

build:
	zig build -Doptimize=ReleaseSafe --prefix .

test:
	zig build test --summary all

check: test
	zig fmt --check build.zig build.zig.zon src
