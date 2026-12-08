# rpi-mesh — build & install the plugin dylib into ~/.rpi/agent/extensions
#
# The installed dylib MUST be removed before copying, on every platform.
# Overwriting the file in place keeps the same inode, and a running or new
# process then maps a mix of old and new pages for it: on macOS the kernel
# kills the process (CODESIGNING Invalid Page — stale cached signature
# pages); on Linux live processes fault in new code at old offsets.
# `rm` first forces a fresh inode.

UNAME_S := $(shell uname -s)
EXT_DIR ?= $(HOME)/.rpi/agent/extensions
ifeq ($(UNAME_S),Darwin)
EXT_SUFFIX := .dylib
else
EXT_SUFFIX := .so
endif
DYLIB := librpi_mesh$(EXT_SUFFIX)

.PHONY: install build reinstall test ci smoke clean help
.DEFAULT_GOAL := help

build: ## cargo build --release for the mesh plugin
	cargo build --release -p rpi-mesh

install: build ## build + replace the installed dylib (rm first — see note above)
	rm -f $(EXT_DIR)/$(DYLIB)
	cp target/release/$(DYLIB) $(EXT_DIR)/
ifeq ($(UNAME_S),Darwin)
	@codesign -v $(EXT_DIR)/$(DYLIB) \
		&& echo "installed → $(EXT_DIR)" \
		|| echo "warning: codesign check failed"
else
	@echo "installed → $(EXT_DIR)"
endif

reinstall: ## copy the already-built dylib without rebuilding
	rm -f $(EXT_DIR)/$(DYLIB)
	cp target/release/$(DYLIB) $(EXT_DIR)/
ifeq ($(UNAME_S),Darwin)
	@codesign -v $(EXT_DIR)/$(DYLIB) \
		&& echo "installed → $(EXT_DIR)" \
		|| echo "warning: codesign check failed"
else
	@echo "installed → $(EXT_DIR)"
endif

test: ## run the workspace unit tests
	cargo test -p rpi-mesh-core -p rpi-mesh --locked --lib

ci: ## run the same checks as the CI 'checks' job (fmt + test + clippy)
	cargo fmt --check -p rpi-mesh-core -p rpi-mesh
	cargo test --locked -p rpi-mesh-core -p rpi-mesh
	cargo clippy --locked -p rpi-mesh-core -p rpi-mesh --all-targets --no-deps -- -D warnings

smoke: ## end-to-end against a real rpi binary (RPI_BIN to override)
	scripts/smoke.sh $(RPI_BIN)

clean: ## remove release artifacts
	cargo clean

help: ## show this help
	@grep -E '^[a-z_-]+:' $(MAKEFILE_LIST) | awk -F: '{printf "  make %-12s %s\n", $$1, $$2}'
