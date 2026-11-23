# VRelay. From the repository root the same targets are `make vrelay-<target>`.

.PHONY: build test check run release image build-deploy third-party clean

SHELL := /bin/bash
ENV := source scripts/env.sh &&

# Debug build.
build:
	@$(ENV) cargo build

test:
	@$(ENV) cargo test

check:
	@$(ENV) cargo clippy --all-targets -- -D warnings

# Runs `vrelay serve` here with the settings of vrelay.env next to this file
# (written from the example on the first run); `make run MODE=write` runs the
# writer.
MODE ?= serve
run:
	@[ -f vrelay.env ] || cp deploy/vrelay.env.example vrelay.env
	@$(ENV) set -a && . ./vrelay.env && set +a && cargo run -q -p vrelay -- $(MODE)

# Static binary in dist/.
release:
	@bash scripts/build-release.sh

# The relay as a docker image, from that binary (deploy/Dockerfile; the
# release builds the same file for both architectures without docker).
IMAGE ?= rookbeam/vrelay
image: release
	@v=$$(cut -d- -f1 dist/vrelay.RELEASE) && docker build -q -t $(IMAGE):$$v \
		--label org.opencontainers.image.version=$$v -f deploy/Dockerfile . >/dev/null && echo ">> $(IMAGE):$$v"

# The static binary copied into the bin folder of a server kit, which installs
# it from there:  make build-deploy DEPLOY_BIN=<folder>
build-deploy: release
	@if [ -z "$(DEPLOY_BIN)" ]; then echo ">> make build-deploy DEPLOY_BIN=<folder>"; exit 1; fi
	@mkdir -p $(DEPLOY_BIN)
	@cp dist/vrelay dist/vrelay.sha256 dist/vrelay.RELEASE $(DEPLOY_BIN)/
	@echo ">> $(DEPLOY_BIN)/vrelay  $$(cat dist/vrelay.RELEASE)"

# THIRD-PARTY-LICENSES.md from Cargo.lock: run it after the lock changes.
third-party:
	@$(ENV) node scripts/third-party.mjs

clean:
	@rm -rf target dist
