# Lume 开发者入口
# 需要：Rust（rust-toolchain.toml）、Node.js 22、npm、Python 3。
# 目标名保持稳定，CI 与文档都引用它们；详细说明见 docs/verification.md。

CARGO   ?= cargo
NPM     ?= npm
PYTHON  ?= python3

.PHONY: help build build-release test fmt fmt-check lint architecture console \
        verify-static verify-smoke verify-standard verify-kafka verify-flink \
        verify-browser verify-all bench clean clean-generated

help:
	@echo "make build            # 构建全部二进制与示例"
	@echo "make test             # 全工作区 Rust 测试"
	@echo "make fmt-check lint   # rustfmt 检查与 clippy -D warnings"
	@echo "make console          # npm ci + 生产构建 Console"
	@echo "make verify-static    # fmt/clippy/test/架构/Console（约 1 分钟）"
	@echo "make verify-smoke     # 快速冒烟：核心本地验收子集"
	@echo "make verify-standard  # 72 个标准本地验收套件（约 1.5 小时）"
	@echo "make verify-kafka     # 26 组真实 Docker Kafka 矩阵"
	@echo "make verify-flink     # 18 个固定 Flink 2.0.0 差分套件"
	@echo "make verify-browser   # 默认 Playwright 套件"
	@echo "make verify-all       # 全部分层验证（约 2.5 小时）"
	@echo "make bench            # release 构建的本地性能基线（写入 test-results/perf-baseline.json）"
	@echo "make clean            # 删除构建产物 target/"
	@echo "make clean-generated  # 删除 target/、test-results/、.lume/、Console dist"

build:
	$(CARGO) build --locked --workspace --bins --examples

build-release:
	$(CARGO) build --release --locked --workspace --bins --examples

test:
	$(CARGO) test --workspace

fmt:
	$(CARGO) fmt --all

fmt-check:
	$(CARGO) fmt --all --check

lint:
	$(CARGO) clippy --workspace --all-targets -- -D warnings

architecture:
	$(PYTHON) scripts/check_architecture.py

console:
	$(NPM) --prefix web/lume-console ci
	$(NPM) --prefix web/lume-console run build

verify-static: fmt-check lint test architecture console
	@echo "static verification passed"

# 最近一轮 keyed/批/恢复能力与核心单机链路的快速子集；CI 与本地迭代使用。
verify-smoke: build
	$(PYTHON) scripts/verify_all.py --tier static --tier smoke

verify-standard:
	$(PYTHON) scripts/verify_all.py --tier standard

verify-kafka:
	$(PYTHON) scripts/verify_all.py --tier kafka

verify-flink:
	$(PYTHON) scripts/verify_all.py --tier flink

verify-browser:
	$(PYTHON) scripts/verify_all.py --tier browser

verify-all:
	$(PYTHON) scripts/verify_all.py

bench: build-release
	$(PYTHON) scripts/perf_baseline.py --binary target/release/lume

clean:
	$(CARGO) clean

clean-generated:
	$(CARGO) clean
	rm -rf test-results .lume web/lume-console/dist web/lume-console/test-results
