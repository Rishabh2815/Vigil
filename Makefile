.PHONY: test lint release e2e chaos bench eval up
test:    ; cargo test
lint:    ; cargo fmt --check && cargo clippy --all-targets -- -D warnings
release: ; cargo build --release
e2e:     release ; bash scripts/e2e.sh
chaos:   release ; python3 scripts/chaos.py
bench:   release ; ./target/release/vigil-eval bench && bash scripts/bench-http.sh
eval:    release ; ./target/release/vigil-eval quality
up:      ; docker compose up --build
