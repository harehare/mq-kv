# Builds the package the playground loads. Needs wasm-pack.
build-wasm:
    wasm-pack build wasm --release --target web --out-dir ../playground/pkg --no-pack

# Installs what the page needs, its Node too. Needs pnpm.
install-playground:
    cd playground && pnpm install

# Serves the playground at http://127.0.0.1:8765, reloading as it is edited.
playground: build-wasm install-playground
    cd playground && pnpm dev

# Builds it as static files in playground/dist.
build-playground: build-wasm install-playground
    cd playground && pnpm build

# Builds what is served: the page in docs, the book and the playground beside it.
build-site: build-playground
    mdbook build docs/books
    rm -rf docs/playground
    cp -R playground/dist docs/playground

# Type-checks and tests the page. Needs `build-wasm` to have run.
test-playground: install-playground
    cd playground && pnpm exec tsc --noEmit && pnpm test

# Tests what the playground runs, natively.
test-wasm:
    cargo test --manifest-path wasm/Cargo.toml

# Fuzz one of resp, rdb, aof or commands for some seconds. Needs nightly and cargo-fuzz.
fuzz target seconds="60":
    mkdir -p fuzz/corpus/{{target}} fuzz/seeds/{{target}}
    cargo +nightly fuzz run {{target}} fuzz/corpus/{{target}} fuzz/seeds/{{target}} -- -max_total_time={{seconds}} -rss_limit_mb=1024 -timeout=10 {{ if target == "commands" { "-dict=" + justfile_directory() / "fuzz/commands.dict" } else { "" } }}
