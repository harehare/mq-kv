# Builds the package the playground loads. Needs wasm-pack.
build-wasm:
    wasm-pack build wasm --release --target web --out-dir ../playground/pkg --no-pack

# Serves the playground at http://127.0.0.1:8765
playground: build-wasm
    python3 -m http.server 8765 --bind 127.0.0.1 --directory playground

# Tests what the playground runs, natively.
test-wasm:
    cargo test --manifest-path wasm/Cargo.toml
