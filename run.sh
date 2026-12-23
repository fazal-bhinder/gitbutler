sudo apt-get update -qq; sudo apt-get install -y -qq libdbus-1-dev pkg-config cmake >/dev/null 2>&1
export CARGO_PROFILE_DEV_DEBUG=0
cargo fmt -p but -- --check; cargo clippy -p but --all-targets -- -D warnings 2>&1 | tail -40
