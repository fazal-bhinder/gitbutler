sudo apt-get update -q >/dev/null; sudo apt-get install -yq libdbus-1-dev pkg-config cmake >/dev/null
cargo test -p but --test but zz_ -- --nocapture --test-threads 1 2>&1 | tail -700
