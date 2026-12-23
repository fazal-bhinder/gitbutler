sudo apt-get update -q >/dev/null; sudo apt-get install -yq libdbus-1-dev pkg-config cmake >/dev/null
case $SHARD in
0) cargo test -p but --test but undo_refuses_ -- --nocapture --test-threads 1 2>&1 | tail -80; cargo test -p but --test but 2>&1 | tail -150;;
1) cargo test -p gitbutler-oplog -p but-oplog 2>&1 | tail -80; cargo fmt --all -- --check | head -60; cargo clippy -p gitbutler-oplog -p but --all-targets -- -D warnings 2>&1 | tail -40;;
2) cargo test -p but-api -p gitbutler-branch-actions -p but-transaction 2>&1 | tail -80;;
esac
