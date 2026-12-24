# gitbutler: --shards 3 --timeout 90
sudo apt-get update -qq; sudo apt-get install -y -qq libdbus-1-dev pkg-config cmake >/dev/null
git config --global user.name t; git config --global user.email t@example.com
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
case $SHARD in
0) cargo test -p but --test but undo > /tmp/t.log 2>&1 || r=1; grep -E "^test |test result|^error" /tmp/t.log | tail -60; [ -z "$r" ] || tail -60 /tmp/t.log; exit ${r:-0};;
1) cargo test -p gitbutler-oplog 2>&1 | grep -E "^test |test result|^error|panicked" | tail -60;;
2) cargo fmt --all -- --check; cargo clippy -p but -p gitbutler-oplog --all-targets -- -D warnings 2>&1 | tail -40;;
esac
