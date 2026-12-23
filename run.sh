sudo apt-get update -q >/dev/null; sudo apt-get install -yq libdbus-1-dev pkg-config cmake >/dev/null
case $SHARD in
0) cargo test -p but --test but 2>&1 | tail -150;;
1) cargo fmt --all -- --check; cargo test -p gitbutler-oplog -p but-oplog 2>&1 | tail -20; cargo clippy -p gitbutler-oplog -p but --all-targets -- -D warnings 2>&1 | tail -40;;
2) cargo test --no-fail-fast -p but-api -p gitbutler-branch-actions -p but-transaction 2>&1 | grep -v "^test .*ok$" | tail -150;;
3) git fetch -q --depth 5 https://github.com/gitbutlerapp/gitbutler.git 183be9212ca4b227faeafa9dcdeb97a4a9f2d73d; git checkout -q FETCH_HEAD -- crates/gitbutler-oplog crates/but/src; cargo test -p but --test but undo_refuses_ 2>&1 | tail -60;;
esac
