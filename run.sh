set -o pipefail
sudo apt-get update -q >/dev/null; sudo apt-get install -yq libdbus-1-dev pkg-config cmake >/dev/null
case $SHARD in
0) cargo test -p but --test but 2>&1 | tail -220;;
1) cargo fmt --all -- --check && cargo clippy -p but-workspace -p but --all-targets -- -D warnings 2>&1 | tail -40;;
2) cargo test --no-fail-fast -p but-workspace -p but-api -p gitbutler-branch-actions 2>&1 | grep -v "^test .*ok$" | tail -200;;
3) git fetch -q --depth 1 https://github.com/gitbutlerapp/gitbutler.git 8e020ff1d1f3e4cf4b7b5473e83ebc48256d3b49; git checkout -q FETCH_HEAD -- crates/but-workspace; cargo test -p but --test but command::pull::pull_ 2>&1 | tail -150;;
esac
