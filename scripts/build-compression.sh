#!/usr/bin/env bash
# Optional Linux extension. Downloads pinned sources into a disposable directory.
set -euo pipefail
repo_dir=$(cd -- "$(dirname -- "$0")/.." && pwd)
build_dir=$(mktemp -d "${TMPDIR:-/tmp}/lmb-compression-build.XXXXXXXX")
trap 'rm -rf -- "$build_dir"' EXIT
pkg-config --exists sqlite3 libzstd

fetch() {
    local name=$1 url=$2 checksum=$3
    shift 3
    mkdir "$build_dir/$name"
    curl -fsSL --retry 3 "$url" -o "$build_dir/source.tar.gz"
    printf '%s  %s\n' "$checksum" "$build_dir/source.tar.gz" | sha256sum -c -
    # Extract only code used here, excluding upstream test data and build trees.
    tar -xzf "$build_dir/source.tar.gz" -C "$build_dir/$name" \
        --strip-components=1 --wildcards "$@"
    rm -- "$build_dir/source.tar.gz"
}
fetch zstd_vfs https://codeload.github.com/mlin/sqlite_zstd_vfs/tar.gz/228f6d12c55f69e584d909024d8ef9d599f2f398 \
    a43a8c939d150a7e37ef9f0a4cf93cdf0c554d6de025ef25677e973c95b79db0 '*/src/*' '*/LICENSE'
fetch sqlitecpp https://codeload.github.com/SRombauts/SQLiteCpp/tar.gz/6d089fc \
    e0016ca2ef1dd9327f90558daa4201916c7171b17f5c26a008ba1328f1bfc4ac '*/src/*' '*/include/*' '*/LICENSE.txt'
fetch webvfs https://codeload.github.com/mlin/sqlite_web_vfs/tar.gz/e316c81 \
    af4fdcc0e7aa4a875dd027d2dd6a5cc31f42a8ae1b0f645ddf47778cc6e39278 '*/src/SQLiteVFS.h' '*/src/ThreadPool.h' '*/LICENSE'
fetch queue https://codeload.github.com/cameron314/readerwriterqueue/tar.gz/v1.0.6 \
    fc68f55bbd49a8b646462695e1777fb8f2c0b4f342d5e6574135211312ba56c1 '*/readerwriterqueue.h' '*/atomicops.h' '*/LICENSE.md'
patch -d "$build_dir/zstd_vfs" -p1 < "$repo_dir/compression/physical-cap.patch"

sources=()
for file in Database Statement Column Transaction Exception Backup Savepoint; do
    sources+=("$build_dir/sqlitecpp/src/$file.cpp")
done
read -r -a include_flags <<< "$(pkg-config --cflags sqlite3 libzstd)"
read -r -a library_flags <<< "$(pkg-config --libs libzstd)"
mkdir -p "$repo_dir/bin"
"${CXX:-g++}" -std=c++11 -O2 -DNDEBUG -fPIC -shared -DSQLITECPP_IN_EXTENSION \
    "${include_flags[@]}" -I "$build_dir/sqlitecpp/include" \
    -I "$build_dir/zstd_vfs/src" -I "$build_dir/webvfs/src" -I "$build_dir/queue" \
    -pthread "$repo_dir/compression/entry.cc" "${sources[@]}" \
    "${library_flags[@]}" -o "$build_dir/lmb_zstd.so"
install -m 755 "$build_dir/lmb_zstd.so" "$repo_dir/bin/lmb_zstd.so"
echo "Built $repo_dir/bin/lmb_zstd.so"
