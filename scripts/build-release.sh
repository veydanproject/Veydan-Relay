#!/usr/bin/env bash
# Builds the release binary: one static file that runs on any Linux server.
#
#   dist/vrelay          the binary
#   dist/vrelay.sha256   its checksum
#   dist/vrelay.RELEASE  the release name, <version>-<commit>
#
# A static build needs a C compiler for musl. Order of choice: zig (fetched
# into the tools directory when missing), then musl-gcc from the system.
#
#   VRELAY_TARGET=aarch64-unknown-linux-musl   another machine type
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
cd "$VRELAY_DIR"

# A desktop's build environment may point C compilers at its glibc
# headers (CFLAGS) and the linker at its libraries (RUSTFLAGS). A
# static musl build must see none of that: C compiled against glibc 2.38+
# headers wants __isoc23_sscanf and open64, which musl has not.
unset CFLAGS CXXFLAGS CPPFLAGS RUSTFLAGS GCC_EXEC_PREFIX

TARGET="${VRELAY_TARGET:-x86_64-unknown-linux-musl}"
ZIG_VERSION="${VRELAY_ZIG_VERSION:-0.13.0}"
ZIG_DIR="$VRELAY_TOOLS/zig"

say() { echo ">> $*"; }
die() { echo "vrelay build: $*" >&2; exit 1; }

# --- what is being built -----------------------------------------------------
sha="$(git -C "$VRELAY_DIR" rev-parse --short=9 HEAD 2>/dev/null || echo unknown)"
if [ "$sha" != unknown ] && [ -n "$(git -C "$VRELAY_DIR" status --porcelain -- . 2>/dev/null)" ]; then
  # Uncommitted changes: two such builds differ, so the name must differ too.
  sha="$sha-dirty$(date -u +%H%M%S)"
fi
export SOURCE_DATE_EPOCH="${SOURCE_DATE_EPOCH:-$(date +%s)}"

# --- toolchain ---------------------------------------------------------------
if command -v rustup >/dev/null 2>&1; then
  rustup target list --installed | grep -qx "$TARGET" || {
    say "adding rust target $TARGET"
    rustup target add "$TARGET" >/dev/null
  }
fi

fetch_zig() {
  [ "${VRELAY_NO_FETCH:-0}" = 1 ] && return 1
  local arch sha archive name
  arch="$(uname -m)"
  # The archives of zig by the sha256 ziglang.org publishes
  # (https://ziglang.org/download/index.json): nothing unchecked runs here.
  case "$ZIG_VERSION-$arch" in
    0.13.0-x86_64) sha=d45312e61ebcc48032b77bc4cf7fd6915c11fa16e4aad116b66c9468211230ea ;;
    0.13.0-aarch64) sha=041ac42323837eb5624068acd8b00cd5777dac4cf91179e8dad7a7e90dd0c556 ;;
    *) die "zig $ZIG_VERSION for $arch has no pinned sha256 in scripts/build-release.sh" ;;
  esac
  name="zig-linux-$arch-$ZIG_VERSION"
  say "fetching zig $ZIG_VERSION into $ZIG_DIR"
  mkdir -p "$ZIG_DIR"
  archive="$(mktemp)"
  curl -fsSL --proto '=https' "https://ziglang.org/download/$ZIG_VERSION/$name.tar.xz" -o "$archive"
  echo "$sha  $archive" | sha256sum -c --quiet - || { rm -f "$archive"; die "zig $ZIG_VERSION: the archive is not the pinned one"; }
  tar -xJ -C "$ZIG_DIR" --strip-components=1 -f "$archive"
  rm -f "$archive"
}

[ -x "$ZIG_DIR/zig" ] && export PATH="$ZIG_DIR:$PATH"

builder=""
if command -v zig >/dev/null 2>&1 || fetch_zig; then
  export PATH="$ZIG_DIR:$PATH"
  if ! command -v cargo-zigbuild >/dev/null 2>&1; then
    say "installing cargo-zigbuild"
    cargo install cargo-zigbuild --version 0.23.4 --locked >/dev/null 2>&1 || die "cannot install cargo-zigbuild 0.23.4"
  fi
  builder="zigbuild"
elif command -v musl-gcc >/dev/null 2>&1; then
  builder="build"
else
  die "no C compiler for $TARGET: install zig (https://ziglang.org) or musl-tools"
fi

# --- no path of the build machine in the binary ------------------------------
# The places of panics name their source file: of a crate of the registry by
# the folder of CARGO_HOME, of a path dependency by its absolute folder. Each
# is mapped to a short relative name (rustc applies the last prefix that
# matches, so the wider come first): `../common/...` for the crates beside
# this folder, `cargo/registry/src/...` for the registry, `rust/...` for the
# toolchain. The C of the build (mimalloc, ring) gets the same map.
cargo_home="${CARGO_HOME:-$HOME/.cargo}"
sysroot="$(rustc --print sysroot)"
maps=()
add_map() {
  local from="$1" to="$2" real
  [ -n "$from" ] || return 0
  maps+=("$from=$to")
  real="$(realpath -m "$from")"
  [ "$real" = "$from" ] || maps+=("$real=$to")
}
target_dir="$(cargo_target_dir)"
add_map "$(dirname "$VRELAY_DIR")" ..
add_map "$VRELAY_DIR" .
# The output of build scripts (OUT_DIR, include!): data/target of the
# monorepo lies outside both folders above.
add_map "$target_dir" target
add_map "${RUSTUP_HOME:-$HOME/.rustup}" rustup
add_map "$sysroot" rust
add_map "$cargo_home" cargo
rustflags=() cflags=()
for m in "${maps[@]}"; do
  rustflags+=("--remap-path-prefix=$m")
  cflags+=("-ffile-prefix-map=$m")
done
# One flag a field: a folder with a space stays one flag.
CARGO_ENCODED_RUSTFLAGS="$(IFS=$'\x1f'; printf '%s' "${rustflags[*]}")"
export CARGO_ENCODED_RUSTFLAGS
# The cc crate reads the flags of the target alone (a host build script keeps
# its own); a space in a folder would split them, so such a folder is refused.
for m in "${maps[@]}"; do
  case "$m" in *" "*) die "a folder of the build has a space ($m): the C flags cannot carry it" ;; esac
done
export "CFLAGS_${TARGET//-/_}=${cflags[*]}"

# --- build -------------------------------------------------------------------
say "building vrelay $sha for $TARGET (cargo $builder)"
cargo "$builder" --release --locked --target "$TARGET" -p vrelay

bin="$target_dir/$TARGET/release/vrelay"
[ -x "$bin" ] || die "no binary at $bin"
# No folder of the build machine may remain in it: the folders mapped
# above, the one around this folder (the monorepo, the runner's work
# folder), and the home of the user who builds.
if command -v strings >/dev/null 2>&1; then
  folders=(-e "$cargo_home" -e "$VRELAY_DIR" -e "$sysroot" -e "$target_dir" -e "$(dirname "$VRELAY_DIR")/")
  case "${HOME:-/}" in /|"") ;; *) folders+=(-e "${HOME%/}/") ;; esac
  if found="$(strings "$bin" | grep -F -m 3 "${folders[@]}")"; then
    die "$bin names a folder of this machine (a --remap-path-prefix is missing): ${found//$'\n'/ | }"
  fi
fi
# A binary that needs libraries from the build machine is not a release.
if command -v ldd >/dev/null 2>&1 && ldd "$bin" 2>/dev/null | grep -q '=>'; then
  die "$bin is dynamically linked"
fi

mkdir -p dist
# Renamed into place: a copy that is running cannot be written over.
cp "$bin" dist/vrelay.new
mv -f dist/vrelay.new dist/vrelay
(cd dist && sha256sum vrelay > vrelay.sha256)
version="$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)"
echo "$version-$sha" > dist/vrelay.RELEASE

say "dist/vrelay  $(cat dist/vrelay.RELEASE)  $(du -h dist/vrelay | cut -f1)"
