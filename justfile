export PATH := env_var('HOME') + '/.cargo/bin:' + env_var('PATH')

# Honor CARGO_TARGET_DIR when cargo writes build artifacts outside ./target.
cargo_target := env_var_or_default("CARGO_TARGET_DIR", "target")

check-all:
    cargo check --workspace

check-private:
    bash scripts/check-private.sh

build-web:
    cd web && npm ci && npm run build

_build-armv7 target sysroot out_name:
    ZVUCAST_TARGET={{target}} \
    RUSTFLAGS="-C link-args=--sysroot={{sysroot}} -C link-args=-Wl,-rpath-link,{{sysroot}}/usr/lib/arm-linux-gnueabihf -C link-args=-Wl,-rpath-link,{{sysroot}}/lib" \
    PKG_CONFIG_ALLOW_CROSS=1 \
    PKG_CONFIG_SYSROOT_DIR={{sysroot}} \
    PKG_CONFIG_PATH={{sysroot}}/usr/lib/pkgconfig:{{sysroot}}/usr/lib/arm-linux-gnueabihf/pkgconfig:{{sysroot}}/usr/share/pkgconfig \
    cargo build --release --workspace --target armv7-unknown-linux-gnueabihf
    mkdir -p dist
    cp "{{cargo_target}}/armv7-unknown-linux-gnueabihf/release/zvucast" "dist/{{out_name}}"

build-pc: build-web
    ZVUCAST_TARGET=x86_64 cargo build --release --workspace --target x86_64-unknown-linux-gnu
    mkdir -p dist
    cp "{{cargo_target}}/x86_64-unknown-linux-gnu/release/zvucast" dist/zvucast-x86_64

build-pi4: build-web
    bash scripts/cargo-aarch64.sh build --release --workspace --target aarch64-unknown-linux-gnu
    mkdir -p dist
    cp "{{cargo_target}}/aarch64-unknown-linux-gnu/release/zvucast" dist/zvucast-aarch64

build-rpi2: build-web
    just _build-armv7 armv7-rpi "$HOME/sysroots/rpi2" zvucast-armv7-rpi

build-opi: build-web
    just _build-armv7 armv7-opi "$HOME/sysroots/opi" zvucast-armv7-opi

release:
    #!/usr/bin/env bash
    set -euo pipefail
    ver=$(sed -n 's/^version = "\(.*\)"/\1/p' zvucast/Cargo.toml | head -1)
    gh release view "v$ver" >/dev/null 2>&1 && { echo "tag v$ver already exists" >&2; exit 1; }
    test -d "$HOME/sysroots/pi4/usr/lib/aarch64-linux-gnu" \
      && test -d "$HOME/sysroots/rpi2" && test -d "$HOME/sysroots/opi" || {
      echo "missing sysroots: \$HOME/sysroots/{pi4,rpi2,opi}" >&2
      exit 1
    }
    out="{{cargo_target}}"

    ( cd web && npm ci && npm run build )

    ZVUCAST_RELEASE=1 ZVUCAST_TARGET=x86_64 cargo build --release --workspace --target x86_64-unknown-linux-gnu
    mkdir -p dist
    cp "$out/x86_64-unknown-linux-gnu/release/zvucast" dist/zvucast-x86_64

    ZVUCAST_RELEASE=1 bash scripts/cargo-aarch64.sh build --release --workspace --target aarch64-unknown-linux-gnu
    cp "$out/aarch64-unknown-linux-gnu/release/zvucast" dist/zvucast-aarch64

    ZVUCAST_RELEASE=1 just _build-armv7 armv7-rpi "$HOME/sysroots/rpi2" zvucast-armv7-rpi
    ZVUCAST_RELEASE=1 just _build-armv7 armv7-opi "$HOME/sysroots/opi" zvucast-armv7-opi

    got=$(dist/zvucast-x86_64 --version)
    if [ "$got" != "zvucast $ver" ]; then
      echo "x86_64 reported '$got', expected 'zvucast $ver'" >&2
      exit 1
    fi
    for bin in dist/zvucast-x86_64 dist/zvucast-aarch64 dist/zvucast-armv7-rpi dist/zvucast-armv7-opi; do
      if grep -a -F -q '+dev' "$bin"; then
        echo "$bin was built without ZVUCAST_RELEASE=1" >&2
        exit 1
      fi
    done

    # Release notes: RELEASE_NOTES_FILE if set, otherwise commits since the previous tag.
    notes_file="${RELEASE_NOTES_FILE:-}"
    cleanup_notes=0
    if [ -z "$notes_file" ]; then
      notes_file=$(mktemp)
      cleanup_notes=1
      prev=$(git describe --tags --abbrev=0 HEAD^ 2>/dev/null || true)
      if [ -n "$prev" ]; then
        git log --reverse --pretty=format:'%s%n%n%b%n' "$prev"..HEAD > "$notes_file"
      else
        printf '%s\n' 'No release notes.' > "$notes_file"
      fi
    fi
    (
      cd dist
      sha256sum zvucast-x86_64 zvucast-aarch64 zvucast-armv7-rpi zvucast-armv7-opi > SHA256SUMS
      gh release create "v$ver" \
        zvucast-x86_64 zvucast-aarch64 zvucast-armv7-rpi zvucast-armv7-opi SHA256SUMS \
        --title "Zvucast $ver" --notes-file "$notes_file"
    )
    if [ "$cleanup_notes" = 1 ]; then
      rm -f "$notes_file"
    fi
