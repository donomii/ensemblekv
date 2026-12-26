#!/bin/sh
set -eu

VERSION="0.2.0"
MAC_ARCHIVE="ensemblekv-v0.2.0-macos-universal2.tar.gz"
MAC_SHA256="18b881d31c50249fcbdda22aa37c95fede99e457566abbf68ffe716e9657e7c5"
LINUX_AMD64_ARCHIVE="ensemblekv-v0.2.0-linux-amd64.tar.gz"
LINUX_AMD64_SHA256="25d57b1a071369b9f5fc72e2d7fd633247da7da38c22da370854c7a24e4ab2c3"
LINUX_ARM64_ARCHIVE="ensemblekv-v0.2.0-linux-arm64.tar.gz"
LINUX_ARM64_SHA256="7a9e528e9cd4a1236314bc73b8011fe3768564d2a72d4cb08376dfa39acb17b9"
SRC_ARCHIVE="ensemblekv-v0.2.0-source.tar.gz"
SRC_SHA256="900460629de4033a84be488ff3fb5872a0e279a510db16d254d29d4041d2afd4"
BASE_URL="${ENSEMBLEKV_INSTALL_BASE:-https://ensemblekv.graubl.com}"

verify_sha256() {
    if command -v shasum >/dev/null 2>&1; then
        printf '%s  %s\n' "$2" "$1" | shasum -a 256 -c -
    elif command -v sha256sum >/dev/null 2>&1; then
        printf '%s  %s\n' "$2" "$1" | sha256sum -c -
    else
        echo "Need shasum or sha256sum to verify $1" >&2
        exit 1
    fi
}

fetch_archive() {
    curl -q -fsSL --retry 2 "$BASE_URL/$1" -o "$1"
    verify_sha256 "$1" "$2"
    tar -xzf "$1"
}

link_command() {
    target="$release/$1"
    dest="$bin/$1"
    backup="$bin/.$1.before-ensemblekv-$VERSION"
    if [ -L "$dest" ] && [ "$(readlink "$dest")" = "$target" ]; then
        return
    elif [ -d "$dest" ]; then
        echo "Cannot replace directory $dest" >&2
        exit 1
    elif [ -e "$dest" ] || [ -L "$dest" ]; then
        if [ -e "$backup" ] || [ -L "$backup" ]; then
            echo "Refusing to overwrite existing backup $backup" >&2
            exit 1
        else
            mv "$dest" "$backup"
            echo "Backed up previous $1 to $backup"
        fi
    fi
    ln -s "$target" "$dest"
}

configure_path() {
    if [ "$(command -v ensemblekv-tool || true)" != "$bin/ensemblekv-tool" ]; then
        update_profile
    fi
}

update_profile() {
    case "${SHELL:-/bin/sh}" in
        */zsh) profile="${ZDOTDIR:-$HOME}/.zshrc" ;;
        */bash)
            profile="$HOME/.bashrc"
            for candidate in "$HOME/.bash_profile" "$HOME/.bash_login" "$HOME/.bashrc" "$HOME/.profile"; do
                if [ -f "$candidate" ]; then
                    profile="$candidate"
                    break
                fi
            done ;;
        *) profile="$HOME/.profile" ;;
    esac
    line='export PATH="$HOME/.local/bin:$PATH"'
    if [ -f "$profile" ] && grep -Fqx "$line" "$profile"; then
        echo "PATH already includes $bin in $profile."
    else
        printf '\n%s\n' "$line" >> "$profile"
        echo "Added $bin to PATH in $profile."
    fi
    printf 'Open a new shell or run:\n  %s\n' "$line"
}

build_from_source() {
    if ! command -v go >/dev/null 2>&1; then
        echo "No prebuilt archive matched $(uname -s)/$(uname -m), and Go is not installed to build from source." >&2
        exit 1
    fi
    fetch_archive "$SRC_ARCHIVE" "$SRC_SHA256"
    rm -rf "$release"
    mkdir -p "$release"
    CGO_ENABLED=0 go -C "ensemblekv-v$VERSION" build -trimpath -ldflags="-s -w" -o "$release/ensemblekv-tool" ./tool
}

install_ensemblekv() {
    workdir=$(mktemp -d "${TMPDIR:-/tmp}/ensemblekv-install.XXXXXX")
    trap 'rm -rf "$workdir"' EXIT INT TERM
    cd "$workdir"

    bin="$HOME/.local/bin"
    release="$HOME/.local/libexec/ensemblekv-$VERSION"
    mkdir -p "$bin" "$HOME/.local/libexec"

    os=$(uname -s)
    arch=$(uname -m)

    if [ "${ENSEMBLEKV_FROM_SOURCE:-0}" = "1" ]; then
        build_from_source
    elif [ "$os" = "Darwin" ] && [ "$(sw_vers -productVersion | cut -d. -f1)" -ge 12 ]; then
        fetch_archive "$MAC_ARCHIVE" "$MAC_SHA256"
        codesign --verify --strict "ensemblekv-v$VERSION/ensemblekv-tool"
        rm -rf "$release"
        mv "ensemblekv-v$VERSION" "$release"
    elif [ "$os" = "Linux" ] && { [ "$arch" = "x86_64" ] || [ "$arch" = "amd64" ]; }; then
        fetch_archive "$LINUX_AMD64_ARCHIVE" "$LINUX_AMD64_SHA256"
        rm -rf "$release"
        mv "ensemblekv-v$VERSION" "$release"
    elif [ "$os" = "Linux" ] && { [ "$arch" = "aarch64" ] || [ "$arch" = "arm64" ]; }; then
        fetch_archive "$LINUX_ARM64_ARCHIVE" "$LINUX_ARM64_SHA256"
        rm -rf "$release"
        mv "ensemblekv-v$VERSION" "$release"
    else
        build_from_source
    fi

    chmod +x "$release/ensemblekv-tool"
    link_command "ensemblekv-tool"

    "$bin/ensemblekv-tool" -dir "$workdir/selftest" -type extent -key "ping" -value "ok" >/dev/null
    "$bin/ensemblekv-tool" -dir "$workdir/selftest" -type extent -keyhex "70696e67" | grep -Fq "As text: ok"

    echo "Installed ensemblekv-tool ($VERSION) in $bin."
    configure_path
}

install_ensemblekv
