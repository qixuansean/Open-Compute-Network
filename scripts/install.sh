#!/usr/bin/env bash
set -euo pipefail

# Per-user Linux installer for the OCN compute CLI.
#   ./install.sh [--prefix "$HOME/.local"]
# Installs ocn-compute into <prefix>/bin and prints the next step.

PREFIX="${PREFIX:-$HOME/.local}"
if [[ "${1:-}" == "--prefix" && -n "${2:-}" ]]; then
    PREFIX="$2"
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BIN_DIR="$PREFIX/bin"
DOC_DIR="$PREFIX/share/ocn"

install -d "$BIN_DIR" "$DOC_DIR"
install -m 755 "$SCRIPT_DIR/ocn-compute" "$BIN_DIR/ocn-compute"
for doc in README.md LICENSE; do
    if [[ -f "$SCRIPT_DIR/$doc" ]]; then
        install -m 644 "$SCRIPT_DIR/$doc" "$DOC_DIR/$doc"
    fi
done

echo "OCN installed: $BIN_DIR/ocn-compute"
case ":$PATH:" in
    *":$BIN_DIR:"*) ;;
    *) echo "Add it to PATH: export PATH=\"$BIN_DIR:\$PATH\"" ;;
esac
echo "Try: ocn-compute probe"
