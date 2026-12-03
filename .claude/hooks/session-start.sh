#!/bin/bash
# Prepares the plugin's build and test layout in Claude Code cloud sessions.
# The plugin must sit at <rabbitmq-server>/deps/rabbitmq-delayed-message-exchange,
# so the project directory is bind-mounted there. The broker tag comes from
# RABBITMQ_VERSION in the checked-out Makefile (v4.3.3 on cloudamqp_main,
# v4.2.6 on v4.2.x and its backport branches). The hook installs a copy of
# itself as rmq-plugin-layout, to run from the checkout after switching to a
# branch with another RABBITMQ_VERSION, even one that lacks this file.
set -euo pipefail

if [ "${CLAUDE_CODE_REMOTE:-}" != "true" ]; then
  exit 0
fi

PROJECT_DIR=${CLAUDE_PROJECT_DIR:-$(git rev-parse --show-toplevel)}
cd "$PROJECT_DIR"
PLUGIN=rabbitmq-delayed-message-exchange
RMQ_ROOT=${RMQ_ROOT:-/root/rmq}
export LANG=C.UTF-8

if ! command -v erl >/dev/null || ! command -v elixir >/dev/null; then
  echo "Erlang or Elixir missing: run scripts/cloud-env-setup.sh as root" >&2
  exit 1
fi

install -m 755 "$0" /usr/local/bin/rmq-plugin-layout 2>/dev/null || true

TAG=$(sed -n 's/^RABBITMQ_VERSION ?= *//p' Makefile)
TAG=${TAG:-v4.3.3}
RMQ_DIR=$RMQ_ROOT/$TAG/rabbitmq-server
PLUGIN_DIR=$RMQ_DIR/deps/$PLUGIN

if [ ! -d "$RMQ_DIR/.git" ]; then
  mkdir -p "$(dirname "$RMQ_DIR")"
  git -c advice.detachedHead=false clone -q --depth 1 --branch "$TAG" \
    https://github.com/rabbitmq/rabbitmq-server "$RMQ_DIR"
fi

mkdir -p "$PLUGIN_DIR"
if ! mountpoint -q "$PLUGIN_DIR"; then
  mount --bind "$PROJECT_DIR" "$PLUGIN_DIR"
fi

# Fetch and build deps and test deps only when a file deciding them changed.
hashes=$RMQ_DIR/deps/.session-start-$PLUGIN.sha256
if ! (cd "$PLUGIN_DIR" && sha256sum --check --status "$hashes" 2>/dev/null); then
  rm -f "$hashes"
  make -C "$PLUGIN_DIR" test-build >"$RMQ_DIR/session-start.log" 2>&1 || {
    tail -40 "$RMQ_DIR/session-start.log" >&2
    exit 1
  }
  (cd "$PLUGIN_DIR" && sha256sum Makefile \
    $(ls rabbitmq-components.mk erlang.mk 2>/dev/null) > "$hashes")
fi

if [ -n "${CLAUDE_ENV_FILE:-}" ]; then
  {
    echo "export LANG=C.UTF-8"
    echo "export RMQ_DIR=$RMQ_DIR"
    echo "export PLUGIN_DIR=$PLUGIN_DIR"
  } >> "$CLAUDE_ENV_FILE"
fi
echo "Plugin layout ready: $PLUGIN_DIR (RabbitMQ $TAG)"
