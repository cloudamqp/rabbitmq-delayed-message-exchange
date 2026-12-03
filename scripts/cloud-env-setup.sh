#!/bin/bash
# Cloud environment setup script for rabbitmq-delayed-message-exchange.
# Runs as root on a fresh Ubuntu 24.04 VM. Installs Erlang/OTP and Elixir from
# builds.hex.pm (the same source as erlef/setup-beam) and shallow-clones
# rabbitmq-server for both broker tags, then runs the SessionStart hook once
# to build deps for the checked-out branch. Each session runs the hook again,
# which mounts the plugin in place and skips work already done.
set -euo pipefail
export LANG=C.UTF-8

OTP_VSN=27.3.4.9
OTP_SHA256=a9864f486e575e5e1c8e507641168bc31dbb43d7cfa8e124d5e8b67a6f6248d2
ELIXIR_VSN=1.18.6
ELIXIR_SHA256=a116bc251166815787fd9023b28533bae4059bb668cff767830506a211191e08
RMQ_TAGS="v4.3.3 v4.2.6"

OTP_DIR=/opt/otp/$OTP_VSN
ELIXIR_DIR=/opt/elixir/$ELIXIR_VSN
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

# erlang.mk builds the rabbitmqctl escript with 7z.
if ! command -v 7z >/dev/null; then
  apt-get update -qq
  DEBIAN_FRONTEND=noninteractive apt-get install -y -qq 7zip >/dev/null
fi

if [ ! -x "$OTP_DIR/bin/erl" ]; then
  curl -fsSL -o "$TMP/otp.tar.gz" "https://builds.hex.pm/builds/otp/ubuntu-24.04/OTP-$OTP_VSN.tar.gz"
  echo "$OTP_SHA256  $TMP/otp.tar.gz" | sha256sum -c -
  rm -rf "$OTP_DIR" && mkdir -p "$OTP_DIR"
  tar -xzf "$TMP/otp.tar.gz" -C "$OTP_DIR" --strip-components=1
  "$OTP_DIR/Install" -minimal "$OTP_DIR" >/dev/null
fi

if [ ! -x "$ELIXIR_DIR/bin/elixir" ]; then
  curl -fsSL -o "$TMP/elixir.zip" "https://builds.hex.pm/builds/elixir/v$ELIXIR_VSN-otp-27.zip"
  echo "$ELIXIR_SHA256  $TMP/elixir.zip" | sha256sum -c -
  mkdir -p "$ELIXIR_DIR"
  unzip -q -o "$TMP/elixir.zip" -d "$ELIXIR_DIR"
fi

for b in "$OTP_DIR"/bin/*; do ln -sf "$b" /usr/local/bin/; done
for b in "$ELIXIR_DIR"/bin/*; do ln -sf "$b" /usr/local/bin/; done
erl -noshell -eval 'io:format("OTP ~s~n", [erlang:system_info(otp_release)]), halt().'
elixir --version | tail -1

for tag in $RMQ_TAGS; do
  dir=/root/rmq/$tag/rabbitmq-server
  if [ ! -d "$dir/.git" ]; then
    mkdir -p "$(dirname "$dir")"
    git -c advice.detachedHead=false clone -q --depth 1 --branch "$tag" https://github.com/rabbitmq/rabbitmq-server "$dir"
  fi
done

# Prebuild deps for the checked-out branch, so the cached image has them. The
# setup script starts in the directory holding the repository checkouts.
repo=rabbitmq-delayed-message-exchange
if [ -x "$repo/.claude/hooks/session-start.sh" ]; then
  (cd "$repo" && CLAUDE_CODE_REMOTE=true .claude/hooks/session-start.sh)
fi
