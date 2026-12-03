# rabbitmq-delayed-message-exchange

## Build and test layout

- The plugin only builds inside a rabbitmq-server checkout, at `<rabbitmq-server>/deps/rabbitmq-delayed-message-exchange`. erlang.mk takes `DEPS_DIR`, `ERLANG_MK_TMP` and the CT logs dir from `../..`
- Broker tag per branch, from `RABBITMQ_VERSION` in the `Makefile`:
  - `cloudamqp_main` → `v4.3.3`
  - `v4.2.x` and its backport branches → `v4.2.6`
- In cloud sessions, `.claude/hooks/session-start.sh` clones `rabbitmq-server` at that tag into `/root/rmq/<tag>/rabbitmq-server`, bind-mounts this checkout into its `deps/`, and builds deps. Edit and commit in this checkout as usual; run `make` from `$PLUGIN_DIR`
- A symlink does not work: GNU Make's `CURDIR` is the resolved path, so `../../erlang.mk` would point outside the tree
- After checking out a branch with another `RABBITMQ_VERSION`, run `rmq-plugin-layout` (a copy of the hook) and use the new `$PLUGIN_DIR` it prints

## Commands

Run from `$PLUGIN_DIR`:

- `make ct`: all suites
- `make ct-<suite>`: one suite, for example `make ct-plugin` or `make ct-config_schema`
- `make ct-plugin t=<group>`: one group, for example `t=leveled`
- `make ct-plugin RABBITMQ_VERSION=<tag>`: what CI passes; it must match the tree's tag
- `make dialyze`, with `ELIXIR=system` if it complains about Elixir
- CT logs land in `<rabbitmq-server>/logs/`

## Test gotchas

- erlang.mk turns `t=group:case` into `-group group -case case` (`erlang.mk`, `CT_EXTRA`), which does not descend into nested CT groups; `t=<group>` works
- Every CT run starts brokers on ports from base 21000 (`rabbit_ct_broker_helpers`, `TCP_PORTS_BASE`), so never run two suites at once
- On 4.3.x Khepri is mandatory, so `mnesia*` groups are skipped there; they only exist on `v4.2.x`
- `rabbitmq-components.mk` in the plugin, where present (`v4.2.x`), governs the plugin's own deps versions
- A full `make ct` takes about 10 minutes; run it in the background

## Constraints

- cuttlefish is 3.6.x on 4.2 and 3.9.x on 4.3; constrained datatypes such as `{integer, positive}` don't work on 4.2
- In cloud sessions, `gh pr` and `gh issue` are blocked; use `gh api`

## Branches

- `cloudamqp_main` is the default branch; `v4.2.x` is the 4.2 release line
- Backport with `git cherry-pick -x` and prefix the PR title with `[v4.2.x]`

## Commits and comments

- Never add yourself as a co-author and never mention AI tooling in commits
- Keep comments rare and concise, and put them above the line they refer to
- Write proper English with full stops, except in Markdown list items, which take none
