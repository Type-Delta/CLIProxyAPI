#!/bin/sh
set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
api_url=${CODEX_RELEASES_URL:-https://api.github.com/repos/openai/codex/releases/latest}
tmp_dir=$(mktemp -d)
trap 'rm -rf "$tmp_dir"' EXIT HUP INT TERM

curl --fail --location --silent --show-error "$api_url" >"$tmp_dir/release.json"
tag=$(sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' "$tmp_dir/release.json" | head -n 1)
test -n "$tag"
model_info_url="https://raw.githubusercontent.com/openai/codex/$tag/codex-rs/models-manager/src/model_info.rs"
curl --fail --location --silent --show-error "$model_info_url" >"$tmp_dir/model_info.rs"
include_path=$(sed -n 's/.*include_str!("\([^"]*\)").*/\1/p' "$tmp_dir/model_info.rs" | head -n 1)
test -n "$include_path"
prompt_url="https://raw.githubusercontent.com/openai/codex/$tag/codex-rs/models-manager/$(printf '%s' "$include_path" | sed 's#^../##')"
curl --fail --location --silent --show-error "$prompt_url" >"$repo_root/internal/registry/models/codex_prompt.md"
test -s "$repo_root/internal/registry/models/codex_prompt.md"
printf 'updated Codex prompt from %s\n' "$prompt_url"
