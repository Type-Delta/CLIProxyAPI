#!/usr/bin/env bash
# Publishes the benchmark runner as a GitHub release, unless the newest runner code already
# has one, and prints "<version> <os>/<arch>=<sha256> ..." for the CPA image build.
# "--build DIRECTORY" only builds the files there.
set -euo pipefail
cd "$(dirname "$0")/.."

platforms=(darwin/amd64 darwin/arm64 linux/amd64 linux/arm64)
repository=${GITHUB_REPOSITORY:?set GITHUB_REPOSITORY to owner/name}
# The packages the runner is built from. Tests do not change the program.
sources=(cmd/benchmark-runner internal/cpauk/benchmark go.mod go.sum scripts/release-benchmark-runner.sh ':!*_test.go')
version=$(git log -1 --date=format-local:%Y.%m.%d --format=%cd-%H -- "${sources[@]}" | cut -c1-23)
tag="benchmark-runner-$version"

build() {
  local platform os arch
  for platform in "${platforms[@]}"; do
    os=${platform%/*} arch=${platform#*/}
    CGO_ENABLED=0 GOOS=$os GOARCH=$arch go build -trimpath -buildvcs=false \
      -ldflags "-s -w -X main.runnerVersion=$version -X main.releaseURL=https://github.com/$repository/releases/download" \
      -o "$1/benchmark-runner_${os}_${arch}" ./cmd/benchmark-runner
  done
  (cd "$1" && sha256sum benchmark-runner_* >checksums.txt)
}

if [[ ${1:-} == --build ]]; then
  mkdir -p "$2"
  build "$2"
  echo "$version"
  exit
fi

directory=$(mktemp -d)
trap 'rm -r "$directory"' EXIT
if ! gh release download "$tag" --repo "$repository" --pattern checksums.txt --dir "$directory" 2>/dev/null; then
  if [[ ${GITHUB_REF:-} != refs/heads/main && ${GITHUB_REF_TYPE:-} != tag ]]; then
    echo "No release for runner $version yet; only main and version tags publish one." >&2
    exit
  fi
  build "$directory"
  gh release create "$tag" "$directory"/* --repo "$repository" --target "$(git rev-parse HEAD)" --latest=false \
    --title "Benchmark runner $version" --notes "Runner for CPA's scheduled model benchmarks. CPA updates a connected runner itself; see docs/benchmarks.md."
fi

release=$version
while read -r sum name; do
  platform=${name#benchmark-runner_}
  release+=" ${platform/_//}=$sum"
done <"$directory/checksums.txt"
echo "release=$release" | tee -a "${GITHUB_OUTPUT:-/dev/null}"
