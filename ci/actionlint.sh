#!/bin/sh
set -eu
case "$(uname -s)-$(uname -m)" in
  Darwin-arm64) platform=darwin_arm64; hash=aba9ced2dee8d27fecca3dc7feb1a7f9a52caefa1eb46f3271ea66b6e0e6953f ;;
  Darwin-x86_64) platform=darwin_amd64; hash=5b44c3bc2255115c9b69e30efc0fecdf498fdb63c5d58e17084fd5f16324c644 ;;
  Linux-x86_64) platform=linux_amd64; hash=8aca8db96f1b94770f1b0d72b6dddcb1ebb8123cb3712530b08cc387b349a3d8 ;;
  Linux-aarch64) platform=linux_arm64; hash=325e971b6ba9bfa504672e29be93c24981eeb1c07576d730e9f7c8805afff0c6 ;;
  *) echo "Unsupported actionlint architecture" >&2; exit 1 ;;
esac
mkdir -p var/ci
archive=actionlint_1.7.12_${platform}.tar.gz
if ! test -f "var/ci/$archive"; then
  curl -fsSL --retry 3 "https://github.com/rhysd/actionlint/releases/download/v1.7.12/$archive" -o "var/ci/$archive.part"
  mv "var/ci/$archive.part" "var/ci/$archive"
fi
echo "$hash  var/ci/$archive" | shasum -a 256 -c -
tar -xzf "var/ci/$archive" -C var/ci actionlint
exec var/ci/actionlint .github/workflows/*.yml
