#!/usr/bin/env bash
# Build in a disposable Linux/aarch64 container. Nothing is installed in the database image.
set -eu
: "${OB_CDC_RPM:?set OB_CDC_RPM}" "${OB_CDC_SDK:?set an empty OB_CDC_SDK directory}"
test "$(shasum -a 256 "$OB_CDC_RPM" | cut -d' ' -f1)" = b388f90b86617a4b51c65f85925863845e92f3f96d4a9d8f262175d540b15594
mkdir -p "$OB_CDC_SDK"
test -z "$(ls -A "$OB_CDC_SDK")"
temp=$(mktemp -d)
trap 'rm -rf "$temp"' EXIT
bsdtar -xf "$OB_CDC_RPM" -C "$temp"
docker run --rm --platform linux/arm64 --pull=never --network none \
    -v "$temp/home/admin/oceanbase:/probe:ro" \
    -v "$(cd "$(dirname "$0")" && pwd)/oceanbase_sdk.cc:/src.cc:ro" \
    -v "$(cd "$OB_CDC_SDK" && pwd):/work" -w /work \
    gcc@sha256:1beaab7bcf0d944c52b4257b6c6d5ac3b6f059932c716d4be4418f81cf280d8d bash -ec '
g++ -D_GLIBCXX_USE_CXX11_ABI=0 -I/probe/include /src.cc -L/probe/lib64 -lobcdc -Wl,--allow-shlib-undefined -o probe
for file in $(LD_LIBRARY_PATH=/probe/lib64 ldd probe |awk "/=> \\// {print \$3}" |grep -v probe);do cp -L "$file" .;done
cp -L /lib/ld-linux-aarch64.so.1 .
'
