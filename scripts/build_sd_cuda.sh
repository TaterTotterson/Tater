#!/bin/sh
# Shared native and Docker build. Keep this revision aligned with images/catalog.py.
set -eu
revision=bb5af6a8ae0eb55b76586a1b0874e11dfdd701b3
target="${1:?Pass an installation directory}"
mkdir -p "$target"
if [ -x "$target/sd-cli" ] && [ -x "$target/sd-server" ] && [ "$(cat "$target/revision" 2>/dev/null || true)" = "$revision" ]; then
    exit 0
fi
work="$(mktemp -d "${TMPDIR:-/tmp}/tater-sd-cuda.XXXXXXXX")"
trap 'rm -rf -- "$work"' EXIT
git init -q "$work/src"
git -C "$work/src" fetch --depth=1 https://github.com/leejet/stable-diffusion.cpp.git "$revision"
git -C "$work/src" checkout -q --detach "$revision"
git -C "$work/src" submodule update --init --depth=1 ggml thirdparty/libwebp thirdparty/libwebm

# Link statically to ggml and the codecs so the runtime only needs CUDA and system libraries.
set -- -DSD_CUDA=ON -DSD_CUDA_CUTLASS_PATH:PATH= -DGGML_NATIVE=OFF \
    -DSD_BUILD_SHARED_LIBS=OFF -DSD_BUILD_SHARED_GGML_LIB=OFF -DBUILD_SHARED_LIBS=OFF \
    -DSD_OPENSSL=OFF -DSD_WEBM=ON -DSD_WEBP=ON -DSD_BUILD_EXAMPLES=ON -DSD_SERVER_BUILD_FRONTEND=OFF
if [ -n "${TATER_CUDA_STUB_DIR:-}" ]; then
    set -- "$@" "-DCMAKE_EXE_LINKER_FLAGS=-L$TATER_CUDA_STUB_DIR -Wl,-rpath-link,$TATER_CUDA_STUB_DIR"
fi
cmake -S "$work/src" -B "$work/build" -DCMAKE_BUILD_TYPE=Release "$@"
cmake --build "$work/build" --config Release --target sd-cli sd-server --parallel "${TATER_SD_BUILD_JOBS:-2}"
for binary in sd-cli sd-server; do
    install -m 0755 "$work/build/bin/$binary" "$target/$binary.new"
    mv -f "$target/$binary.new" "$target/$binary"
done
printf '%s\n' "$revision" > "$target/revision"
