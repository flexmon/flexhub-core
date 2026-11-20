---
name: docker-cross-compilation
description: Always pass --platform linux/amd64 when building FlexHub images on an ARM workstation, or the pod fails to start with ImagePullBackOff.
---

# Docker cross-compilation

FlexHub's three service images (`flexdb`, `flexlog-agent`, `flexstream`) are
almost always deployed onto `linux/amd64` nodes. If you build them on an ARM
workstation — Apple Silicon, or an ARM Linux box — `docker build` produces an
`arm64` image by default.

The failure is not at build time. The image pushes fine, and only when the
scheduler tries to start it does the pod land in `ImagePullBackOff` with:

```
no match for platform in manifest: not found
```

### ❌ Incorrect

```bash
docker build -f crates/flexlog/Dockerfile -t <registry>/flexlog-agent:latest .
```

### ✅ Correct

```bash
docker build --platform linux/amd64 \
  -f crates/flexlog/Dockerfile \
  -t <registry>/flexlog-agent:latest .
```

Same for `crates/flexdb/Dockerfile` and `crates/flexstream/Dockerfile`. All
three are built from the **workspace root**, not from the crate directory, so
the shared crates are in the build context.

> [!NOTE]
> CI already builds on amd64 runners, so this only bites local builds. If an
> image works from CI and fails when you push it by hand, check the
> architecture first.

## Prefer a native amd64 runner over emulation

`--platform linux/amd64` on Apple Silicon runs the whole Rust compile under
QEMU. Measured here, that is **5.7x slower** than the same build native. It is
correct, just expensive, so use it for a one-off and not as a habit.

For anything repeated, build amd64 where amd64 is native:

- CI on an amd64 runner, which is what `publish-images.sh` targets.
- `docker buildx` with a remote amd64 builder node, so each platform of a
  multi-arch manifest is built natively rather than emulated.

When you do have to emulate, keep LTO thin. Fat LTO is the single longest step
in these builds and the emulation penalty applies to all of it:

```bash
docker build --platform linux/amd64 \
  --build-arg CARGO_PROFILE_RELEASE_LTO=thin \
  --build-arg CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 \
  -f crates/flexlog/Dockerfile -t <registry>/flexlog-agent:latest .
```

Fat LTO with `codegen-units = 1` is the workspace default and the Dockerfile
default. It needs more than the ~8 GB a stock Docker Desktop VM gives rustc;
past that limit the link step is SIGKILLed rather than slow.
