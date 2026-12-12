# Python application layout

Tater uses a flat package layout: the `tater/` package sits beside the existing
`hydra/`, `tater_voice/`, `notify/`, `spudex/`, and `tateros/` packages. Source,
Docker, and macOS deployments continue to run from the same application root.

## Implementation packages

| Package | Responsibility |
| --- | --- |
| `tater/audio/` | Speech settings, synthesis workers, announcements, AirPlay, and playback |
| `tater/conversation/` | Conversation artifacts and emoji responses |
| `tater/extensions/` | Core, Portal, Integration, and Verba discovery, settings, tools, and lifecycle |
| `tater/identity/` | People, face recognition workers, and administrative access |
| `tater/llm/` | Model runtime, tool-response parsing, vision/media settings, and web research |
| `tater/personal/` | Shared RSS storage |
| `tater/runtime/` | Redis, task executors, hardware diagnostics, process helpers, and memory sizing |
| `tater/spudlink/` | Shared model access and Little Spud home views |
| `tater/voice/` | Shared voice entity definitions |
| `tater/web/` | FastAPI application and request validation schemas |

The large backend and model runtime remain orchestration modules. Independent
request validation, extension lifecycle, response parsing, hardware diagnostics,
process helpers, and memory sizing have been extracted into focused modules.
Further extraction should follow clear dependencies rather than dividing files
into arbitrary numbered parts.

## Compatibility

The root Python files are standalone entry points for older launchers, workers,
and extension author scripts. The list is maintained as
`STANDALONE_ENTRY_POINTS` in `tater/_compat.py`.

Installed Cores, Portals, Integrations, and Verbas can keep importing their
original names. Tater installs those aliases when its package loads, and they
resolve on demand to the same module objects as the package imports. They share
the same caches, locks, Redis clients, classes, and mutable state. Use the
package paths for new application code and standalone tools.

App paths, version lookup, and deployment profiles live under `tater/runtime/`.
`APP_ROOT` points to the directory containing the launch scripts, static assets
and extension folders in both the source and packaged app layouts.

The web launcher uses `tater.web.application:app`. Tater starts its workers as
`tater.identity.worker`, `tater.audio.worker`, and `tater.llm.worker` from the
application directory. The earlier web import name and worker scripts still
work for older launchers.

## Checks

Run `python -m unittest scripts.test_python_package_layout` with the application
dependencies installed. It checks import identity in both orders, worker entry
points, request-model compatibility, static paths, and actual HTTP handling.
Runtime checks use an isolated Redis instance and temporary data directories.

Existing regression tests inspect implementation files under `tater/`. The
stand-alone Amlogic USB test now lives in `scripts/test_amlogic_usb.py`.
No Core or Portal installation layout changes are required.
