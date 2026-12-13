# 0033. Draw the window with wgpu, OpenGL as the fallback

- Status: accepted; its Windows order (Vulkan, then DirectX 12) is superseded by [0034](0034-opengl-first-on-windows.md), because both start slowly once the graphics have been idle
- Date: 2026-12-05
- Replaces: eframe's default glow (OpenGL) renderer, chosen by default rather than by an ADR

## Context
PAVI drew its window with eframe's default renderer, glow (OpenGL). Scrolling ran at the screen's 144 Hz, but the UI thread then took a whole core. Its own work was about 1 ms a frame: the rest was the OpenGL driver waiting for the screen inside `SwapBuffers` by spinning, not sleeping. On a laptop that is heat, fan noise and battery for as long as the user scrolls.

eframe 0.31 can also draw with wgpu, which presents through Vulkan, DirectX 12 or Metal. Measured on the reference laptop (i5-11400H, Intel UHD at 144 Hz plus an RTX 3050 Ti, Windows 11, 5M-row file, mouse wheel for 6 s):

| | OpenGL (glow) | wgpu on Vulkan | wgpu on DirectX 12 | wgpu's own OpenGL |
|---|---|---|---|---|
| frames a second | 143–144 | 145 | 143–145 | 141–142 |
| UI thread while scrolling | 98–100% of a core | **25–30%** | 27–42% | 38–48% |
| memory after start (working set) | 113 MB | 162–171 MB | 179–201 MB | 175–184 MB |
| visible window after | ~145 ms | ~230 ms | ~360 ms | ~150–180 ms |

These figures are with the settings below. eframe's own defaults cost far more: Vulkan and DirectX 12 looked at together, the fast GPU and large memory blocks took 490 MB and 370 ms.

## Decision
- **wgpu draws the window.** eframe's `wgpu` feature is on, beside its default `glow`.
- **One graphics API at a time:** Vulkan, then DirectX 12 on Windows; Metal on macOS; Vulkan elsewhere (`app::wgpu_backends`). wgpu loads the drivers of every API it may choose from, so it is given one per try. `WGPU_BACKEND` still decides alone.
- **OpenGL through glow when none can start** (old drivers, some virtual machines and remote desktops). eframe keeps its event loop, so each try opens its window in the same process. A failed try is logged once.
- **The integrated GPU** (`PowerPreference::LowPower`). eframe asks for the fast one, which wakes a laptop's discrete GPU for a 2D grid. `WGPU_POWER_PREF=high` still chooses it.
- **Small GPU memory blocks** (`MemoryHints::MemoryUsage`). An integrated GPU's memory is the computer's, and the default blocks took about 150 MB more.
- **`wgpu` as a direct dependency** of the app, at eframe's version, with only the `dx12` and `metal` features. egui-wgpu leaves both out, so macOS would have no backend and Windows only Vulkan. DirectX 12 adds three small crates (`gpu-allocator`, `presser`, `range-alloc`; MIT or Apache-2.0). Everything else was already in the lock file through eframe. (Later: eframe 0.38's wgpu 30 comes with all its backends, `dx12` and `metal` included, so the app uses `eframe::wgpu` and no longer depends on wgpu directly.)
- **The log keeps only wgpu's errors.** Its drivers warn on every start: present modes they don't know, optional features missing.

## Consequences
- Scrolling costs about a quarter of a core instead of a whole one, at the same frame rate. Rendering is the same: the same scenes drawn by both differ in about 1% of pixels, by at most 2 of 255 per channel.
- **Start-up** to the visible window is about 90 ms later (~230 ms, target 300 ms).
- **Memory** after start is about 50 MB more (~165 MB, target 200 MB).
- **The app binary** is about 4.7 MB larger.
- **Live window resizing** drew about 71 frames a second against 96 with OpenGL.
- A computer without Vulkan or DirectX 12 behaves as before, on OpenGL. A computer whose Vulkan driver fails starts about 0.6 s later, after the failed try.
- **Not checked by hand:** the Metal path on macOS and Vulkan on Linux build and pass the tests in CI, but nobody has looked at those windows.
