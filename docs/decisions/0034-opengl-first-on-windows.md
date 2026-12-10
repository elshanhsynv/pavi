# 0034. Start wgpu on OpenGL on Windows

- Status: accepted
- Date: 2026-12-10
- Supersedes: the Windows order in ADR 0033 (Vulkan, then DirectX 12)

## Context
ADR 0033 drew the window with wgpu on Vulkan, then DirectX 12, on Windows. It measured about 230 ms to the visible window, but every run started seconds after the one before. A performance check on 2026-12-10 started PAVI after the graphics had been idle, as a user does. On the reference laptop (i5-11400H, Intel UHD at 144 Hz plus an RTX 3050 Ti, Windows 11, 5M-row file):

| Idle before the start | wgpu on Vulkan | wgpu on DirectX 12 | wgpu on OpenGL | glow (OpenGL) |
|---|---|---|---|---|
| under a second | ~230 ms | ~360 ms | ~140 ms | ~140 ms |
| 5 s | ~770 ms | — | — | — |
| 15–30 s | 1.4–1.5 s | 1.6–2.1 s | 130–210 ms | 135–175 ms |

The build from before the UI changes behaves the same, so this is not a regression in PAVI's code. Hiding NVIDIA's Vulkan driver doesn't help either: it is the Intel driver starting Vulkan or DirectX 12 cold. OpenGL starts quickly either way.

wgpu can also draw through OpenGL. It keeps most of what ADR 0033 gained over glow, measured in the same sitting (three rounds, mouse wheel for 6 s):

| | wgpu on OpenGL | wgpu on Vulkan | glow |
|---|---|---|---|
| frames a second while scrolling | 142–143 | 145 | 143 |
| window's thread while scrolling | 36–48% of a core | 25–31% | 98% |
| memory after start (working set) | 118–128 MB | 162–166 MB | 113 MB |
| live resizing, frames a second | 65 | 64 | 68–69 |

Screenshots of the grid, a column menu, the profile and a chart drawn by wgpu on OpenGL and on Vulkan differ by at most 1 of 255 per channel.

## Decision
- On Windows, wgpu tries **OpenGL first**, then Vulkan, then DirectX 12, still one API per try (`app::wgpu_backends`). glow stays the last fallback.
- macOS (Metal) and other systems (Vulkan) are unchanged. Nobody has measured how fast they start cold.
- `WGPU_BACKEND` still decides alone, so `WGPU_BACKEND=vulkan` brings back ADR 0033's choice.

## Consequences
- **Start-up** on Windows is about 140 ms whether or not the graphics were idle, against 0.75–1.5 s before.
- **Memory** is about 40 MB lower (~120 MB). Only the OpenGL drivers are loaded.
- **Scrolling** takes about 40% of a core instead of about 27%: still well under glow's whole core.
- **Start-up timing:** the targets in PERFORMANCE.md are now measured after the graphics have been idle (25 s), as well as warm.
