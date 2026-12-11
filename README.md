<div align="center">

# 🖊️ Realtime Whiteboard

**A real-time, multiplayer collaborative whiteboard — built on a CRDT-first architecture, in the spirit of Excalidraw.**

Draw together, live, with anyone who has the link. No accounts, no setup for your collaborators — just a URL.

[![Next.js](https://img.shields.io/badge/Next.js-14-black?logo=next.js)](https://nextjs.org/)
[![TypeScript](https://img.shields.io/badge/TypeScript-5-blue?logo=typescript)](https://www.typescriptlang.org/)
[![Yjs](https://img.shields.io/badge/CRDT-Yjs-orange)](https://yjs.dev/)
[![PartyKit](https://img.shields.io/badge/Realtime-PartyKit-purple)](https://www.partykit.io/)
[![Konva](https://img.shields.io/badge/Canvas-Konva-red)](https://konvajs.org/)
[![Supabase](https://img.shields.io/badge/Persistence-Supabase-3ECF8E?logo=supabase)](https://supabase.com/)
[![Tailwind CSS](https://img.shields.io/badge/Styling-TailwindCSS-38B2AC?logo=tailwind-css)](https://tailwindcss.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-lightgrey.svg)](#license)

</div>

---

## Table of Contents

- [Overview](#overview)
- [Why This Architecture](#why-this-architecture)
- [Feature Tour](#feature-tour)
- [Tech Stack](#tech-stack)
- [Architecture](#architecture)
- [Project Structure](#project-structure)
- [Getting Started](#getting-started)
  - [Prerequisites](#prerequisites)
  - [1. Install dependencies](#1-install-dependencies)
  - [2. Set up Supabase](#2-set-up-supabase)
  - [3. Configure environment variables](#3-configure-environment-variables)
  - [4. Run locally](#4-run-locally)
- [Keyboard Shortcuts](#keyboard-shortcuts)
- [Design Decisions & Trade-offs](#design-decisions--trade-offs)
- [Known Limitations & Roadmap](#known-limitations--roadmap)
- [Troubleshooting](#troubleshooting)
- [Contributing](#contributing)
- [License](#license)

---

## Overview

Realtime Whiteboard is a browser-based collaborative drawing surface where every stroke, shape, and cursor move is synchronized to every connected peer in real time — with automatic, conflict-free merging even if two people edit the same thing at the same instant. It's built to feel like Excalidraw: open the app, land straight on a canvas, start drawing, invite others with a link.

Under the hood, it's a demonstration of a specific, deliberate architecture: **Yjs** (a CRDT library) owns all shared state, **PartyKit** (WebSockets on Cloudflare's edge) is the transport that relays it, **react-konva** is the rendering surface, **Zustand** holds local-only UI state, and **Supabase** is the durable, boring Postgres table that survives server restarts.

## Why This Architecture

A whiteboard is a deceptively hard real-time systems problem: many people can edit the same object at the same time, on flaky networks, and everyone needs to converge to the *same* final state without a central "who wins" arbiter. This project's core bet is:

- **CRDTs remove the need to write merge logic by hand.** Yjs's `Y.Map` guarantees that no matter what order concurrent edits arrive in, every peer's document converges to an identical state — automatically. There is no custom conflict-resolution code anywhere in this repo.
- **Transport and state are cleanly separated.** PartyKit only moves bytes around; it has no opinion about shapes, tools, or colors. This means the sync layer is swappable in principle, and easy to reason about in isolation.
- **Ephemeral state never touches persistence.** Live cursors and selections ride on Yjs's separate Awareness protocol — they vanish the instant a peer disconnects, and are never written to Supabase, keeping the persisted document lean.

## Feature Tour

### 🎨 Drawing
- Select, Rectangle, Circle, Line, Arrow, Pencil (freehand), and Text tools
- Paste images directly from your clipboard onto the canvas
- Stroke color, background/fill color, stroke width, stroke style (solid/dashed/dotted), and opacity — all editable per-shape or as defaults for your next shape
- Infinite pan (middle-mouse or `Space` + drag) and zoom (scroll wheel, zoomed toward the cursor)

### 🖱️ Selection & Editing
- Multi-select via shift-click or marquee (drag-select)
- Group move, resize, and rotate via an on-canvas Transformer
- Right-click context menu: delete, duplicate, copy/paste, layer ordering, copy/paste styles, copy as PNG
- Full undo/redo, scoped so it only reverts *your own* edits — never a collaborator's
- Every standard keyboard shortcut you'd expect (see [table below](#keyboard-shortcuts))

### 🤝 Real-Time Collaboration
- Live multiplayer cursors, smoothly interpolated (not snapping), labeled with each person's name and color
- See what shapes your collaborators currently have selected, with a distinct outline color per peer
- **Invite dialog**: pick your display name and copy a room link — no QR code, no account required
- The board is *always* live; there's no separate "start session" step

### 💾 Persistence & Portability
- Every board auto-saves to Postgres (via Supabase) in the background — close the tab, come back later, everything's exactly as you left it
- Visiting the app's root URL returns you to your last board automatically (remembered per-browser)
- Export the whole scene as a portable `.json` file, or reimport one later
- Export the canvas as a PNG, with a live preview and a toggle for transparent vs. filled background

### 🌓 Polish
- Deliberate light/dark themes, applied before first paint (no flash)
- Context-aware custom cursors (crosshair while drawing, grab/grabbing while panning, text-beam over the text tool)
- Minimal, modern floating panels with restrained motion — no visual clutter

## Tech Stack

| Layer | Technology | Purpose |
|---|---|---|
| Framework | [Next.js](https://nextjs.org/) 14 (App Router) + TypeScript | App shell, routing, dev/build tooling |
| Canvas rendering | [Konva](https://konvajs.org/) + [react-konva](https://github.com/konvajs/react-konva) | All shape drawing, hit-testing, transforms |
| Shared state / CRDT | [Yjs](https://yjs.dev/) | Conflict-free replicated shape data + undo/redo |
| Real-time transport | [PartyKit](https://www.partykit.io/) + [y-partykit](https://github.com/partykit/partykit/tree/main/packages/y-partykit) + [partysocket](https://github.com/partykit/partysocket) | WebSocket relay for Yjs updates + Awareness (cursors/selections) |
| Local UI state | [Zustand](https://github.com/pmndrs/zustand) | Active tool, style defaults, theme — anything *not* shared |
| Persistence | [Supabase](https://supabase.com/) (Postgres) | Durable storage of each board's CRDT snapshot |
| Styling | [Tailwind CSS](https://tailwindcss.com/) | All UI styling, dark mode via class strategy |

## Architecture

```
 Browser A                     PartyKit Room "abc123"                Browser B
┌────────────┐   WebSocket    ┌──────────────────────┐  WebSocket   ┌────────────┐
│  Y.Doc A   │◄──────────────►│  y-partykit onConnect │◄────────────►│  Y.Doc B   │
│  (CRDT)    │  binary Yjs     │  (server Y.Doc,       │  binary Yjs  │  (CRDT)    │
│            │  updates +      │   in-memory)          │  updates +   │            │
│  Awareness │  awareness      │                        │  awareness   │  Awareness │
└────────────┘                 └──────────┬────────────┘              └────────────┘
                                           │ debounced
                                           │ Y.encodeStateAsUpdate()
                                           ▼
                                 ┌───────────────────┐
                                 │ Supabase Postgres  │
                                 │ boards(room_id,    │
                                 │        yjs_state)  │
                                 └───────────────────┘
```

**How a stroke gets from your screen to a collaborator's screen:**

1. You draw a shape → `react-konva` reports pointer events → `Canvas.tsx` builds a `ShapeData` object.
2. That object is written into a shared `Y.Map('shapes')` via `shapesMap.set(id, shape)`.
3. Yjs generates a compact binary update describing that change.
4. `YPartyKitProvider` ships that update over an existing WebSocket to the PartyKit room.
5. The PartyKit server (`party/server.ts`) relays it to every other connected peer, and separately (debounced) persists the document's full encoded state to Supabase.
6. Each peer's `Y.Map` observer fires, mirroring the change into local React state, triggering a re-render.

Live cursor positions and current selections follow a parallel, lighter-weight path via Yjs's **Awareness** protocol — never written to Supabase, gone instantly when a peer disconnects.

## Project Structure

```
whiteboard-app/
├── party/
│   └── server.ts              # PartyKit server: hosts the Yjs room, loads/persists Supabase snapshots
├── supabase/
│   └── schema.sql             # `boards` table + Row Level Security policies
├── src/
│   ├── app/
│   │   ├── page.tsx           # Root route — redirects into your last board (or a fresh one)
│   │   ├── layout.tsx         # Root layout; applies theme class before first paint
│   │   └── board/[roomId]/
│   │       └── page.tsx       # The actual whiteboard route
│   ├── components/
│   │   ├── Canvas.tsx         # The core: stage, coordinate math, drawing/selection/transform logic
│   │   ├── Cursors.tsx        # Smoothly interpolated peer cursors
│   │   ├── Toolbar.tsx        # Tool switcher
│   │   ├── StylePanel.tsx     # Stroke/fill/width/style/opacity + layer actions
│   │   ├── TopMenuBar.tsx     # File menu + Invite button
│   │   ├── ZoomControls.tsx   # Zoom HUD
│   │   ├── ContextMenu.tsx    # Right-click menu
│   │   ├── InviteDialog.tsx   # Name picker + shareable link
│   │   ├── TextEditorOverlay.tsx    # HTML textarea overlay for the text tool
│   │   ├── OpenFileWarningDialog.tsx
│   │   ├── ExportPngDialog.tsx
│   │   ├── ConfirmDialog.tsx
│   │   └── ToastProvider.tsx
│   ├── hooks/
│   │   ├── useWhiteboardSync.ts     # Yjs doc, PartyKit provider, Awareness, undo/redo
│   │   └── useKeyboardShortcuts.ts  # Every keyboard shortcut, centralized
│   ├── lib/
│   │   ├── shapeUtils.ts      # Bounding boxes, dash-array conversion, z-index helpers
│   │   ├── exportImport.ts    # Save/open .json scene, PNG rendering
│   │   ├── lastRoom.ts        # localStorage "last board" memory
│   │   ├── userIdentity.ts    # Persisted display name
│   │   └── supabaseClient.ts  # Browser-side Supabase client
│   ├── store/
│   │   └── useUIStore.ts      # Zustand: tool, style defaults, theme, zoom mirror
│   └── types/
│       └── index.ts           # Shared ShapeData / tool / awareness types
├── .env.local.example
├── partykit.json
└── package.json
```

## Getting Started

### Prerequisites

- Node.js 18+
- A free [Supabase](https://supabase.com/) account
- A free [Cloudflare](https://www.cloudflare.com/) account (for deploying PartyKit later — not required for local dev)

### 1. Install dependencies

```bash
npm install
```

### 2. Set up Supabase

Open your Supabase project's **SQL Editor** and run the contents of [`supabase/schema.sql`](./supabase/schema.sql). This creates the `boards` table (`room_id`, `yjs_state bytea`) along with Row Level Security policies that restrict writes to the service role only.

### 3. Configure environment variables

```bash
cp .env.local.example .env.local
```

Fill in the values — see inline comments in `.env.local.example` for exactly where to find each one in your Supabase/PartyKit dashboards:

| Variable | Used by | Notes |
|---|---|---|
| `NEXT_PUBLIC_PARTYKIT_HOST` | Browser | `127.0.0.1:1999` locally |
| `NEXT_PUBLIC_SUPABASE_URL` | Browser | Safe to expose publicly |
| `NEXT_PUBLIC_SUPABASE_ANON_KEY` | Browser | Safe to expose publicly (protected by RLS) |
| `SUPABASE_URL` | PartyKit server | Same URL as above |
| `SUPABASE_SERVICE_ROLE_KEY` | PartyKit server | **Secret.** Bypasses RLS. Never expose to the browser. |

> For local dev, PartyKit's dev server reads the server-side vars straight out of `.env.local`. For a *deployed* PartyKit instance, set them instead via `npx partykit env add`.

### 4. Run locally

```bash
npm run dev
```

This runs the Next.js dev server and the PartyKit dev server together. Open [http://localhost:3000](http://localhost:3000) — you'll land straight on a fresh board. Open the same URL in a second tab (or ask a friend to open your Invite link) to see live sync, cursors, and selection outlines in action.

## Keyboard Shortcuts

| Shortcut | Action |
|---|---|
| `V` / `1` | Select tool |
| `R` / `2` | Rectangle |
| `O` / `3` | Circle |
| `A` / `4` | Arrow |
| `L` / `5` | Line |
| `P` / `6` | Pencil |
| `T` / `7` | Text |
| `Delete` / `Backspace` | Delete selection |
| `⌘ / Ctrl` + `D` | Duplicate selection |
| `⌘ / Ctrl` + `C` / `V` | Copy / paste (also pastes clipboard images!) |
| `⌘ / Ctrl` + `A` | Select all |
| `⌘ / Ctrl` + `Z` / `⌘ / Ctrl` + `⇧` + `Z` | Undo / redo |
| `Esc` | Clear selection / cancel drawing |
| Arrow keys | Nudge selection (hold `Shift` for 10px) |
| `⌘ / Ctrl` + `+` / `-` / `0` | Zoom in / out / reset |
| Middle-mouse drag, or `Space` + drag | Pan |
| Scroll wheel | Zoom toward cursor |
| Double-click empty canvas | Add text (any tool) |

All shortcuts are automatically suppressed while typing in any text field, so normal typing never accidentally deletes shapes or swaps tools.

## Design Decisions & Trade-offs

A few choices in this codebase are deliberate, not oversights — documented here (and inline in code) so they're not mistaken for bugs:

- **JSON scene export, not raw Yjs binary.** `Y.encodeStateAsUpdate()` preserves full CRDT history, but that history is meaningless once re-imported into a *different* room's document anyway. Plain JSON is portable, human-readable, and sufficient since import always seeds fresh shapes rather than resuming a CRDT timeline.
- **Explicit `zIndex` field on every shape**, rather than relying on `Y.Map` iteration order — Yjs doesn't guarantee that order matches insertion once remote merges are involved, so layer ordering needs an explicit, well-defined field.
- **`localStorage` for "last board" and theme, not Yjs.** Both are per-browser navigation/UI preferences, not shared board content — they have no business living in the CRDT, and deliberately don't sync across devices (that's what the Invite link is for).
- **Bring/Send Forward/Backward nudge z-index by a fractional step**, rather than doing an exact neighbor-swap. A documented simplification that's correct for the common case (shapes already have distinct z-index values from insertion order).
- **Undo/redo is scoped per-client** via `Y.UndoManager`, so `Ctrl+Z` only reverts *your own* edits, never a collaborator's — matching what people intuitively expect in a shared document.


## Troubleshooting

| Symptom | Likely cause |
|---|---|
| "Connecting…" never disappears | PartyKit dev server isn't running, or `NEXT_PUBLIC_PARTYKIT_HOST` is misconfigured |
| Shapes sync between tabs but don't survive a refresh | Supabase env vars aren't set on the PartyKit side — check `npx partykit env list` |
| Canvas doesn't render | Check the browser console; `Canvas` is loaded client-only (`ssr: false`) specifically because Konva needs a real DOM |

## Contributing

Issues and pull requests are welcome. If you're proposing a larger change, consider opening an issue first to discuss the approach — particularly anything touching the Yjs document shape or the PartyKit persistence contract, since both have downstream implications for existing boards.

## License

MIT — see [LICENSE](./LICENSE) for details.
