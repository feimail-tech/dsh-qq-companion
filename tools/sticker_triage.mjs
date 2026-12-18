import { createServer } from 'node:http'
import { copyFileSync, existsSync, mkdirSync, readdirSync, readFileSync, statSync } from 'node:fs'
import { homedir } from 'node:os'
import { basename, extname, join } from 'node:path'

import {
  loadStickers,
  normalizeCategory,
  removeSticker,
  updateStickerStore,
  shortHash,
  STICKERS_DIR,
  STICKERS_FILE,
  STICKERS_TRASH_DIR,
  upsertSticker,
} from '../bridge/stickers.js'

const DSH_HOME = process.env.DSH_HOME || join(homedir(), '.dsh')
const PORT = Number(process.env.PORT || 18765)
const HOST = process.env.HOST || '127.0.0.1'

const STICKERS_JSON_PATH = join(DSH_HOME, STICKERS_FILE)
const STICKERS_IMG_DIR = join(DSH_HOME, STICKERS_DIR)
const TRASH_IMG_DIR = join(DSH_HOME, STICKERS_TRASH_DIR)

const MIME_MAP = {
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.gif': 'image/gif',
  '.webp': 'image/webp',
}

const SUSPECT_NOTES = {}

const SAFE_IMG_NAME_RE = /^[a-f0-9]{6,64}\.(png|jpg|jpeg|gif|webp)$/i

function readImageDims(buf) {
  try {
    if (!Buffer.isBuffer(buf) || buf.length < 12) return null
    if (
      buf.length >= 24 &&
      buf[0] === 0x89 && buf[1] === 0x50 && buf[2] === 0x4e && buf[3] === 0x47 &&
      buf.toString('ascii', 12, 16) === 'IHDR'
    ) {
      const width = buf.readUInt32BE(16)
      const height = buf.readUInt32BE(20)
      return width > 0 && height > 0 ? { width, height } : null
    }
    if (buf.length >= 10 && (buf.toString('ascii', 0, 6) === 'GIF87a' || buf.toString('ascii', 0, 6) === 'GIF89a')) {
      const width = buf.readUInt16LE(6)
      const height = buf.readUInt16LE(8)
      return width > 0 && height > 0 ? { width, height } : null
    }
    if (buf.length >= 30 && buf.toString('ascii', 0, 4) === 'RIFF' && buf.toString('ascii', 8, 12) === 'WEBP') {
      const chunk = buf.toString('ascii', 12, 16)
      if (chunk === 'VP8X' && buf.length >= 30) {
        const width = 1 + (buf[24] | (buf[25] << 8) | (buf[26] << 16))
        const height = 1 + (buf[27] | (buf[28] << 8) | (buf[29] << 16))
        return width > 0 && height > 0 ? { width, height } : null
      }
      if (chunk === 'VP8L' && buf.length >= 25 && buf[20] === 0x2f) {
        const b = buf.readUInt32LE(21)
        const width = (b & 0x3fff) + 1
        const height = ((b >> 14) & 0x3fff) + 1
        return width > 0 && height > 0 ? { width, height } : null
      }
      if (chunk === 'VP8 ' && buf.length >= 30 && buf[23] === 0x9d && buf[24] === 0x01 && buf[25] === 0x2a) {
        const width = buf.readUInt16LE(26) & 0x3fff
        const height = buf.readUInt16LE(28) & 0x3fff
        return width > 0 && height > 0 ? { width, height } : null
      }
    }
    if (buf[0] === 0xff && buf[1] === 0xd8) {
      let off = 2
      while (off + 4 < buf.length) {
        if (buf[off] !== 0xff) {
          off += 1
          continue
        }
        while (off < buf.length && buf[off] === 0xff) off += 1
        if (off >= buf.length) break
        const marker = buf[off]
        off += 1
        if (marker === 0xd8 || marker === 0xd9 || marker === 0x01 || (marker >= 0xd0 && marker <= 0xd7)) continue
        if (off + 2 > buf.length) break
        const segLen = buf.readUInt16BE(off)
        if (segLen < 2) break
        const isSof = (marker >= 0xc0 && marker <= 0xc3) || (marker >= 0xc5 && marker <= 0xc7) || (marker >= 0xc9 && marker <= 0xcb) || (marker >= 0xcd && marker <= 0xcf)
        if (isSof && off + 7 <= buf.length) {
          const height = buf.readUInt16BE(off + 3)
          const width = buf.readUInt16BE(off + 5)
          return width > 0 && height > 0 ? { width, height } : null
        }
        off += segLen
      }
    }
  } catch {
    /* ignore */
  }
  return null
}

function listTrashFiles() {
  if (!existsSync(TRASH_IMG_DIR)) return []
  try {
    return readdirSync(TRASH_IMG_DIR)
      .filter((name) => SAFE_IMG_NAME_RE.test(name))
      .map((name) => {
        const p = join(TRASH_IMG_DIR, name)
        const st = statSync(p)
        return {
          filename: name,
          shortHash: name.slice(0, 6),
          ext: extname(name).slice(1).toLowerCase(),
          bytes: st.size,
          mtimeMs: st.mtimeMs,
        }
      })
      .sort((a, b) => b.mtimeMs - a.mtimeMs)
  } catch {
    return []
  }
}

function buildStickersPayload() {
  const store = loadStickers(STICKERS_JSON_PATH)
  const list = Object.values(store.stickers || {})
    .filter((e) => e && typeof e === 'object' && e.hash)
    .map((e) => {
      const sh = shortHash(e.hash)
      const fname = basename(String(e.file ?? ''))
      const fullPath = fname ? join(STICKERS_IMG_DIR, fname) : ''
      let bytes = 0
      let width = null
      let height = null
      if (fullPath && existsSync(fullPath)) {
        try {
          const buf = readFileSync(fullPath)
          bytes = buf.length
          const dims = readImageDims(buf)
          if (dims) {
            width = dims.width
            height = dims.height
          }
        } catch {
          /* ignore */
        }
      }
      return {
        hash: String(e.hash),
        shortHash: sh,
        category: normalizeCategory(e.category, 'meme'),
        mood: String(e.mood ?? ''),
        description: String(e.description ?? ''),
        ext: String(e.ext ?? extname(fname).slice(1)).toLowerCase(),
        file: fname,
        sentCount: Number(e.sentCount ?? 0),
        addedAt: Number(e.addedAt ?? 0),
        bytes,
        width,
        height,
        suspectNote: SUSPECT_NOTES[sh] ?? '',
      }
    })
    .sort((a, b) => b.addedAt - a.addedAt)

  const trash = listTrashFiles()
  return {
    ok: true,
    total: list.length,
    selfCount: list.filter((x) => x.category === 'self').length,
    memeCount: list.filter((x) => x.category === 'meme').length,
    trashCount: trash.length,
    stickers: list,
  }
}

function backupStamp() {
  const d = new Date()
  const p = (n) => String(n).padStart(2, '0')
  return `${d.getFullYear()}${p(d.getMonth() + 1)}${p(d.getDate())}-${p(d.getHours())}${p(d.getMinutes())}${p(d.getSeconds())}`
}

function sendJson(res, status, data) {
  const body = JSON.stringify(data)
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
  })
  res.end(body)
}

function serveImageFile(res, dir, rawName) {
  let decoded = ''
  try {
    decoded = decodeURIComponent(rawName)
  } catch {
    res.writeHead(400)
    res.end('Bad filename')
    return
  }
  const clean = basename(decoded)
  if (clean !== decoded || !SAFE_IMG_NAME_RE.test(clean)) {
    res.writeHead(403)
    res.end('Forbidden filename')
    return
  }
  const target = join(dir, clean)
  if (!existsSync(target)) {
    res.writeHead(404)
    res.end('Not found')
    return
  }
  const ext = extname(clean).toLowerCase()
  const mime = MIME_MAP[ext] || 'application/octet-stream'
  const buf = readFileSync(target)
  res.writeHead(200, {
    'Content-Type': mime,
    'Content-Length': String(buf.length),
    'Cache-Control': 'public, max-age=3600',
  })
  res.end(buf)
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = []
    let size = 0
    req.on('data', (chunk) => {
      size += chunk.length
      if (size > 4 * 1024 * 1024) {
        reject(new Error('Payload too large'))
        req.destroy()
        return
      }
      chunks.push(chunk)
    })
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')))
    req.on('error', reject)
  })
}

const HTML_PAGE = `<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>QQ 表情包分拣台</title>
<style>
  :root {
    --bg: #f6f7f9;
    --surface: #ffffff;
    --surface-muted: #f0f2f6;
    --text: #181c24;
    --text-muted: #5a6475;
    --border: #dfe3eb;
    --accent: #2f54eb;
    --accent-soft: #eef2ff;
    --danger: #cf222e;
    --danger-soft: #fff1f0;
    --warn: #b25e09;
    --warn-soft: #fff8eb;
    --ok: #1a7f37;
    --ok-soft: #effaf1;
    --radius: 8px;
    --font: "PingFang SC", "Noto Sans SC", "Microsoft YaHei", system-ui, sans-serif;
  }

  *, *::before, *::after { box-sizing: border-box; }

  html {
    overflow-x: clip;
  }

  body {
    margin: 0;
    overflow-x: clip;
    font-family: var(--font);
    font-size: 14px;
    line-height: 1.5;
    color: var(--text);
    background: var(--bg);
    -webkit-font-smoothing: antialiased;
  }

  button, input, select, textarea {
    font: inherit;
    color: inherit;
  }

  button {
    cursor: pointer;
    border: 1px solid var(--border);
    background: var(--surface);
    border-radius: 6px;
    padding: 6px 12px;
    transition: background-color 120ms ease, border-color 120ms ease, color 120ms ease;
  }

  button:hover:not(:disabled) {
    border-color: #b7c0d1;
    background: #fafbfd;
  }

  button:disabled {
    opacity: 0.48;
    cursor: not-allowed;
  }

  button:focus-visible, input:focus-visible, select:focus-visible, textarea:focus-visible {
    outline: 2px solid var(--accent);
    outline-offset: 2px;
  }

  .btn-primary {
    background: var(--accent);
    border-color: var(--accent);
    color: #fff;
    font-weight: 600;
  }
  .btn-primary:hover:not(:disabled) {
    background: #2443c7;
    border-color: #2443c7;
  }

  .btn-danger {
    background: var(--danger);
    border-color: var(--danger);
    color: #fff;
    font-weight: 600;
  }
  .btn-danger:hover:not(:disabled) {
    background: #ad1c26;
    border-color: #ad1c26;
  }

  .topbar {
    position: sticky;
    top: 0;
    z-index: 20;
    width: 100%;
    max-width: 100vw;
    overflow-x: clip;
    background: rgba(255, 255, 255, 0.96);
    border-bottom: 1px solid var(--border);
    backdrop-filter: blur(6px);
  }

  .topbar-inner {
    max-width: 1480px;
    margin: 0 auto;
    padding: 12px 16px;
    display: flex;
    flex-direction: column;
    gap: 10px;
    min-width: 0;
  }

  .top-row {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    min-width: 0;
  }

  .brand {
    display: flex;
    align-items: baseline;
    flex-wrap: wrap;
    gap: 12px;
  }

  .brand h1 {
    margin: 0;
    font-size: 18px;
    font-weight: 700;
    letter-spacing: -0.01em;
  }

  .stats {
    display: flex;
    flex-wrap: wrap;
    gap: 10px;
    font-size: 13px;
    color: var(--text-muted);
  }

  .stats strong { color: var(--text); font-weight: 600; }
  .stats .stat-dirty strong { color: var(--accent); }
  .stats .stat-trash strong { color: var(--danger); }

  .actions {
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
  }

  .controls-row {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    min-width: 0;
  }

  .tabs {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
    min-width: 0;
    max-width: 100%;
    flex: 1 1 auto;
  }

  .tab-btn {
    padding: 5px 10px;
    font-size: 13px;
    background: var(--surface-muted);
    border-color: transparent;
    color: var(--text-muted);
    white-space: nowrap;
  }

  .tab-btn[aria-pressed="true"] {
    background: var(--accent-soft);
    color: var(--accent);
    border-color: #c7d4ff;
    font-weight: 600;
  }

  .tab-btn.tab-warn[aria-pressed="true"] {
    background: var(--warn-soft);
    color: var(--warn);
    border-color: #f0cf9b;
  }

  .tab-btn.tab-danger[aria-pressed="true"] {
    background: var(--danger-soft);
    color: var(--danger);
    border-color: #f4b6ba;
  }

  .filters-right {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 8px;
    flex: 1 1 auto;
    justify-content: flex-end;
  }

  .search-input {
    min-width: 180px;
    max-width: 280px;
    flex: 1 1 200px;
    padding: 5px 10px;
    border: 1px solid var(--border);
    border-radius: 6px;
    background: var(--surface);
  }

  .sort-select {
    padding: 5px 8px;
    border: 1px solid var(--border);
    border-radius: 6px;
    background: var(--surface);
  }

  .status-line {
    font-size: 12px;
    color: var(--text-muted);
    display: flex;
    justify-content: space-between;
    flex-wrap: wrap;
    gap: 8px;
  }

  main {
    max-width: 1480px;
    width: 100%;
    margin: 0 auto;
    padding: 16px;
  }

  .grid {
    display: grid;
    grid-template-columns: repeat(auto-fill, minmax(260px, 1fr));
    gap: 14px;
    width: 100%;
    min-width: 0;
  }

  .card {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 10px;
    min-width: 0;
    overflow: hidden;
    display: flex;
    flex-direction: column;
    gap: 8px;
    transition: border-color 120ms ease, opacity 120ms ease;
  }

  /* Defer offscreen rendering strictly below the initial viewport */
  .card-deferred {
    content-visibility: auto;
    contain-intrinsic-size: auto none auto 360px;
  }

  .card.is-dirty {
    border-color: var(--accent);
    box-shadow: 0 0 0 1px rgba(47, 84, 235, 0.16);
  }

  .card.is-trash {
    border-color: var(--danger);
    background: #fffafa;
  }

  .card.is-trash .thumb-wrap img {
    opacity: 0.42;
    filter: grayscale(40%);
  }

  .thumb-wrap {
    position: relative;
    height: 190px;
    width: 100%;
    min-width: 0;
    background: var(--surface-muted);
    border-radius: 6px;
    display: flex;
    align-items: center;
    justify-content: center;
    overflow: hidden;
    padding: 6px;
    border: 1px solid #e7eaf0;
    cursor: zoom-in;
  }

  .thumb-wrap img {
    max-width: 100%;
    max-height: 100%;
    width: auto;
    height: auto;
    object-fit: contain;
    display: block;
  }

  .badge-corner {
    position: absolute;
    top: 6px;
    left: 6px;
    font-size: 11px;
    padding: 2px 6px;
    border-radius: 4px;
    font-weight: 600;
    background: rgba(24, 28, 36, 0.72);
    color: #fff;
  }

  .badge-trash-tag {
    position: absolute;
    top: 6px;
    right: 6px;
    font-size: 11px;
    padding: 2px 6px;
    border-radius: 4px;
    font-weight: 600;
    background: var(--danger);
    color: #fff;
  }

  .meta-row {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 4px 6px;
    font-size: 12px;
    color: var(--text-muted);
    font-variant-numeric: tabular-nums;
  }

  .meta-hash {
    font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    font-weight: 600;
    color: var(--text);
  }

  .suspect-banner {
    font-size: 12px;
    color: var(--warn);
    background: var(--warn-soft);
    border: 1px solid #f4d6a3;
    border-radius: 5px;
    padding: 4px 7px;
  }

  .field-row {
    display: flex;
    gap: 6px;
    align-items: center;
  }

  .mood-input {
    width: 84px;
    flex: 0 0 84px;
    padding: 4px 7px;
    font-size: 12px;
    border: 1px solid var(--border);
    border-radius: 5px;
    background: var(--surface);
  }

  .desc-input {
    flex: 1 1 auto;
    min-width: 0;
    padding: 4px 7px;
    font-size: 12px;
    border: 1px solid var(--border);
    border-radius: 5px;
    background: var(--surface);
  }

  .seg-group {
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 5px;
    margin-top: auto;
    width: 100%;
  }

  .seg-btn {
    padding: 6px 4px;
    font-size: 12px;
    font-weight: 500;
    background: var(--surface-muted);
    border-color: transparent;
    color: var(--text-muted);
    text-align: center;
  }

  .seg-btn[data-kind="self"][aria-pressed="true"] {
    background: var(--accent);
    color: #fff;
    font-weight: 600;
  }

  .seg-btn[data-kind="meme"][aria-pressed="true"] {
    background: #1f2937;
    color: #fff;
    font-weight: 600;
  }

  .seg-btn[data-kind="trash"][aria-pressed="true"] {
    background: var(--danger);
    color: #fff;
    font-weight: 600;
  }

  /* Single-card triage mode */
  .single-stage {
    max-width: 780px;
    margin: 8px auto 32px;
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 18px;
    display: flex;
    flex-direction: column;
    gap: 14px;
  }

  .single-head {
    display: flex;
    justify-content: space-between;
    align-items: center;
    flex-wrap: wrap;
    gap: 8px;
    color: var(--text-muted);
    font-size: 13px;
  }

  .single-preview {
    min-height: 280px;
    max-height: 460px;
    background: var(--surface-muted);
    border: 1px solid var(--border);
    border-radius: 8px;
    display: flex;
    align-items: center;
    justify-content: center;
    padding: 12px;
  }

  .single-preview img {
    max-width: 100%;
    max-height: 430px;
    object-fit: contain;
  }

  .single-fields {
    display: flex;
    flex-wrap: wrap;
    gap: 8px;
  }

  .single-fields .mood-input {
    width: 110px;
    flex: 0 0 110px;
    font-size: 13px;
    padding: 7px 10px;
  }

  .single-fields .desc-input {
    font-size: 13px;
    padding: 7px 10px;
  }

  .single-actions {
    display: grid;
    grid-template-columns: repeat(3, 1fr);
    gap: 10px;
  }

  .single-actions .seg-btn {
    padding: 11px 8px;
    font-size: 14px;
  }

  .single-nav {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 10px;
    padding-top: 6px;
    border-top: 1px solid var(--border);
  }

  .kbd-hint {
    font-size: 12px;
    color: var(--text-muted);
  }

  .empty-state {
    background: var(--surface);
    border: 1px dashed var(--border);
    border-radius: var(--radius);
    padding: 40px 20px;
    text-align: center;
    color: var(--text-muted);
  }

  /* Native dialog modal rules per guidance */
  dialog {
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 0;
    max-width: 480px;
    width: calc(100vw - 32px);
    background: var(--surface);
    color: var(--text);
    box-shadow: 0 16px 40px rgba(0, 0, 0, 0.16);
  }

  dialog[open] {
    display: block;
  }

  dialog:modal {
    overscroll-behavior: contain;
  }

  dialog::backdrop {
    background: rgba(18, 22, 30, 0.42);
    overflow: hidden;
    overscroll-behavior: contain;
  }

  .dialog-body {
    padding: 20px;
  }

  .dialog-body h1 {
    margin: 0 0 10px;
    font-size: 17px;
  }

  .dialog-summary {
    margin: 0 0 14px;
    font-size: 14px;
    color: var(--text-muted);
    line-height: 1.6;
  }

  .dialog-preview-list {
    max-height: 180px;
    overflow: auto;
    background: var(--surface-muted);
    border-radius: 6px;
    padding: 8px 10px;
    margin-bottom: 16px;
    font-size: 12px;
    color: var(--text);
  }

  .dialog-footer {
    display: flex;
    justify-content: flex-end;
    gap: 8px;
  }

  /* Persistent toast notifications region */
  .toast-region {
    position: fixed;
    right: 16px;
    bottom: 16px;
    z-index: 50;
    display: flex;
    flex-direction: column;
    gap: 8px;
    max-width: min(360px, calc(100vw - 32px));
    pointer-events: none;
  }

  .toast-popover {
    position: relative;
    inset: auto;
    margin: 0;
    pointer-events: auto;
    border: 1px solid var(--border);
    border-radius: 8px;
    background: var(--surface);
    color: var(--text);
    padding: 12px 14px;
    box-shadow: 0 8px 24px rgba(0, 0, 0, 0.12);
    opacity: 0;
    transform: translateY(8px);
    transition: opacity 180ms ease, transform 180ms ease, display 180ms ease, overlay 180ms ease;
    transition-behavior: allow-discrete;
  }

  .toast-popover:is(:popover-open, .\\:popover-open) {
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 12px;
    opacity: 1;
    transform: translateY(0);
  }

  @starting-style {
    .toast-popover:is(:popover-open, .\\:popover-open) {
      opacity: 0;
      transform: translateY(8px);
    }
  }

  .toast-popover.is-ok { border-left: 4px solid var(--ok); }
  .toast-popover.is-err { border-left: 4px solid var(--danger); }

  .toast-close {
    padding: 2px 7px;
    font-size: 12px;
    flex: 0 0 auto;
  }

  .inclusively-hidden {
    position: absolute;
    width: 1px;
    height: 1px;
    overflow: hidden;
    clip-path: inset(50%);
    white-space: nowrap;
  }

  @media (prefers-reduced-motion: reduce) {
    .toast-popover {
      transition: none;
    }
  }

  .status-line span {
    overflow-wrap: anywhere;
  }

  .kbd-banner {
    display: inline;
  }

  @media (max-width: 640px) {
    .topbar-inner { padding: 10px 12px; }
    main { padding: 12px; }
    .grid {
      grid-template-columns: minmax(0, 1fr);
      gap: 10px;
    }
    .thumb-wrap { height: 185px; width: 100%; max-width: 100%; }
    .field-row { flex-direction: column; align-items: stretch; }
    .mood-input { width: 100%; flex: none; }
    .single-actions { grid-template-columns: 1fr; }
    .controls-row {
      flex-direction: column;
      align-items: stretch;
    }
    .tabs { width: 100%; }
    .filters-right {
      justify-content: stretch;
      flex-direction: column;
      align-items: stretch;
      width: 100%;
    }
    .search-input, .sort-select {
      max-width: none;
      width: 100%;
      min-width: 0;
      flex: none;
    }
    .status-line {
      flex-direction: column;
      gap: 4px;
    }
    .kbd-banner { display: none; }
    .card, .card > *, .seg-group, .meta-row, .field-row {
      max-width: 100%;
      min-width: 0;
    }
    .seg-btn {
      min-width: 0;
      padding: 6px 2px;
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }
  }
</style>
</head>
<body>
  <header class="topbar">
    <div class="topbar-inner">
      <div class="top-row">
        <div class="brand">
          <h1>表情包可视化分拣台</h1>
          <div class="stats" id="stats-bar">
            <span>加载中...</span>
          </div>
        </div>
        <div class="actions">
          <button type="button" id="btn-mode-toggle">切到单张快筛</button>
          <button type="button" id="btn-reset" disabled>撤销未保存</button>
          <button type="button" id="btn-apply" class="btn-primary" disabled>保存并应用</button>
        </div>
      </div>

      <div class="controls-row">
        <div class="tabs" role="group" aria-label="分类筛选">
          <button type="button" class="tab-btn" data-filter="all" aria-pressed="true">全部</button>
          <button type="button" class="tab-btn" data-filter="self" aria-pressed="false">本人 (self)</button>
          <button type="button" class="tab-btn" data-filter="meme" aria-pressed="false">他人/梗图 (meme)</button>
          <button type="button" class="tab-btn tab-warn" data-filter="suspect" aria-pressed="false">待审重点</button>
          <button type="button" class="tab-btn" data-filter="dirty" aria-pressed="false">已修改</button>
          <button type="button" class="tab-btn tab-danger" data-filter="trash" aria-pressed="false">待移回收站</button>
          <button type="button" class="tab-btn" data-filter="trashed" aria-pressed="false">已移回收站</button>
        </div>
        <div class="filters-right">
          <input type="search" id="search-box" class="search-input" placeholder="搜哈希 / 情绪 / 描述..." aria-label="搜索表情包">
          <select id="sort-select" class="sort-select" aria-label="排序方式">
            <option value="newest">最新入库优先</option>
            <option value="sent">发送次数最多</option>
            <option value="bytes">文件体积最大</option>
          </select>
        </div>
      </div>

      <div class="status-line">
        <span id="persistent-status" role="status">正在读取表情包库...</span>
        <span class="kbd-banner">快捷键（单张模式）：1 设为本人 · 2 设为他人 · 3 标为回收站 · 左右方向键翻页</span>
      </div>
    </div>
  </header>

  <main id="main-content"></main>

  <dialog id="apply-dialog" closedby="any" aria-labelledby="apply-dialog-title">
    <form method="dialog" class="dialog-body">
      <h1 id="apply-dialog-title">确认保存分拣结果？</h1>
      <p class="dialog-summary" id="dialog-summary-text"></p>
      <div class="dialog-preview-list" id="dialog-preview-list"></div>
      <div class="dialog-footer">
        <button type="submit" value="cancel" autofocus>取消</button>
        <button type="submit" value="confirm" id="dialog-confirm-btn" class="btn-primary">确认写入并迁移</button>
      </div>
    </form>
  </dialog>

  <div class="toast-region" role="region" aria-label="操作通知" id="toast-region">
    <div id="toast-popover" popover="manual" class="toast-popover">
      <span id="toast-message"></span>
      <button type="button" class="toast-close" popovertarget="toast-popover" popovertargetaction="hide">关闭</button>
    </div>
  </div>

  <p class="inclusively-hidden">操作结果通知</p>
  <div id="live-announcer" class="inclusively-hidden" aria-live="polite"></div>

<script>
(() => {
  const state = {
    items: [],
    trashItems: [],
    trashCount: 0,
    originals: new Map(),
    drafts: new Map(),
    markedTrash: new Set(),
    filter: 'all',
    search: '',
    sort: 'newest',
    mode: 'grid', // 'grid' | 'single'
    singleIndex: 0,
    busy: false,
  }

  const elStats = document.getElementById('stats-bar')
  const elMain = document.getElementById('main-content')
  const elStatus = document.getElementById('persistent-status')
  const elSearch = document.getElementById('search-box')
  const elSort = document.getElementById('sort-select')
  const btnMode = document.getElementById('btn-mode-toggle')
  const btnReset = document.getElementById('btn-reset')
  const btnApply = document.getElementById('btn-apply')
  const applyDialog = document.getElementById('apply-dialog')
  const dialogSummary = document.getElementById('dialog-summary-text')
  const dialogList = document.getElementById('dialog-preview-list')
  const dialogConfirmBtn = document.getElementById('dialog-confirm-btn')
  const toastEl = document.getElementById('toast-popover')
  const toastMsg = document.getElementById('toast-message')
  const liveAnnouncer = document.getElementById('live-announcer')

  // Fallback for browsers lacking dialog closedby="any"
  if (!('closedBy' in HTMLDialogElement.prototype)) {
    const outside = (e, dlg) => {
      const r = dlg.getBoundingClientRect()
      return e.clientX < r.left || e.clientX > r.right || e.clientY < r.top || e.clientY > r.bottom
    }
    let pressedOutside = false
    applyDialog.addEventListener('pointerdown', (e) => { pressedOutside = outside(e, applyDialog) })
    applyDialog.addEventListener('pointerup', (e) => {
      if (pressedOutside && outside(e, applyDialog)) applyDialog.close('')
    })
  }

  // Fallback polyfill detection for popover attribute if ever needed
  if (!Object.hasOwn(HTMLElement.prototype, 'popover')) {
    toastEl.hidden = true
  }

  function showNotice(msg, isError = false) {
    elStatus.textContent = msg
    if (applyDialog.open) return
    toastMsg.textContent = msg
    toastEl.classList.toggle('is-ok', !isError)
    toastEl.classList.toggle('is-err', isError)
    if (typeof toastEl.showPopover === 'function') {
      try { toastEl.showPopover() } catch { /* ignore */ }
    } else {
      toastEl.hidden = false
    }
    if (typeof window.ariaNotify === 'function') {
      try { window.ariaNotify(msg) } catch { /* ignore */ }
    } else {
      liveAnnouncer.textContent = msg
    }
  }

  function getWorkingItem(item) {
    const d = state.drafts.get(item.hash)
    return d ? { ...item, ...d } : item
  }

  function isItemDirty(item) {
    const orig = state.originals.get(item.hash)
    const cur = getWorkingItem(item)
    const trashed = state.markedTrash.has(item.hash)
    if (trashed) return true
    if (!orig) return false
    return cur.category !== orig.category || cur.mood !== orig.mood || cur.description !== orig.description
  }

  function collectChanges() {
    const updates = []
    const trash = []
    for (const item of state.items) {
      if (state.markedTrash.has(item.hash)) {
        trash.push(item.hash)
        continue
      }
      const orig = state.originals.get(item.hash)
      const cur = getWorkingItem(item)
      if (orig && (cur.category !== orig.category || cur.mood !== orig.mood || cur.description !== orig.description)) {
        updates.push({
          hash: item.hash,
          category: cur.category,
          mood: cur.mood,
          description: cur.description,
        })
      }
    }
    return { updates, trash }
  }

  function getFilteredItems() {
    const q = state.search.trim().toLowerCase()
    const list = state.items.filter((raw) => {
      const item = getWorkingItem(raw)
      const trashed = state.markedTrash.has(raw.hash)
      if (state.filter === 'self' && (trashed || item.category !== 'self')) return false
      if (state.filter === 'meme' && (trashed || item.category !== 'meme')) return false
      if (state.filter === 'suspect' && !raw.suspectNote) return false
      if (state.filter === 'dirty' && !isItemDirty(raw)) return false
      if (state.filter === 'trash' && !trashed) return false
      if (q) {
        const hay = (raw.shortHash + ' ' + item.mood + ' ' + item.description + ' ' + raw.suspectNote).toLowerCase()
        if (!hay.includes(q)) return false
      }
      return true
    })
    if (state.sort === 'sent') {
      list.sort((a, b) => b.sentCount - a.sentCount || b.addedAt - a.addedAt)
    } else if (state.sort === 'bytes') {
      list.sort((a, b) => b.bytes - a.bytes)
    } else {
      list.sort((a, b) => b.addedAt - a.addedAt)
    }
    return list
  }

  function updateHeader() {
    let selfN = 0
    let memeN = 0
    let dirtyN = 0
    let suspectN = 0
    for (const raw of state.items) {
      const cur = getWorkingItem(raw)
      if (!state.markedTrash.has(raw.hash)) {
        if (cur.category === 'self') selfN += 1
        else memeN += 1
      }
      if (isItemDirty(raw)) dirtyN += 1
      if (raw.suspectNote) suspectN += 1
    }
    const trashN = state.markedTrash.size
    elStats.innerHTML =
      '<span>在库 <strong>' + state.items.length + '</strong></span>' +
      '<span>本人 <strong>' + selfN + '</strong></span>' +
      '<span>他人 <strong>' + memeN + '</strong></span>' +
      '<span>待审 <strong>' + suspectN + '</strong></span>' +
      '<span class="stat-dirty">待改 <strong>' + Math.max(0, dirtyN - trashN) + '</strong></span>' +
      '<span class="stat-trash">待移回收站 <strong>' + trashN + '</strong></span>' +
      '<span>已回收 <strong>' + state.trashCount + '</strong></span>'

    const hasPending = dirtyN > 0
    btnReset.disabled = !hasPending || state.busy
    btnApply.disabled = !hasPending || state.busy
    btnApply.textContent = hasPending ? ('保存并应用 (' + dirtyN + ')') : '保存并应用'
    btnMode.textContent = state.mode === 'grid' ? '切到单张快筛' : '返回网格批量'

    document.querySelectorAll('.tab-btn[data-filter]').forEach((btn) => {
      btn.setAttribute('aria-pressed', btn.dataset.filter === state.filter ? 'true' : 'false')
    })
  }

  function setItemCategory(hash, cat) {
    const raw = state.items.find((x) => x.hash === hash)
    if (!raw) return
    if (cat === 'trash') {
      if (state.markedTrash.has(hash)) state.markedTrash.delete(hash)
      else state.markedTrash.add(hash)
    } else {
      state.markedTrash.delete(hash)
      const prev = state.drafts.get(hash) || { category: raw.category, mood: raw.mood, description: raw.description }
      state.drafts.set(hash, { ...prev, category: cat })
    }
    render()
  }

  function updateItemField(hash, field, value) {
    const raw = state.items.find((x) => x.hash === hash)
    if (!raw) return
    const prev = state.drafts.get(hash) || { category: raw.category, mood: raw.mood, description: raw.description }
    state.drafts.set(hash, { ...prev, [field]: value })
    updateHeader()
    const card = elMain.querySelector('[data-hash="' + hash + '"]')
    if (card) card.classList.toggle('is-dirty', isItemDirty(raw))
  }

  function formatKb(bytes) {
    if (!bytes) return '0KB'
    return bytes >= 1024 * 1024 ? (bytes / (1024 * 1024)).toFixed(1) + 'MB' : Math.round(bytes / 1024) + 'KB'
  }

  function escapeHtml(s) {
    return String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]))
  }

  function renderTrashView() {
    if (state.trashItems.length === 0) {
      elMain.innerHTML = '<div class="empty-state">回收站目录里还没有图片。</div>'
      return
    }
    const cards = state.trashItems.map((t) => {
      return '<article class="card">' +
        '<div class="thumb-wrap"><img src="/trash-img/' + encodeURIComponent(t.filename) + '" loading="lazy" decoding="async" alt="' + escapeHtml(t.filename) + '"></div>' +
        '<div class="meta-row"><span class="meta-hash">#' + escapeHtml(t.shortHash) + '</span><span>' + escapeHtml(t.ext) + ' · ' + formatKb(t.bytes) + '</span></div>' +
        '</article>'
    }).join('')
    elMain.innerHTML = '<section class="grid" aria-label="回收站图片只读浏览">' + cards + '</section>'
  }

  function renderGridView(items) {
    if (items.length === 0) {
      elMain.innerHTML = '<div class="empty-state">当前筛选条件下没有匹配的表情包。</div>'
      return
    }
    const html = items.map((raw, idx) => {
      const cur = getWorkingItem(raw)
      const trashed = state.markedTrash.has(raw.hash)
      const dirty = isItemDirty(raw)
      const cls = ['card']
      // Only defer rendering strictly below the initial fold (after first 15 cards)
      if (idx >= 15) cls.push('card-deferred')
      if (dirty) cls.push('is-dirty')
      if (trashed) cls.push('is-trash')

      const dimTxt = (raw.width && raw.height) ? (raw.width + '×' + raw.height) : '-'
      const cornerLabel = cur.category === 'self' ? '本人' : '他人'
      return '<article class="' + cls.join(' ') + '" data-hash="' + raw.hash + '">' +
        '<div class="thumb-wrap" data-zoom="' + raw.hash + '" title="点击切到单张检视">' +
          '<img src="/img/' + encodeURIComponent(raw.file) + '" loading="' + (idx < 10 ? 'eager' : 'lazy') + '" decoding="async" alt="' + escapeHtml(cur.description) + '">' +
          '<span class="badge-corner">' + cornerLabel + '</span>' +
          (trashed ? '<span class="badge-trash-tag">待移回收站</span>' : '') +
        '</div>' +
        '<div class="meta-row">' +
          '<span class="meta-hash">#' + escapeHtml(raw.shortHash) + ' · ' + escapeHtml(raw.ext) + '</span>' +
          '<span>' + dimTxt + ' · ' + formatKb(raw.bytes) + ' · 发' + raw.sentCount + '</span>' +
        '</div>' +
        (raw.suspectNote ? '<div class="suspect-banner">' + escapeHtml(raw.suspectNote) + '</div>' : '') +
        '<div class="field-row">' +
          '<input class="mood-input" type="text" data-field="mood" value="' + escapeHtml(cur.mood) + '" placeholder="情绪" aria-label="情绪标签">' +
          '<input class="desc-input" type="text" data-field="description" value="' + escapeHtml(cur.description) + '" placeholder="画面描述" aria-label="画面描述">' +
        '</div>' +
        '<div class="seg-group" role="group" aria-label="分类操作">' +
          '<button type="button" class="seg-btn" data-kind="self" aria-pressed="' + (!trashed && cur.category === 'self') + '">本人</button>' +
          '<button type="button" class="seg-btn" data-kind="meme" aria-pressed="' + (!trashed && cur.category === 'meme') + '">他人</button>' +
          '<button type="button" class="seg-btn" data-kind="trash" aria-pressed="' + trashed + '">回收站</button>' +
        '</div>' +
      '</article>'
    }).join('')
    elMain.innerHTML = '<section class="grid" aria-label="表情包网格列表">' + html + '</section>'
  }

  function renderSingleView(items) {
    if (items.length === 0) {
      elMain.innerHTML = '<div class="empty-state">当前筛选条件下没有可快筛的表情包。</div>'
      return
    }
    if (state.singleIndex >= items.length) state.singleIndex = items.length - 1
    if (state.singleIndex < 0) state.singleIndex = 0

    const raw = items[state.singleIndex]
    const cur = getWorkingItem(raw)
    const trashed = state.markedTrash.has(raw.hash)
    const dimTxt = (raw.width && raw.height) ? (raw.width + '×' + raw.height) : '-'

    elMain.innerHTML =
      '<section class="single-stage" data-hash="' + raw.hash + '">' +
        '<div class="single-head">' +
          '<span>第 <strong>' + (state.singleIndex + 1) + '</strong> / ' + items.length + ' 张 · <span class="meta-hash">#' + escapeHtml(raw.shortHash) + '</span></span>' +
          '<span>' + escapeHtml(raw.ext) + ' · ' + dimTxt + ' · ' + formatKb(raw.bytes) + ' · 发送 ' + raw.sentCount + ' 次</span>' +
        '</div>' +
        (raw.suspectNote ? '<div class="suspect-banner">' + escapeHtml(raw.suspectNote) + '</div>' : '') +
        '<div class="single-preview">' +
          '<img src="/img/' + encodeURIComponent(raw.file) + '" alt="' + escapeHtml(cur.description) + '">' +
        '</div>' +
        '<div class="single-fields">' +
          '<input class="mood-input" type="text" data-field="mood" value="' + escapeHtml(cur.mood) + '" placeholder="情绪" aria-label="情绪标签">' +
          '<input class="desc-input" type="text" data-field="description" value="' + escapeHtml(cur.description) + '" placeholder="画面描述" aria-label="画面描述">' +
        '</div>' +
        '<div class="single-actions">' +
          '<button type="button" class="seg-btn" data-kind="self" aria-pressed="' + (!trashed && cur.category === 'self') + '">1 本人 (self)</button>' +
          '<button type="button" class="seg-btn" data-kind="meme" aria-pressed="' + (!trashed && cur.category === 'meme') + '">2 他人 (meme)</button>' +
          '<button type="button" class="seg-btn" data-kind="trash" aria-pressed="' + trashed + '">3 移入回收站</button>' +
        '</div>' +
        '<div class="single-nav">' +
          '<button type="button" id="btn-prev" ' + (state.singleIndex <= 0 ? 'disabled' : '') + '>上一张 (←)</button>' +
          '<span class="kbd-hint">按 1 / 2 / 3 会自动标好并跳到下一张</span>' +
          '<button type="button" id="btn-next" ' + (state.singleIndex >= items.length - 1 ? 'disabled' : '') + '>下一张 (→)</button>' +
        '</div>' +
      '</section>'
  }

  function render() {
    updateHeader()
    if (state.filter === 'trashed') {
      renderTrashView()
      return
    }
    const items = getFilteredItems()
    if (state.mode === 'single') renderSingleView(items)
    else renderGridView(items)
  }

  async function loadData(preserveDrafts = false) {
    elStatus.textContent = '正在从磁盘加载表情包数据...'
    const [resMain, resTrash] = await Promise.all([
      fetch('/api/stickers'),
      fetch('/api/trash'),
    ])
    const data = await resMain.json()
    const trashData = await resTrash.json()
    state.items = data.stickers || []
    state.trashCount = data.trashCount || 0
    state.trashItems = trashData.items || []
    state.originals.clear()
    for (const item of state.items) {
      state.originals.set(item.hash, {
        category: item.category,
        mood: item.mood,
        description: item.description,
      })
    }
    if (!preserveDrafts) {
      state.drafts.clear()
      state.markedTrash.clear()
    }
    elStatus.textContent = '已就绪：在库 ' + state.items.length + ' 张，回收站 ' + state.trashCount + ' 张'
    render()
  }

  elMain.addEventListener('click', (e) => {
    const segBtn = e.target.closest('.seg-btn[data-kind]')
    if (segBtn) {
      const host = segBtn.closest('[data-hash]')
      if (!host) return
      const hash = host.dataset.hash
      setItemCategory(hash, segBtn.dataset.kind)
      if (state.mode === 'single') {
        const items = getFilteredItems()
        if (state.singleIndex < items.length - 1) {
          state.singleIndex += 1
          render()
        }
      }
      return
    }
    const zoomEl = e.target.closest('[data-zoom]')
    if (zoomEl) {
      const hash = zoomEl.dataset.zoom
      const items = getFilteredItems()
      const idx = items.findIndex((x) => x.hash === hash)
      if (idx >= 0) {
        state.mode = 'single'
        state.singleIndex = idx
        render()
      }
      return
    }
    if (e.target.id === 'btn-prev') {
      state.singleIndex = Math.max(0, state.singleIndex - 1)
      render()
    } else if (e.target.id === 'btn-next') {
      const items = getFilteredItems()
      state.singleIndex = Math.min(items.length - 1, state.singleIndex + 1)
      render()
    }
  })

  elMain.addEventListener('input', (e) => {
    const inp = e.target.closest('[data-field]')
    if (!inp) return
    const host = inp.closest('[data-hash]')
    if (!host) return
    updateItemField(host.dataset.hash, inp.dataset.field, inp.value)
  })

  document.querySelectorAll('.tab-btn[data-filter]').forEach((btn) => {
    btn.addEventListener('click', () => {
      state.filter = btn.dataset.filter
      state.singleIndex = 0
      render()
    })
  })

  elSearch.addEventListener('input', () => {
    state.search = elSearch.value
    state.singleIndex = 0
    render()
  })

  elSort.addEventListener('change', () => {
    state.sort = elSort.value
    state.singleIndex = 0
    render()
  })

  btnMode.addEventListener('click', () => {
    if (state.filter === 'trashed') state.filter = 'all'
    state.mode = state.mode === 'grid' ? 'single' : 'grid'
    render()
  })

  btnReset.addEventListener('click', () => {
    state.drafts.clear()
    state.markedTrash.clear()
    render()
    showNotice('已撤销所有未保存的修改。')
  })

  btnApply.addEventListener('click', () => {
    const { updates, trash } = collectChanges()
    if (updates.length === 0 && trash.length === 0) return

    dialogSummary.textContent =
      '即将把 ' + updates.length + ' 条分类/描述修改写入配置，并把 ' + trash.length + ' 张标记图片安全移入回收站目录（操作前会自动生成 .bak 备份）。'
    const previewLines = [
      ...trash.map((h) => {
        const it = state.items.find((x) => x.hash === h)
        return '[移入回收站] #' + h.slice(0, 6) + ' ' + (it ? it.description.slice(0, 36) : '')
      }),
      ...updates.map((u) => {
        const orig = state.originals.get(u.hash)
        return '[修改] #' + u.hash.slice(0, 6) + ' ' + (orig?.category || '') + ' -> ' + u.category + ' · ' + u.mood
      }),
    ]
    dialogList.innerHTML = previewLines.map((l) => '<div>' + escapeHtml(l) + '</div>').join('')
    dialogConfirmBtn.className = trash.length > 0 ? 'btn-danger' : 'btn-primary'
    applyDialog.showModal()
  })

  applyDialog.addEventListener('close', async () => {
    const val = applyDialog.returnValue
    applyDialog.returnValue = ''
    if (val !== 'confirm') return

    const changes = collectChanges()
    state.busy = true
    updateHeader()
    elStatus.textContent = '正在保存修改并安全迁移文件...'
    try {
      const res = await fetch('/api/apply', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(changes),
      })
      const data = await res.json()
      if (!res.ok || !data.ok) {
        throw new Error(data.error || '保存失败')
      }
      await loadData(false)
      showNotice(
        '已保存：修改 ' + data.updatedCount + ' 张，移入回收站 ' + data.trashedCount +
        ' 张；当前在库 ' + data.totalRemaining + ' 张（本人 ' + data.selfCount + ' / 他人 ' + data.memeCount + '）。'
      )
    } catch (err) {
      showNotice('保存失败：' + (err?.message || err), true)
    } finally {
      state.busy = false
      updateHeader()
    }
  })

  document.addEventListener('keydown', (e) => {
    if (applyDialog.open) return
    if (state.mode !== 'single' || state.filter === 'trashed') return
    const tag = document.activeElement?.tagName
    if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return
    const items = getFilteredItems()
    if (!items.length) return
    const raw = items[state.singleIndex]
    if (!raw) return

    if (e.key === '1') {
      e.preventDefault()
      setItemCategory(raw.hash, 'self')
      if (state.singleIndex < items.length - 1) state.singleIndex += 1
      render()
    } else if (e.key === '2') {
      e.preventDefault()
      setItemCategory(raw.hash, 'meme')
      if (state.singleIndex < items.length - 1) state.singleIndex += 1
      render()
    } else if (e.key === '3') {
      e.preventDefault()
      setItemCategory(raw.hash, 'trash')
      if (state.singleIndex < items.length - 1) state.singleIndex += 1
      render()
    } else if (e.key === 'ArrowLeft') {
      e.preventDefault()
      state.singleIndex = Math.max(0, state.singleIndex - 1)
      render()
    } else if (e.key === 'ArrowRight') {
      e.preventDefault()
      state.singleIndex = Math.min(items.length - 1, state.singleIndex + 1)
      render()
    }
  })

  loadData(false).catch((err) => {
    showNotice('加载数据失败：' + (err?.message || err), true)
  })
})()
</script>
</body>
</html>`

const server = createServer(async (req, res) => {
  try {
    const url = new URL(req.url || '/', `http://${req.headers.host || '127.0.0.1'}`)
    const path = url.pathname

    if (req.method === 'GET' && path === '/') {
      res.writeHead(200, {
        'Content-Type': 'text/html; charset=utf-8',
        'Cache-Control': 'no-store',
      })
      res.end(HTML_PAGE)
      return
    }

    if (req.method === 'GET' && path === '/api/stickers') {
      sendJson(res, 200, buildStickersPayload())
      return
    }

    if (req.method === 'GET' && path === '/api/trash') {
      const items = listTrashFiles()
      sendJson(res, 200, { ok: true, count: items.length, items })
      return
    }

    if (req.method === 'GET' && path.startsWith('/img/')) {
      serveImageFile(res, STICKERS_IMG_DIR, path.slice(5))
      return
    }

    if (req.method === 'GET' && path.startsWith('/trash-img/')) {
      serveImageFile(res, TRASH_IMG_DIR, path.slice(11))
      return
    }

    if (req.method === 'POST' && path === '/api/apply') {
      const rawBody = await readBody(req)
      let payload
      try {
        payload = JSON.parse(rawBody || '{}')
      } catch {
        sendJson(res, 400, { ok: false, error: '请求 JSON 格式无效' })
        return
      }
      const updates = Array.isArray(payload.updates) ? payload.updates : []
      const trash = Array.isArray(payload.trash) ? payload.trash : []

      const summary = await updateStickerStore(STICKERS_JSON_PATH, (store, afterSave) => {
        let backupFile = ''
        if (existsSync(STICKERS_JSON_PATH)) {
          backupFile = `${STICKERS_FILE}.bak-triage-${backupStamp()}`
          copyFileSync(STICKERS_JSON_PATH, join(DSH_HOME, backupFile))
        }
        let updatedCount = 0
        for (const u of updates) {
          const hash = String(u?.hash ?? '').toLowerCase()
          if (!store.stickers[hash]) continue
          upsertSticker(store, { hash, category: normalizeCategory(u.category, 'meme'),
            mood: String(u.mood ?? '').trim(), description: String(u.description ?? '').trim() })
          updatedCount++
        }
        let trashedCount = 0
        for (const h of trash) {
          const entry = removeSticker(store, String(h))?.removed
          if (!entry) continue
          afterSave(() => removeSticker({ stickers: { [entry.hash]: entry } }, entry.hash, { baseDir: DSH_HOME, trashDir: STICKERS_TRASH_DIR }))
          trashedCount++
        }
        const rest = Object.values(store.stickers)
        const selfCount = rest.filter((e) => normalizeCategory(e.category, 'meme') === 'self').length
        return { ok: true, updatedCount, trashedCount, totalRemaining: rest.length, selfCount, memeCount: rest.length - selfCount, backupFile }
      })
      sendJson(res, 200, summary)
      return
    }

    res.writeHead(404)
    res.end('Not found')
  } catch (err) {
    sendJson(res, 500, { ok: false, error: err?.message ?? String(err) })
  }
})

server.listen(PORT, HOST, () => {
  console.log(`Sticker triage server listening on http://${HOST}:${PORT} (DSH_HOME=${DSH_HOME})`)
})

