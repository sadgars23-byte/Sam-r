"use strict";

const http = require("http");
const crypto = require("crypto");
const fs = require("fs");
const path = require("path");

const PORT = Number(process.env.PORT || 8787);
const HOST = process.env.HOST || "0.0.0.0";
const RELAY_TOKEN = process.env.RELAY_TOKEN || "";
const MAX_BODY_BYTES = 32 * 1024 * 1024;
const ROOM_IDLE_TTL_MS = 2 * 60 * 60 * 1000;

const CORS_HEADERS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type, X-Auth-Token",
  "Access-Control-Max-Age": "86400",
};

const INDEX_PATH = path.join(__dirname, "index.html");
const CONFIG_PATH = path.join(__dirname, "config.js");

function normalizeDeviceId(raw) {
  return String(raw || "").toUpperCase().replace(/[^A-Z0-9]/g, "");
}

function nowTimeStr() {
  return new Date().toISOString().slice(11, 19);
}

function sendJson(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    ...CORS_HEADERS,
    "Content-Type": "application/json",
    "Content-Length": Buffer.byteLength(body, "utf8"),
    "Cache-Control": "no-store",
  });
  res.end(body);
}

function sendText(res, status, contentType, body) {
  res.writeHead(status, {
    ...CORS_HEADERS,
    "Content-Type": contentType,
    "Content-Length": Buffer.byteLength(body, "utf8"),
    "Cache-Control": "no-store",
  });
  res.end(body);
}

function readJsonBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let total = 0;
    req.on("data", (chunk) => {
      total += chunk.length;
      if (total > MAX_BODY_BYTES) {
        reject(new Error("body too large"));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => {
      try {
        const raw = Buffer.concat(chunks).toString("utf8");
        resolve(raw ? JSON.parse(raw) : {});
      } catch {
        reject(new Error("invalid json"));
      }
    });
    req.on("error", reject);
  });
}

const rooms = new Map();

function getRoom(devId) {
  let r = rooms.get(devId);
  if (!r) {
    r = {
      epoch: crypto.randomBytes(4).toString("hex"),
      paired: false,
      lastClientMs: 0,
      lastActivityMs: Date.now(),
      nextSubId: 0,
      nextMsgId: 0,
      nextEvtId: 0,
      minMsgId: 0,
      submissions: [],
      messages: [],
      events: [],
      waiters: new Set(),
    };
    rooms.set(devId, r);
  } else {
    r.lastActivityMs = Date.now();
  }
  return r;
}

setInterval(() => {
  const cutoff = Date.now() - ROOM_IDLE_TTL_MS;
  for (const [id, r] of rooms.entries()) {
    if (r.waiters.size === 0 && r.lastActivityMs < cutoff) {
      rooms.delete(id);
    }
  }
}, 5 * 60 * 1000).unref();

function isClientOnline(room) {
  return room.lastClientMs > 0 && Date.now() - room.lastClientMs <= 35000;
}

function notifyRoom(room) {
  for (const w of [...room.waiters]) {
    w.wake();
  }
}

function waitForRoomChange(req, room, checkFn, timeoutMs = 20000) {
  if (checkFn()) return Promise.resolve();
  return new Promise((resolve) => {
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      room.waiters.delete(entry);
      req.removeListener("close", finish);
      resolve();
    };
    const entry = {
      wake: () => {
        if (checkFn() || req.destroyed) finish();
      },
    };
    const timer = setTimeout(finish, timeoutMs);
    room.waiters.add(entry);
    req.on("close", finish);
  });
}

const server = http.createServer(async (req, res) => {
  if (req.method === "OPTIONS") {
    res.writeHead(204, CORS_HEADERS);
    return res.end();
  }

  const url = new URL(req.url, `http://${req.headers.host || "localhost"}`);
  const reqPath = url.pathname;

  if (req.method === "GET" && reqPath === "/health") {
    return sendJson(res, 200, { ok: true, service: "screen-relay-render" });
  }

  if (req.method === "GET" && (reqPath === "/" || reqPath === "/index.html")) {
    try {
      const html = fs.readFileSync(INDEX_PATH, "utf8");
      return sendText(res, 200, "text/html; charset=utf-8", html);
    } catch {
      return sendJson(res, 200, { ok: true, service: "screen-relay-render" });
    }
  }

  if (req.method === "GET" && reqPath === "/config.js") {
    try {
      const js = fs.readFileSync(CONFIG_PATH, "utf8");
      return sendText(res, 200, "application/javascript; charset=utf-8", js);
    } catch {
      return sendText(res, 200, "application/javascript; charset=utf-8", "window.RELAY_CONFIG = { backendUrl: '' };");
    }
  }

  if (RELAY_TOKEN && (req.headers["x-auth-token"] || "") !== RELAY_TOKEN) {
    return sendJson(res, 401, { error: "unauthorized" });
  }

  const queryDev = normalizeDeviceId(url.searchParams.get("device_id") || "");

  if (req.method === "POST" && reqPath === "/api/connect") {
    let body;
    try { body = await readJsonBody(req); } catch { return sendJson(res, 400, { error: "invalid json" }); }
    const devId = normalizeDeviceId(body.device_id || queryDev);
    if (!devId) return sendJson(res, 400, { error: "missing device_id" });

    const room = getRoom(devId);
    room.paired = true;
    room.minMsgId = room.nextMsgId;
    if (body.reset === true) {
      room.submissions = [];
      room.events = [];
    }
    notifyRoom(room);
    return sendJson(res, 200, {
      ok: true,
      paired: true,
      epoch: room.epoch,
      client_online: isClientOnline(room),
      next_sub_id: room.nextSubId,
      next_evt_id: room.nextEvtId,
      next_msg_id: room.nextMsgId,
    });
  }

  if (req.method === "POST" && reqPath === "/api/submit") {
    let body;
    try { body = await readJsonBody(req); } catch { return sendJson(res, 400, { error: "invalid json" }); }
    const devId = normalizeDeviceId(body.device_id || queryDev);
    if (!devId) return sendJson(res, 400, { error: "missing device_id" });

    const qText = typeof body.question_text === "string"
      ? body.question_text.trim()
      : (typeof body.text === "string" ? body.text.trim() : "");
    const images = Array.isArray(body.images)
      ? body.images.filter((x) => typeof x === "string" && x.length > 0)
      : [];
    if (!qText && images.length === 0) {
      return sendJson(res, 400, { error: "missing question_text or images" });
    }

    const room = getRoom(devId);
    const mode = typeof body.mode === "string" && body.mode ? body.mode : "universal";
    const timeStr = typeof body.time_str === "string" && body.time_str ? body.time_str : nowTimeStr();
    const subId = ++room.nextSubId;
    const evtId = ++room.nextEvtId;
    room.lastClientMs = Date.now();

    room.submissions.push({
      id: subId,
      device_id: devId,
      mode,
      time_str: timeStr,
      question_text: qText,
      images,
    });
    if (room.submissions.length > 15) room.submissions.shift();

    room.events.push({
      id: evtId,
      kind: qText ? "client_question" : "submission",
      mode,
      ref_sub_id: subId,
      time_str: timeStr,
      text: qText || `Captured ${images.length} frame(s) [${mode.toUpperCase()}].`,
    });
    if (room.events.length > 150) room.events.shift();

    notifyRoom(room);
    return sendJson(res, 200, { ok: true, id: subId });
  }

  if (req.method === "POST" && reqPath === "/api/reply") {
    let body;
    try { body = await readJsonBody(req); } catch { return sendJson(res, 400, { error: "invalid json" }); }
    const devId = normalizeDeviceId(body.device_id || queryDev);
    if (!devId) return sendJson(res, 400, { error: "missing device_id" });
    if (typeof body.text !== "string" || !body.text.trim()) {
      return sendJson(res, 400, { error: "empty text" });
    }

    const room = getRoom(devId);
    const timeStr = typeof body.time_str === "string" && body.time_str ? body.time_str : nowTimeStr();
    const evtId = ++room.nextEvtId;
    room.lastClientMs = Date.now();

    room.events.push({
      id: evtId,
      kind: "client_reply",
      mode: "",
      ref_sub_id: 0,
      time_str: timeStr,
      text: body.text,
    });
    if (room.events.length > 150) room.events.shift();

    notifyRoom(room);
    return sendJson(res, 200, { ok: true });
  }

  if (req.method === "POST" && reqPath === "/api/server/send") {
    let body;
    try { body = await readJsonBody(req); } catch { return sendJson(res, 400, { error: "invalid json" }); }
    const devId = normalizeDeviceId(body.device_id || queryDev);
    if (!devId) return sendJson(res, 400, { error: "missing device_id" });
    if (typeof body.text !== "string" || !body.text.trim()) {
      return sendJson(res, 400, { error: "empty text" });
    }

    const room = getRoom(devId);
    room.paired = true;
    const kind = body.kind === "question" ? "question" : "answer";
    const timeStr = typeof body.time_str === "string" && body.time_str ? body.time_str : nowTimeStr();
    const msgId = ++room.nextMsgId;
    const evtId = ++room.nextEvtId;

    room.messages.push({ id: msgId, kind, text: body.text });
    if (room.messages.length > 100) room.messages.shift();

    room.events.push({
      id: evtId,
      kind: kind === "question" ? "server_question" : "server_answer",
      mode: "",
      ref_sub_id: 0,
      time_str: timeStr,
      text: body.text,
    });
    if (room.events.length > 150) room.events.shift();

    notifyRoom(room);
    return sendJson(res, 200, { ok: true, msg_id: msgId, evt_id: evtId });
  }

  if (req.method === "POST" && reqPath === "/api/server/clear") {
    let body = {};
    try { body = await readJsonBody(req); } catch { body = {}; }
    const devId = normalizeDeviceId(body.device_id || queryDev);
    if (!devId) return sendJson(res, 400, { error: "missing device_id" });

    const room = getRoom(devId);
    room.submissions = [];
    room.events = [];
    notifyRoom(room);
    return sendJson(res, 200, { ok: true });
  }

  if (req.method === "GET" && reqPath === "/api/poll") {
    if (!queryDev) return sendJson(res, 400, { error: "missing device_id" });
    const room = getRoom(queryDev);
    const reqEpoch = url.searchParams.get("epoch") || "";
    let after = Number(url.searchParams.get("after") || "0");
    if (!Number.isFinite(after) || after < 0) after = 0;
    if (reqEpoch && reqEpoch !== room.epoch) after = 0;

    const effectiveAfter = Math.max(after, room.minMsgId);
    const sawPairedParam = url.searchParams.get("paired");
    const sawPaired = sawPairedParam === "1" ? true : sawPairedParam === "0" ? false : null;

    const wasOnline = isClientOnline(room);
    room.lastClientMs = Date.now();
    if (!wasOnline) notifyRoom(room);

    await waitForRoomChange(req, room, () => {
      if (sawPaired !== null && room.paired !== sawPaired) return true;
      if (reqEpoch && reqEpoch !== room.epoch) return true;
      return room.nextMsgId > effectiveAfter;
    }, 20000);
    room.lastClientMs = Date.now();

    const msgs = room.paired ? room.messages.filter((m) => m.id > effectiveAfter) : [];
    return sendJson(res, 200, { paired: room.paired, epoch: room.epoch, messages: msgs });
  }

  if (req.method === "GET" && reqPath === "/api/server/updates") {
    if (!queryDev) return sendJson(res, 400, { error: "missing device_id" });
    const room = getRoom(queryDev);
    let afterSub = Number(url.searchParams.get("after_sub") || "0");
    let afterEvt = Number(url.searchParams.get("after_evt") || "0");
    if (!Number.isFinite(afterSub) || afterSub < 0) afterSub = 0;
    if (!Number.isFinite(afterEvt) || afterEvt < 0) afterEvt = 0;

    const sawOnlineParam = url.searchParams.get("client_online");
    const sawOnline = sawOnlineParam === "1" ? true : sawOnlineParam === "0" ? false : null;

    await waitForRoomChange(req, room, () => {
      if (sawOnline !== null && isClientOnline(room) !== sawOnline) return true;
      return room.nextSubId > afterSub || room.nextEvtId > afterEvt;
    }, 20000);

    const ageSec = room.lastClientMs > 0 ? Math.max(0, Math.floor((Date.now() - room.lastClientMs) / 1000)) : -1;
    return sendJson(res, 200, {
      paired: room.paired,
      epoch: room.epoch,
      client_online: isClientOnline(room),
      client_ever_seen: room.lastClientMs > 0,
      last_client_age_sec: ageSec,
      submissions: room.submissions.filter((s) => s.id > afterSub),
      events: room.events.filter((e) => e.id > afterEvt),
    });
  }

  return sendJson(res, 404, { error: "not found" });
});

server.listen(PORT, HOST, () => {
  console.log(`Render relay server listening on http://${HOST}:${PORT}`);
});
