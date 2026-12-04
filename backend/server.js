// ─── Tracker Backend ──────────────────────────────────────────────────────────
const express      = require("express");
const { WebSocketServer } = require("ws");
const { createServer }    = require("http");
const crypto       = require("crypto");
const path         = require("path");

const app    = express();
const server = createServer(app);
const wss    = new WebSocketServer({ server });

// Serve admin panel
app.use(express.static(path.join(__dirname, "../admin")));

// ── Storage ───────────────────────────────────────────────────────────────────
// trackers: userId → { ws, meta: { ip, ua, joined }, visits: [{ url, title, ts }] }
const trackers = new Map();
const admins   = new Set();

function uid() {
  return "tr_" + crypto.randomBytes(5).toString("hex");
}

function getIP(req) {
  return (req.headers["x-forwarded-for"] || req.socket?.remoteAddress || "0.0.0.0")
    .split(",")[0].trim();
}

// ── Helpers ───────────────────────────────────────────────────────────────────
function trackerSummary(id, t) {
  const last = t.visits[t.visits.length - 1] || null;
  return {
    id,
    ip:         t.meta.ip,
    ua:         t.meta.ua,
    joined:     t.meta.joined,
    online:     t.ws.readyState === 1,
    lastUrl:    last?.url   || null,
    lastTitle:  last?.title || null,
    lastTs:     last?.ts    || null,
    visitCount: t.visits.length,
  };
}

function broadcastTrackers() {
  const list = [...trackers.entries()].map(([id, t]) => trackerSummary(id, t));
  const payload = JSON.stringify({ type: "tracker_list", trackers: list });
  for (const a of admins) {
    if (a.readyState === 1) a.send(payload);
  }
}

function sendToAdmins(payload) {
  const str = typeof payload === "string" ? payload : JSON.stringify(payload);
  for (const a of admins) {
    if (a.readyState === 1) a.send(str);
  }
}

// ── WebSocket handler ─────────────────────────────────────────────────────────
wss.on("connection", (ws, req) => {
  const qs   = new URLSearchParams(req.url?.split("?")[1] || "");
  const role = qs.get("role");
  const ip   = getIP(req);

  // ── Admin connection ───────────────────────────────────────────────────────
  if (role === "admin") {
    admins.add(ws);

    // Send current tracker list immediately
    const list = [...trackers.entries()].map(([id, t]) => trackerSummary(id, t));
    ws.send(JSON.stringify({ type: "tracker_list", trackers: list }));

    ws.on("message", (raw) => {
      try {
        const d = JSON.parse(raw);

        // Start / stop screen stream
        if (d.type === "start_screen" || d.type === "stop_screen") {
          const t = trackers.get(d.targetId);
          if (t && t.ws.readyState === 1) {
            t.ws.send(JSON.stringify({ type: d.type }));
            // Remember which admin is watching this tracker
            if (d.type === "start_screen") t.watchingAdmin = ws;
            else t.watchingAdmin = null;
          }
        }

        // Show or hide banner on a specific tracker
        if (d.type === "show_banner" || d.type === "hide_banner") {
          const t = trackers.get(d.targetId);
          if (!t) {
            ws.send(JSON.stringify({ type: "error", msg: "tracker_not_found", targetId: d.targetId }));
            return;
          }
          if (t.ws.readyState !== 1) {
            ws.send(JSON.stringify({ type: "error", msg: "tracker_offline", targetId: d.targetId }));
            return;
          }
          t.ws.send(JSON.stringify(d));
        }

        // Send screenshot gallery to admin
        if (d.type === "get_screenshots") {
          const t = trackers.get(d.targetId);
          if (t) {
            // Send last N screenshots (default 30, to avoid huge payloads)
            const limit = Math.min(d.limit || 30, 120);
            const shots = t.screenshots.slice(-limit);
            ws.send(JSON.stringify({
              type:      "screenshot_history",
              targetId:  d.targetId,
              screenshots: shots,
            }));
          }
          return;
        }

        // Send a single screenshot (full frame) by index
        if (d.type === "get_screenshot_frame") {
          const t = trackers.get(d.targetId);
          if (t) {
            const shot = t.screenshots[d.index];
            if (shot) {
              ws.send(JSON.stringify({
                type:     "screenshot_frame",
                targetId: d.targetId,
                index:    d.index,
                shot,
              }));
            }
          }
          return;
        }

        // Load full visit history for a tracker
        if (d.type === "get_history") {
          const t = trackers.get(d.targetId);
          if (t) {
            ws.send(JSON.stringify({
              type:     "visit_history",
              targetId: d.targetId,
              visits:   t.visits,
            }));
          }
        }

      } catch { /* malformed */ }
    });

    ws.on("close", () => admins.delete(ws));
    return;
  }

  // ── Tracker connection ─────────────────────────────────────────────────────
  if (role === "tracker") {
    let trackerUid = qs.get("userId") || "";
    const existing = trackers.get(trackerUid);

    // Reuse existing record if userId is known, else mint a new one
    if (!existing) trackerUid = uid();

    trackers.set(trackerUid, {
      ws,
      meta: {
        ip,
        ua:     req.headers["user-agent"] || "",
        joined: existing?.meta.joined || Date.now(),
      },
      visits:      existing?.visits      || [],
      screenshots: existing?.screenshots || [],
    });

    ws.send(JSON.stringify({ type: "init", userId: trackerUid }));
    broadcastTrackers();

    ws.on("message", (raw) => {
      try {
        const d = JSON.parse(raw);

        if (d.type === "auto_screenshot") {
          const t = trackers.get(trackerUid);
          if (!t) return;

          // Store screenshot (rolling cap: last 120 = 2 hours of history)
          const shot = { frame: d.frame, url: d.url, title: d.title, ts: d.ts || Date.now() };
          t.screenshots.push(shot);
          if (t.screenshots.length > 120) t.screenshots.shift();

          // Notify all admins a new screenshot arrived (send thumbnail metadata, not full frame)
          sendToAdmins({
            type:      "screenshot_new",
            trackerId: trackerUid,
            ts:        shot.ts,
            url:       shot.url,
            title:     shot.title,
          });
          return;
        }

        if (d.type === "page_visit") {
          const t = trackers.get(trackerUid);
          if (!t) return;

          const visit = { url: d.url, title: d.title || "", ts: d.ts || Date.now() };
          t.visits.push(visit);
          if (t.visits.length > 2000) t.visits.shift(); // rolling cap

          // Broadcast updated list + live event
          broadcastTrackers();
          sendToAdmins({ type: "live_visit", trackerId: trackerUid, visit });
        }

      } catch { /* malformed */ }
    });

    ws.on("close", () => {
      // Keep the entry so history survives — just update online status
      broadcastTrackers();
    });

    ws.on("error", () => {});
    return;
  }

  // Unknown role — close immediately
  ws.close();
});

// ── Start ─────────────────────────────────────────────────────────────────────
const PORT = process.env.PORT || 3001;
server.listen(PORT, () => {
  console.log(`Tracker server running on :${PORT}`);
});
