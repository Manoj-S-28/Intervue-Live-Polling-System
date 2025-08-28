import express from "express";
import http from "http";
import cors from "cors";
import { Server } from "socket.io";
import dotenv from "dotenv";
dotenv.config();

import { connectMongo, isMongoReady } from "./db.js";
import { Poll } from "./models/Poll.js";

//  Config 
const PORT = Number(process.env.PORT || 3001);
const CORS_ORIGINS = (process.env.CORS_ORIGINS || "http://localhost:5173,http://localhost:3000")

  .split(",")
  .map(s => s.trim());

//  App 
const app = express();
app.use(cors({ origin: CORS_ORIGINS, credentials: true }));
app.get("/", (_req, res) => res.send("Poll server running"));
app.get("/api/history", async (req, res) => {
  const limit = Math.min(parseInt(req.query.limit || "50", 10), 200);
  if (isMongoReady()) {
    const items = await Poll.find({ status: "closed" })
      .sort({ endedAt: -1, createdAt: -1 })
      .limit(limit)
      .lean();
    return res.json({ items });
  }
  return res.json({ items: lastClosed ? [lastClosed] : [] });
});

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: CORS_ORIGINS, credentials: true },
  transports: ["websocket", "polling"]
});

//  In-memory state 
let currentPoll = null;   // { id, question, options[], startedAt, timeLimit, status, _dbId? }
let lastClosed = null;    // last closed poll object (for quick fallback)
const roster = new Map(); // socketId -> { id, name, role }
let pollTimer = null;

const getRoster = () => Array.from(roster.values()).map(({ id, name, role }) => ({ id, name, role }));
const broadcastRoster = () => io.emit("roster", getRoster());

function assignUniqueName(name) {
  if (!name || !name.trim()) name = "User";
  const existing = new Set(getRoster().map(x => x.name));
  if (!existing.has(name)) return name;
  let n = 2;
  while (existing.has(`${name} (${n})`)) n++;
  return `${name} (${n})`;
}

function snapshot() {
  return { roster: getRoster(), poll: currentPoll, closed: lastClosed };
}

async function closeCurrentPoll(reason = "timeup") {
  if (!currentPoll) return;
  if (pollTimer) { clearTimeout(pollTimer); pollTimer = null; }

  const endedAt = Date.now();
  currentPoll.status = "closed";
  lastClosed = { ...currentPoll, endedAt };


  // // Persist
  // if (currentPoll._dbId && isMongoReady()) {
  //   await Poll.updateOne({ _id: currentPoll._dbId }, { $set: { status: "closed", endedAt } });
  //   lastClosed = await Poll.findById(currentPoll._dbId).lean();
  // } else {
  //   lastClosed = { ...currentPoll, endedAt };
  // }

  // 👉 Persist closed poll only (History)
  if (isMongoReady()) {
    try {
      await Poll.create({
        question: lastClosed.question,
        options: lastClosed.options,
        startedAt: lastClosed.startedAt,
        endedAt,
        timeLimit: lastClosed.timeLimit,
        status: "closed"
      });
    } catch (e) {
      console.error("[history] save failed:", e.message);
    }
  }

  const payload = lastClosed;
  currentPoll = null;
  io.emit("poll_closed", payload);
}

//  Socket.io 
io.on("connection", (socket) => {
  // Identify (ACK with snapshot + roster add)
  socket.on("identify", async ({ role, name } = {}, ack) => {
    const unique = assignUniqueName(name || (role === "teacher" ? "Teacher" : "Student"));
    socket.data.role = role || "student";
    socket.data.name = unique;

    roster.set(socket.id, { id: socket.id, name: unique, role: socket.data.role });
    if (name !== unique) socket.emit("name_assigned", { name: unique });

    // Snapshot incl. recent history from DB
    let history = [];
    if (isMongoReady()) {
      history = await Poll.find({ status: "closed" })
        .sort({ endedAt: -1, createdAt: -1 })
        .limit(25)
        .lean();
    }
    const snap = { ...snapshot(), history };

    if (typeof ack === "function") ack(snap);
    broadcastRoster();
  });

  // Roster/state fetch aliases
  const sendRoster = () => socket.emit("roster", getRoster());
  socket.on("roster:request", sendRoster);
  socket.on("get_roster",     sendRoster);
  socket.on("room:roster",    sendRoster);
  socket.on("roster:get",     sendRoster);
  socket.on("state:request",  () => socket.emit("state:full", snapshot()));

  // Chat
  socket.on("chat:message", (m = {}) => {
    io.emit("chat:message", { from: m.from || socket.data.name || "Anon", text: m.text || "" });
  });

  // Teacher starts a poll
  socket.on("teacher:start_question", async ({ question, options, timeLimit } = {}) => {
    if ((socket.data.role || "") !== "teacher") {
      socket.emit("error_msg", "Only teacher can start a question.");
      return;
    }
    const cleanOpts = (options || [])
      .map((o, i) => ({
        id: String(i + 1),
        text: typeof o === "string" ? o : o?.text,
        votes: Number(o?.votes || 0),
        isCorrect: !!o?.isCorrect
      }))
      .filter(o => o.text && o.text.trim());

    if (!question || !cleanOpts.length) {
      socket.emit("error_msg", "Question and at least one option required.");
      return;
    }

    // Close existing poll (if any)
    if (currentPoll) await closeCurrentPoll("superseded");

    currentPoll = {
      id: `${Date.now()}`,
      question: question.trim(),
      options: cleanOpts,
      startedAt: Date.now(),
      timeLimit: Number(timeLimit) || 60,
      status: "running"
    };

    // Persist running poll
    if (isMongoReady()) {
      const created = await Poll.create({
        question: currentPoll.question,
        options: currentPoll.options,
        startedAt: currentPoll.startedAt,
        timeLimit: currentPoll.timeLimit,
        status: "running"
      });
      currentPoll._dbId = created._id.toString();
    }

    io.emit("question_started", currentPoll);

    if (pollTimer) clearTimeout(pollTimer);
    pollTimer = setTimeout(() => closeCurrentPoll("timeup"), currentPoll.timeLimit * 1000);
  });

  // Student answers
  socket.on("student:answer", async ({ pollId, optionId } = {}) => {
    if (!currentPoll || (pollId && pollId !== currentPoll.id)) return;
    const opt = currentPoll.options.find((o) => String(o.id) === String(optionId));
    if (!opt) return;

    // In-memory & DB
    opt.votes = (opt.votes || 0) + 1;
    if (currentPoll._dbId && isMongoReady()) {
      await Poll.updateOne(
        { _id: currentPoll._dbId, "options.id": String(optionId) },
        { $inc: { "options.$.votes": 1 } }
      );
    }
    io.emit("poll_updated", currentPoll);
  });

  // Teacher closes early
  socket.on("teacher:close_question", async () => {
    if ((socket.data.role || "") !== "teacher") return;
    (async () => { await closeCurrentPoll("manual"); })();
  });

  // Kick by name
  socket.on("teacher:remove_student", ({ name } = {}) => {
    if ((socket.data.role || "") !== "teacher") return;
    for (const [sid, u] of roster) {
      if (u.name === name) {
        io.to(sid).emit("kick");
        io.sockets.sockets.get(sid)?.disconnect(true);
        break;
      }
    }
  });

  // Disconnect cleanup
  socket.on("disconnect", () => {
    roster.delete(socket.id);
    broadcastRoster();
  });
});

//  History API (frontend uses when opening "View Poll history") 
app.get("/api/history", async (req, res) => {
  const limit = Math.min(parseInt(req.query.limit || "50", 10), 200);
  if (isMongoReady()) {
    const items = await Poll.find({ status: "closed" })
      .sort({ endedAt: -1, createdAt: -1 })
      .limit(limit)
      .lean();
    return res.json({ items });
  }
  // Fallback if Mongo not configured
  return res.json({ items: lastClosed ? [lastClosed] : [] });
});

//  Running event listener on server
(async () => {
  const didConnect = await connectMongo(process.env.MONGO_URI, process.env.MONGO_DB || "intervue_polls");
  console.log(didConnect ? "Mongo connected" : "Mongo not configured (running in-memory only)");

  server.listen(PORT, () => {
    console.log(`Server listening on http://localhost:${PORT}`);
  });
})();