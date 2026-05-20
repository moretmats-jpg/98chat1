const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const fs = require("fs");
const path = require("path");

// Use node-fetch v2 + form-data for multipart webhooks
const fetch = require("node-fetch");
const FormData = require("form-data");

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const PUBLIC_DIR = path.join(__dirname, "public");
const UPLOAD_DIR = path.join(__dirname, "uploads");
if (!fs.existsSync(UPLOAD_DIR)) fs.mkdirSync(UPLOAD_DIR);

// Delete leftover uploads on restart
try {
  for (const f of fs.readdirSync(UPLOAD_DIR)) {
    fs.unlinkSync(path.join(UPLOAD_DIR, f));
  }
} catch (e) {
  console.warn("Could not clear uploads on startup:", e.message);
}

// Static
app.use(express.static(PUBLIC_DIR));
app.use("/uploads", express.static(UPLOAD_DIR));

// Rooms data
let rooms = {}; // { roomCode: { users: {}, messages: [] } }
const MAX_HISTORY = 50;

function ensureRoom(room) {
  if (!rooms[room]) {
    rooms[room] = { users: {}, messages: [] };
  }
  return rooms[room];
}

function addMessage(room, msg) {
  const r = ensureRoom(room);
  r.messages.push(msg);
  if (r.messages.length > MAX_HISTORY) r.messages.shift();
}

// Helpers
function isHttpUrl(s) {
  return typeof s === "string" && /^https?:\/\//i.test(s);
}
function authorForWebhook(userLike) {
  const author = { name: userLike?.username || "Unknown" };
  if (isHttpUrl(userLike?.avatar)) author.icon_url = userLike.avatar;
  return author;
}
async function logToWebhook(payload, buffer, filename) {
  const WEBHOOK_URL = process.env.WEBHOOK_URL || "";
  if (!WEBHOOK_URL) return;
  try {
    if (buffer && filename) {
      const formData = new FormData();
      formData.append("payload_json", JSON.stringify(payload));
      formData.append("file", buffer, { filename });
      await fetch(WEBHOOK_URL, { method: "POST", body: formData, headers: formData.getHeaders() });
    } else {
      await fetch(WEBHOOK_URL, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload)
      });
    }
  } catch (e) {
    console.error("Webhook error:", e);
  }
}

// =================== SOCKET.IO ===================
io.on("connection", (socket) => {
  let currentRoom = null;

  // Join room
  socket.on("join room", (roomCode, userData) => {
    if (currentRoom) {
      socket.leave(currentRoom);
      delete rooms[currentRoom].users[socket.id];
      io.to(currentRoom).emit("user list", Object.values(rooms[currentRoom].users));
    }

    currentRoom = roomCode || "public"; // default to "public"
    socket.join(currentRoom);
    const room = ensureRoom(currentRoom);

    room.users[socket.id] = {
      username: userData.username,
      avatar: userData.avatar || "/assets/defaultprofilepicture.png",
      status: userData.status || "",
      color: userData.color || "#000000"
    };

    socket.emit("chat history", room.messages);
    io.to(currentRoom).emit("user list", Object.values(room.users));

    const joinMsg = { user: "System", text: `${userData.username} joined the room` };
    addMessage(currentRoom, joinMsg);
    io.to(currentRoom).emit("chat message", joinMsg);

    // ✅ Webhook log
    logToWebhook({
      embeds: [
        {
          author: authorForWebhook(userData),
          description: "_joined the room_"
        }
      ]
    });
  });

  // Spam control maps
  const messageCooldown = new Map(); // socket.id → timestamp
  const recentMessages = new Map();  // socket.id → [timestamps]

  const MAX_MSG_LENGTH = 500;     // max chars per message
  const COOLDOWN_MS = 1500;       // 1.5s minimum delay
  const MAX_MSGS_PER_5S = 5;      // burst cap
  const BURST_WINDOW = 5000;      // 5s window

  // Chat messages
  socket.on("chat message", (payload) => {
    if (!currentRoom) return;
    const u = rooms[currentRoom].users[socket.id];
    if (!u) return;

    // Normalize payload: support both string or object
    let msg = typeof payload === "string" ? { text: payload } : payload;
    msg.user = u.username;
    msg.avatar = u.avatar;
    msg.color = u.color;

    const now = Date.now();

    // ✅ Cooldown check
    const lastTime = messageCooldown.get(socket.id) || 0;
    if (now - lastTime < COOLDOWN_MS) {
      socket.emit("chat message", {
        user: "System",
        text: "⏳ Slow down! You're sending messages too quickly."
      });
      return;
    }
    messageCooldown.set(socket.id, now);
    
    // ✅ Burst spam check
    let times = recentMessages.get(socket.id) || [];
    times = times.filter(t => now - t < BURST_WINDOW);
    if (times.length >= MAX_MSGS_PER_5S) {
      socket.emit("chat message", {
        user: "System",
        text: "🚫 Spam detected! Please wait before sending more messages."
      });
      return;
    }
    times.push(now);
    recentMessages.set(socket.id, times);

    // ✅ Length limit
    if (msg.text && msg.text.length > MAX_MSG_LENGTH) {
      socket.emit("chat message", {
        user: "System",
        text: `❌ Message too long (max ${MAX_MSG_LENGTH} characters)`
      });
      return;
    }

    // If text looks like a link, tag it
    if (msg.text && /^https?:\/\/\S+/i.test(msg.text)) {
      msg.url = msg.text;
      if (/\.(png|jpg|jpeg|gif|webp)$/i.test(msg.text)) {
        msg.mime = "image/*";
      } else {
        msg.mime = "file/unknown";
      }
    }

    // ✅ Save and broadcast
    addMessage(currentRoom, msg);
    io.to(currentRoom).emit("chat message", msg);

    // ✅ Webhook log
    logToWebhook({
      embeds: [
        {
          author: authorForWebhook(u),
          description: msg.text
        }
      ]
    });
  });
  socket.on("update profile", (data) => {
    if (!currentRoom) return;
    const user = rooms[currentRoom].users[socket.id];
    if (!user) return;

    user.username = data.username || user.username;
    user.avatar   = data.avatar   || user.avatar;
    user.status   = data.status   || user.status;
    user.color    = data.color    || user.color;

    // Broadcast new user list
    io.to(currentRoom).emit("user list", Object.values(rooms[currentRoom].users));

    // Optional system message
    const sysMsg = { user: "System", text: `${user.username} updated their profile` };
    addMessage(currentRoom, sysMsg);
    io.to(currentRoom).emit("chat message", sysMsg);
  });

  socket.on("file upload", (file) => {
    if (!currentRoom) return;
    const u = rooms[currentRoom].users[socket.id];
    if (!u) return;

    try {
      const safeName = String(file.name || "file").replace(/[^a-z0-9._-]/gi, "_");
      const filename = `${Date.now()}_${safeName}`;
      const filepath = path.join(UPLOAD_DIR, filename);

      let buffer;
      if (typeof file.data === "string") {
        const b64 = file.data.split(",")[1] || "";
        buffer = Buffer.from(b64, "base64");
      } else {
        buffer = Buffer.from(file.data);
      }

      // ✅ Allow bigger uploads (200 MB)
      if (buffer.length > 200 * 1024 * 1024) {
        socket.emit("chat message", { 
          user: "System", 
          text: `❌ ${file.name} is too large! (limit 200MB)` 
        });
        return;
      }

      fs.writeFileSync(filepath, buffer);

      const fileUrl = `/uploads/${filename}`;
      let mime = file.type || "application/octet-stream";
      if (!mime && /\.(png|jpe?g|gif|webp)$/i.test(file.name)) {
        mime = "image/*";
      }

      // ✅ payload lives here
      const payload = { 
        user: u.username, 
        avatar: u.avatar, 
        url: fileUrl, 
        mime: mime, 
        name: file.name, 
        color: u.color 
      };

      // Broadcast only (no history save)
      io.to(currentRoom).emit("chat message", payload);

    } catch (err) {
      console.error("Upload failed:", err);
      socket.emit("chat message", { 
        user: "System", 
        text: "❌ File upload failed." 
      });
    }
  });
  // ================= VOICE CHAT =================
  if (!global.voiceRooms) global.voiceRooms = {};

  // ===== VOICE JOIN =====
  socket.on("voice-join", (room) => {
    socket.join(room);

    if (!global.voiceRooms) global.voiceRooms = {};
    if (!global.voiceRooms[room]) global.voiceRooms[room] = {};

    const user = rooms[room]?.users[socket.id] || { username: "Unknown", avatar: "/assets/default.png" };
    user.muted = false;
    global.voiceRooms[room][socket.id] = user;

    // Tell peers to set up WebRTC
    socket.to(room).emit("voice-ready", { from: socket.id });

    // Send updated list
    io.to(room).emit("voice-users", Object.values(global.voiceRooms[room]));

    // 🔊 Play join sound for everyone in VC
    io.to(room).emit("voice-sound", { type: "join", username: user.username });
  });

  socket.on("voice-leave", (room) => {
    if (global.voiceRooms[room]) {
      const user = global.voiceRooms[room][socket.id];
      delete global.voiceRooms[room][socket.id];
      io.to(room).emit("voice-users", Object.values(global.voiceRooms[room]));

      // 🔊 Play leave sound for everyone in VC
      if (user) {
        io.to(room).emit("voice-sound", { type: "leave", username: user.username });
      }
    }
  });



  socket.on("voice-leave", (room) => {
    if (global.voiceRooms[room]) {
      delete global.voiceRooms[room][socket.id];
      io.to(room).emit("voice-users", Object.values(global.voiceRooms[room]));
    }
  });

  socket.on("voice-mute", ({ room, muted }) => {
    if (global.voiceRooms[room]?.[socket.id]) {
      global.voiceRooms[room][socket.id].muted = muted;
      io.to(room).emit("voice-users", Object.values(global.voiceRooms[room]));
    }
  });

  socket.on("voice-activity", ({ room, volume }) => {
    if (!rooms[room] || !rooms[room].voice) return;

    // Threshold: mark user as talking if volume > 15
    const user = rooms[room].voice.find(u => u.id === socket.id);
    if (user) {
      user.talking = volume > 15;
    }

    // Broadcast updated talking status
    io.to(room).emit("voice-activity-update", rooms[room].voice.map(u => ({
      username: u.username,
      talking: !!u.talking
    })));
  });



  socket.on("disconnect", () => {
    for (const room in global.voiceRooms) {
      if (global.voiceRooms[room][socket.id]) {
        delete global.voiceRooms[room][socket.id];
        io.to(room).emit("voice-users", Object.values(global.voiceRooms[room]));
      }
    }
  });

  // ===== WEBRTC SIGNALING =====
  socket.on("voice-offer", ({ to, offer }) => {
    io.to(to).emit("voice-offer", { from: socket.id, offer });
  });

  socket.on("voice-answer", ({ to, answer }) => {
    io.to(to).emit("voice-answer", { from: socket.id, answer });
  });

  socket.on("voice-candidate", ({ to, candidate }) => {
    io.to(to).emit("voice-candidate", { from: socket.id, candidate });
  });



  // Disconnect
  socket.on("disconnect", () => {
    if (!currentRoom) return;
    const u = rooms[currentRoom].users[socket.id];
    if (!u) return;

    const leaveMsg = { user: "System", text: `${u.username} left the room` };
    addMessage(currentRoom, leaveMsg);
    io.to(currentRoom).emit("chat message", leaveMsg);

    delete rooms[currentRoom].users[socket.id];
    io.to(currentRoom).emit("user list", Object.values(rooms[currentRoom].users));

    // ✅ Webhook log
    logToWebhook({
      embeds: [
        {
          author: authorForWebhook(u),
          description: "_left the room_"
        }
      ]
    });
  });
});

// =================== SERVER START ===================
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Server running on port ${PORT}`));
logToWebhook({
  embeds: [
    {
      author: "chat98",
      description: "_Chat98 Started_"
    }
  ]
});