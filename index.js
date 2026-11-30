require('dotenv').config();
const http = require('http');
const path = require('path');
const express = require('express');
const { WebSocketServer } = require('ws');
const { pool } = require('./db');

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/ws' });

const PORT = process.env.PORT || 3000;

app.use(express.json({ limit: '1mb' }));
app.use(express.static(path.join(__dirname, '..', 'public')));

app.get('/health', async (_req, res) => {
  try {
    await pool.query('SELECT 1');
    res.json({ ok: true, service: 'live-gaming-platform' });
  } catch (err) {
    res.status(500).json({ ok: false, error: 'db_unavailable' });
  }
});

let streamsCache = { data: null, expiresAt: 0 };

app.get('/api/streams', async (req, res) => {
  try {
    const lang = (req.query.lang || '').toLowerCase();
    const category = (req.query.category || '').toLowerCase();

    if (!lang && !category && streamsCache.data && Date.now() < streamsCache.expiresAt) {
      return res.json(streamsCache.data);
    }

    const params = [];
    const where = ['c.is_live = TRUE'];

    if (['es', 'pt', 'en'].includes(lang)) {
      params.push(lang);
      where.push(`c.language = $${params.length}`);
    }

    if (category && category !== 'all') {
      params.push(category);
      where.push(`cat.slug = $${params.length}`);
    }

    const sql = `
      SELECT
        c.id,
        c.title,
        c.language,
        c.current_viewers,
        c.playback_url,
        c.thumbnail_url,
        c.started_at,
        u.username,
        u.display_name,
        u.avatar_url,
        cat.slug AS category_slug,
        cat.name AS category_name
      FROM channels c
      JOIN users u ON u.id = c.user_id
      LEFT JOIN categories cat ON cat.id = c.category_id
      WHERE ${where.join(' AND ')}
      ORDER BY c.current_viewers DESC, c.started_at DESC
      LIMIT 60
    `;

    const { rows } = await pool.query(sql, params);
    const payload = { streams: rows, count: rows.length };

    if (!lang && !category) {
      streamsCache = { data: payload, expiresAt: Date.now() + 5000 };
    }

    res.json(payload);
  } catch (err) {
    console.error('Error en GET /api/streams:', err);
    res.status(500).json({ error: 'internal_error' });
  }
});

const rooms = new Map();

function joinRoom(ws, roomId) {
  if (ws.roomId && rooms.has(ws.roomId)) {
    rooms.get(ws.roomId).delete(ws);
  }
  ws.roomId = roomId;
  if (!rooms.has(roomId)) {
    rooms.set(roomId, new Set());
  }
  rooms.get(roomId).add(ws);
}

function broadcastToRoom(roomId, data) {
  const clients = rooms.get(roomId);
  if (!clients) return;
  const raw = JSON.stringify(data);
  for (const client of clients) {
    if (client.readyState === 1) {
      client.send(raw);
    }
  }
}

wss.on('connection', (ws) => {
  ws.lastMsgAt = 0;

  ws.on('message', (raw) => {
    try {
      const msg = JSON.parse(raw.toString());

      if (msg.type === 'join' && typeof msg.room === 'string' && msg.room.trim()) {
        const roomId = msg.room.trim().slice(0, 64);
        joinRoom(ws, roomId);
        ws.send(JSON.stringify({
          type: 'system',
          room: roomId,
          viewers: rooms.get(roomId)?.size || 1
        }));
        return;
      }

      if (msg.type === 'chat' && ws.roomId && typeof msg.text === 'string') {
        const now = Date.now();
        if (now - ws.lastMsgAt < 800) return;
        ws.lastMsgAt = now;

        const cleanText = msg.text.trim().slice(0, 240);
        if (!cleanText) return;

        const sender = typeof msg.user === 'string' && msg.user.trim()
          ? msg.user.trim().slice(0, 32)
          : 'Jugador';

        broadcastToRoom(ws.roomId, {
          type: 'chat',
          id: `${now}-${Math.random().toString(36).slice(2, 7)}`,
          user: sender,
          text: cleanText,
          ts: now
        });
      }
    } catch (_err) {
      // Ignora paquetes JSON malformados
    }
  });

  ws.on('close', () => {
    if (ws.roomId && rooms.has(ws.roomId)) {
      const set = rooms.get(ws.roomId);
      set.delete(ws);
      if (set.size === 0) {
        rooms.delete(ws.roomId);
      }
    }
  });
});

server.listen(PORT, () => {
  console.log(`Servidor corriendo en puerto ${PORT}`);
});
