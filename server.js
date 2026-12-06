require('dotenv').config();
const express = require('express');
const http = require('http');
const cors = require('cors');
const { Server } = require('socket.io');
const { Pool } = require('pg');

const PORT = process.env.PORT || 3000;
const allowedOrigins = (process.env.ALLOWED_ORIGINS || '*')
  .split(',')
  .map((s) => s.trim())
  .filter(Boolean);

function isOriginAllowed(origin) {
  if (!origin || allowedOrigins.includes('*')) return true;
  return allowedOrigins.includes(origin);
}

const app = express();
app.use(
  cors({
    origin: function (origin, callback) {
      if (isOriginAllowed(origin)) return callback(null, true);
      return callback(new Error('Not allowed by CORS'));
    },
  })
);
app.use(express.json({ limit: '50kb' }));

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: function (origin, callback) {
      if (isOriginAllowed(origin)) return callback(null, true);
      return callback(new Error('Not allowed by CORS'));
    },
    methods: ['GET', 'POST'],
  },
});

// Optional PostgreSQL persistence (recommended on Render)
let pool = null;
let dbReady = false;

if (process.env.DATABASE_URL) {
  pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    ssl: { rejectUnauthorized: false },
  });
}

// In-memory fallback store if DATABASE_URL isn't set yet
const memoryStore = new Map();

function getMemorySession(sessionKey) {
  if (!memoryStore.has(sessionKey)) {
    memoryStore.set(sessionKey, {
      reactions: { fire: 0, love: 0, clap: 0, gold: 0 },
      comments: [],
      nextId: 1,
    });
  }
  return memoryStore.get(sessionKey);
}

async function initDb() {
  if (!pool) return;
  try {
    await pool.query(`
      CREATE TABLE IF NOT EXISTS live_reactions (
        session_key VARCHAR(64) PRIMARY KEY,
        fire INTEGER NOT NULL DEFAULT 0,
        love INTEGER NOT NULL DEFAULT 0,
        clap INTEGER NOT NULL DEFAULT 0,
        gold INTEGER NOT NULL DEFAULT 0,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
    `);

    await pool.query(`
      CREATE TABLE IF NOT EXISTS live_comments (
        id BIGSERIAL PRIMARY KEY,
        session_key VARCHAR(64) NOT NULL,
        author VARCHAR(80) NOT NULL,
        content TEXT NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
    `);

    await pool.query(`
      CREATE INDEX IF NOT EXISTS idx_live_comments_session_id
      ON live_comments (session_key, id DESC);
    `);

    dbReady = true;
    console.log('PostgreSQL tables ready.');
  } catch (err) {
    console.error('PostgreSQL init error (falling back to memory):', err.message);
    dbReady = false;
  }
}

function sanitizeSessionKey(raw) {
  const cleaned = String(raw || 'default_stream')
    .toLowerCase()
    .replace(/[^a-z0-9_-]/g, '')
    .slice(0, 64);
  return cleaned || 'default_stream';
}

function sanitizeText(raw, maxLen) {
  return String(raw || '')
    .replace(/[<>]/g, '')
    .replace(/\s+/g, ' ')
    .trim()
    .slice(0, maxLen);
}

const VALID_REACTIONS = ['fire', 'love', 'clap', 'gold'];

async function getSessionState(sessionKey) {
  const key = sanitizeSessionKey(sessionKey);

  if (dbReady && pool) {
    const rxRes = await pool.query(
      'SELECT fire, love, clap, gold FROM live_reactions WHERE session_key = $1',
      [key]
    );
    const reactions = rxRes.rows[0] || { fire: 0, love: 0, clap: 0, gold: 0 };

    const cmRes = await pool.query(
      `SELECT id, author, content, created_at
       FROM live_comments
       WHERE session_key = $1
       ORDER BY id DESC
       LIMIT 50`,
      [key]
    );

    return {
      sessionKey: key,
      reactions,
      comments: cmRes.rows,
    };
  }

  const mem = getMemorySession(key);
  return {
    sessionKey: key,
    reactions: { ...mem.reactions },
    comments: mem.comments.slice(0, 50),
  };
}

async function incrementReaction(sessionKey, type) {
  const key = sanitizeSessionKey(sessionKey);
  if (!VALID_REACTIONS.includes(type)) return null;

  if (dbReady && pool) {
    const res = await pool.query(
      `INSERT INTO live_reactions (session_key, ${type}, updated_at)
       VALUES ($1, 1, NOW())
       ON CONFLICT (session_key)
       DO UPDATE SET
         ${type} = live_reactions.${type} + 1,
         updated_at = NOW()
       RETURNING fire, love, clap, gold`,
      [key]
    );
    return res.rows[0];
  }

  const mem = getMemorySession(key);
  mem.reactions[type] = (mem.reactions[type] || 0) + 1;
  return { ...mem.reactions };
}

async function addComment(sessionKey, authorRaw, contentRaw) {
  const key = sanitizeSessionKey(sessionKey);
  const author = sanitizeText(authorRaw, 60) || 'Masho Viewer';
  const content = sanitizeText(contentRaw, 500);
  if (!content) return null;

  if (dbReady && pool) {
    const res = await pool.query(
      `INSERT INTO live_comments (session_key, author, content)
       VALUES ($1, $2, $3)
       RETURNING id, author, content, created_at`,
      [key, author, content]
    );
    return res.rows[0];
  }

  const mem = getMemorySession(key);
  const comment = {
    id: mem.nextId++,
    author,
    content,
    created_at: new Date().toISOString(),
  };
  mem.comments.unshift(comment);
  return comment;
}

// Health check for Render
app.get('/health', (req, res) => {
  res.json({ ok: true, db: dbReady ? 'postgres' : 'memory' });
});

// REST endpoints
app.get('/api/session/:sessionKey', async (req, res) => {
  try {
    const state = await getSessionState(req.params.sessionKey);
    res.json({ ok: true, data: state });
  } catch (err) {
    console.error('GET /api/session error:', err);
    res.status(500).json({ ok: false, error: 'Failed to load session' });
  }
});

app.post('/api/react', async (req, res) => {
  try {
    const key = sanitizeSessionKey(req.body.sessionKey);
    const type = String(req.body.reaction || '').toLowerCase();
    const reactions = await incrementReaction(key, type);
    if (!reactions) {
      return res.status(400).json({ ok: false, error: 'Invalid reaction' });
    }
    io.to(`session:${key}`).emit('reaction:update', { sessionKey: key, reactions });
    res.json({ ok: true, data: { sessionKey: key, reactions } });
  } catch (err) {
    console.error('POST /api/react error:', err);
    res.status(500).json({ ok: false, error: 'Failed to record reaction' });
  }
});

app.post('/api/comment', async (req, res) => {
  try {
    const key = sanitizeSessionKey(req.body.sessionKey);
    const comment = await addComment(key, req.body.author, req.body.content);
    if (!comment) {
      return res.status(400).json({ ok: false, error: 'Comment cannot be empty' });
    }
    io.to(`session:${key}`).emit('comment:new', { sessionKey: key, comment });
    res.json({ ok: true, data: { sessionKey: key, comment } });
  } catch (err) {
    console.error('POST /api/comment error:', err);
    res.status(500).json({ ok: false, error: 'Failed to post comment' });
  }
});

// Real-time WebSocket events
io.on('connection', (socket) => {
  socket.on('session:join', async (payload) => {
    const key = sanitizeSessionKey(typeof payload === 'string' ? payload : payload && payload.sessionKey);
    const room = `session:${key}`;
    socket.join(room);
    try {
      const state = await getSessionState(key);
      socket.emit('session:state', state);
    } catch (err) {
      console.error('session:join error:', err);
    }
  });

  socket.on('reaction:send', async (payload = {}) => {
    const key = sanitizeSessionKey(payload.sessionKey);
    const type = String(payload.reaction || '').toLowerCase();
    try {
      const reactions = await incrementReaction(key, type);
      if (reactions) {
        io.to(`session:${key}`).emit('reaction:update', { sessionKey: key, reactions });
      }
    } catch (err) {
      console.error('reaction:send error:', err);
    }
  });

  socket.on('comment:send', async (payload = {}) => {
    const key = sanitizeSessionKey(payload.sessionKey);
    try {
      const comment = await addComment(key, payload.author, payload.content);
      if (comment) {
        io.to(`session:${key}`).emit('comment:new', { sessionKey: key, comment });
      }
    } catch (err) {
      console.error('comment:send error:', err);
    }
  });
});

initDb().finally(() => {
  server.listen(PORT, () => {
    console.log(`Masho Realtime Backend listening on port ${PORT}`);
  });
});