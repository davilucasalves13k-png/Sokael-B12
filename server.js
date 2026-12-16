import 'dotenv/config';
import express from 'express';
import cors from 'cors';
import crypto from 'crypto';
import fs from 'fs';
import os from 'os';
import path from 'path';
import rateLimit from 'express-rate-limit';
import multer from 'multer';
import sharp from 'sharp';
import { Pool } from 'pg';
import Redis from 'ioredis';
import { Queue } from 'bullmq';
import { v2 as cloudinary } from 'cloudinary';
import { MeiliSearch } from 'meilisearch';

const app = express();
const PORT = Number(process.env.PORT || 3000);
const SOKAEL_PROJECT_ID = String(process.env.SOKAEL_PROJECT_ID || 'sokael').trim() || 'sokael';

if (!process.env.DATABASE_URL) {
  console.error('DATABASE_URL nao configurada no ambiente.');
  process.exit(1);
}

const pgPool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: process.env.DATABASE_URL.includes('localhost') ? false : { rejectUnauthorized: false },
  max: 20
});

const redisUrl = process.env.REDIS_URL || 'redis://localhost:6379';
const redis = new Redis(redisUrl, { maxRetriesPerRequest: null });
const redisPub = new Redis(redisUrl, { maxRetriesPerRequest: null });

const mainQueue = new Queue('sokael-events', {
  connection: new Redis(redisUrl, { maxRetriesPerRequest: null })
});

cloudinary.config({
  cloud_name: process.env.CLOUDINARY_CLOUD_NAME || '',
  api_key: process.env.CLOUDINARY_API_KEY || '',
  api_secret: process.env.CLOUDINARY_API_SECRET || '',
  secure: true
});

const meili = process.env.MEILI_HOST
  ? new MeiliSearch({
      host: process.env.MEILI_HOST,
      apiKey: process.env.MEILI_API_KEY || ''
    })
  : null;

const tempUploadDir = fs.mkdtempSync(path.join(os.tmpdir(), 'sokael-uploads-'));

const storage = multer.diskStorage({
  destination: (_req, _file, cb) => cb(null, tempUploadDir),
  filename: (_req, file, cb) => {
    const ext = path.extname(file.originalname || '').slice(0, 10);
    cb(null, `${Date.now()}_${crypto.randomBytes(6).toString('hex')}${ext}`);
  }
});

const upload = multer({
  storage,
  limits: { fileSize: 25 * 1024 * 1024 }
});

app.use(cors());
app.use(express.json({ limit: '1mb' }));

app.use(
  rateLimit({
    windowMs: 60 * 1000,
    max: 100,
    standardHeaders: true,
    legacyHeaders: false,
    message: { ok: false, error: 'Limite de 100 requisicoes por minuto excedido.' }
  })
);

function buildSokaelPostId(internalId) {
  return `sokael://${SOKAEL_PROJECT_ID}.${String(internalId || '').trim()}.sk`;
}

function getAuthSecret() {
  return process.env.BETTER_AUTH_SECRET || process.env.AUTH_SECRET || '';
}

function signAuthToken({ id, handle, nome }) {
  const secret = getAuthSecret();
  if (!secret) {
    throw new Error('Autenticacao nao configurada no servidor.');
  }
  const now = Date.now();
  const payload = {
    sub: String(id),
    handle: String(handle).replace(/^@/, '').trim().toLowerCase(),
    name: String(nome || handle).trim(),
    iat: now,
    exp: now + 30 * 24 * 60 * 60 * 1000
  };
  const encodedPayload = Buffer.from(JSON.stringify(payload), 'utf8').toString('base64url');
  const signature = crypto
    .createHmac('sha256', secret)
    .update(encodedPayload)
    .digest('base64url');
  return `${encodedPayload}.${signature}`;
}

function hashSecretValue(rawValue) {
  const salt = crypto.randomBytes(16).toString('hex');
  const derived = crypto.scryptSync(String(rawValue), salt, 64).toString('hex');
  return `${salt}:${derived}`;
}

function verifySecretValue(rawValue, storedHash) {
  if (!rawValue || !storedHash || typeof storedHash !== 'string') return false;
  const parts = storedHash.split(':');
  if (parts.length !== 2) return false;
  const [salt, originalHex] = parts;
  if (!salt || !originalHex) return false;
  const derivedBuf = crypto.scryptSync(String(rawValue), salt, 64);
  const originalBuf = Buffer.from(originalHex, 'hex');
  if (derivedBuf.length !== originalBuf.length) return false;
  return crypto.timingSafeEqual(derivedBuf, originalBuf);
}

let schemaInitialized = false;

async function ensureDatabaseSchemaColumns() {
  if (schemaInitialized) return;

  await pgPool.query(`
    ALTER TABLE users
      ADD COLUMN IF NOT EXISTS password_hash TEXT,
      ADD COLUMN IF NOT EXISTS is_adult BOOLEAN DEFAULT FALSE,
      ADD COLUMN IF NOT EXISTS email TEXT,
      ADD COLUMN IF NOT EXISTS pin_hash TEXT,
      ADD COLUMN IF NOT EXISTS gostos TEXT,
      ADD COLUMN IF NOT EXISTS terms_accepted BOOLEAN DEFAULT FALSE,
      ADD COLUMN IF NOT EXISTS is_banned BOOLEAN DEFAULT FALSE,
      ADD COLUMN IF NOT EXISTS ban_reason TEXT,
      ADD COLUMN IF NOT EXISTS banned_at TIMESTAMPTZ,
      ADD COLUMN IF NOT EXISTS is_verified BOOLEAN DEFAULT FALSE,
      ADD COLUMN IF NOT EXISTS is_private BOOLEAN DEFAULT FALSE,
      ADD COLUMN IF NOT EXISTS allow_nsfw BOOLEAN DEFAULT FALSE,
      ADD COLUMN IF NOT EXISTS blur_sensitive BOOLEAN DEFAULT TRUE,
      ADD COLUMN IF NOT EXISTS settings JSONB DEFAULT '{}'::jsonb,
      ADD COLUMN IF NOT EXISTS preferences JSONB DEFAULT '{}'::jsonb,
      ADD COLUMN IF NOT EXISTS profile_status TEXT DEFAULT 'active'
  `);

  await pgPool.query(`
    ALTER TABLE posts
      ADD COLUMN IF NOT EXISTS sokael_id TEXT UNIQUE,
      ADD COLUMN IF NOT EXISTS visibility TEXT DEFAULT 'public',
      ADD COLUMN IF NOT EXISTS status TEXT DEFAULT 'active',
      ADD COLUMN IF NOT EXISTS is_banned BOOLEAN DEFAULT FALSE,
      ADD COLUMN IF NOT EXISTS ban_reason TEXT,
      ADD COLUMN IF NOT EXISTS is_sensitive BOOLEAN DEFAULT FALSE,
      ADD COLUMN IF NOT EXISTS sensitive_reason TEXT,
      ADD COLUMN IF NOT EXISTS blur_for_minors BOOLEAN DEFAULT FALSE,
      ADD COLUMN IF NOT EXISTS creator_banned BOOLEAN DEFAULT FALSE,
      ADD COLUMN IF NOT EXISTS availability TEXT DEFAULT 'available',
      ADD COLUMN IF NOT EXISTS created_by_banned_at TIMESTAMPTZ
  `);

  schemaInitialized = true;
}

function computeShardId(handle = '') {
  const clean = String(handle).replace(/^@/, '').trim().toLowerCase() || 'anon';
  const digest = crypto.createHash('sha256').update(clean).digest();
  return digest.readUInt32BE(0) % 10;
}

function formatCounterDisplay(value, survivalMode) {
  const num = Math.max(0, Number(value) || 0);
  if (survivalMode && num >= 1000) {
    return `${(num / 1000).toFixed(1).replace('.', ',')} mil`;
  }
  return String(num);
}

async function getSurvivalMode() {
  try {
    const counts = await mainQueue.getJobCounts('waiting', 'active', 'delayed');
    const totalPending = (counts.waiting || 0) + (counts.active || 0) + (counts.delayed || 0);
    await redis.set('sokael:survival_mode', totalPending > 100000 ? '1' : '0', 'EX', 15);
    return totalPending > 100000;
  } catch {
    const cached = await redis.get('sokael:survival_mode');
    return cached === '1';
  }
}

function parseBoolFlag(val, fallback = false) {
  if (typeof val === 'boolean') return val;
  if (typeof val === 'string') {
    const lower = val.trim().toLowerCase();
    if (lower === 'true' || lower === '1') return true;
    if (lower === 'false' || lower === '0') return false;
  }
  return fallback;
}

function safeJsonObj(val) {
  if (!val) return {};
  if (typeof val === 'object' && !Array.isArray(val)) return val;
  if (typeof val === 'string') {
    try {
      const parsed = JSON.parse(val);
      return parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? parsed : {};
    } catch {
      return {};
    }
  }
  return {};
}

async function resolveOptionalAuthUser(req) {
  try {
    const authHeader = String(req.headers.authorization || '');
    const token = authHeader.startsWith('Bearer ') ? authHeader.slice(7).trim() : '';
    const sessionCookieToken = String(req.headers['x-better-auth-token'] || '').trim();
    const effectiveToken = token || sessionCookieToken;
    if (!effectiveToken) return null;

    if (process.env.BETTER_AUTH_URL) {
      const verifyResp = await fetch(`${process.env.BETTER_AUTH_URL.replace(/\/$/, '')}/api/auth/get-session`, {
        headers: {
          Authorization: `Bearer ${effectiveToken}`,
          Cookie: `better-auth.session_token=${effectiveToken}`
        }
      });
      if (!verifyResp.ok) return null;
      const sessionData = await verifyResp.json();
      const authUser = sessionData?.user || sessionData?.session?.user;
      if (!authUser || !authUser.id) return null;
      const handle = String(authUser.handle || authUser.username || authUser.email || authUser.id).replace(/^@/, '').trim();
      return {
        id: String(authUser.id),
        handle,
        nome: String(authUser.name || authUser.nome || handle).trim(),
        shard_id: computeShardId(handle)
      };
    }

    const secret = getAuthSecret();
    if (!secret) return null;
    const parts = effectiveToken.split('.');
    if (parts.length !== 2) return null;
    const [encodedPayload, signature] = parts;
    const expectedSig = crypto
      .createHmac('sha256', secret)
      .update(encodedPayload)
      .digest('base64url');
    const sigBuf = Buffer.from(signature);
    const expBuf = Buffer.from(expectedSig);
    if (sigBuf.length !== expBuf.length || !crypto.timingSafeEqual(sigBuf, expBuf)) return null;
    const payload = JSON.parse(Buffer.from(encodedPayload, 'base64url').toString('utf8'));
    if (!payload.sub || (payload.exp && Date.now() > Number(payload.exp))) return null;
    const handle = String(payload.handle || payload.sub).replace(/^@/, '').trim();
    return {
      id: String(payload.sub),
      handle,
      nome: String(payload.name || handle).trim(),
      shard_id: computeShardId(handle)
    };
  } catch {
    return null;
  }
}

async function getViewerContext(req) {
  await ensureDatabaseSchemaColumns();
  const authUser = await resolveOptionalAuthUser(req);
  if (!authUser) {
    return {
      authenticated: false,
      userId: null,
      handle: null,
      is_adult: false,
      is_banned: false,
      is_verified: false,
      is_private: false,
      is_admin: false,
      settings: {},
      preferences: {}
    };
  }

  const { rows } = await pgPool.query(
    `SELECT id, handle, nome, is_adult, is_banned, is_verified, is_private, settings, preferences
     FROM users
     WHERE id = $1
     LIMIT 1`,
    [authUser.id]
  );

  const dbUser = rows[0];
  const settings = safeJsonObj(dbUser?.settings);
  const preferences = safeJsonObj(dbUser?.preferences);

  return {
    authenticated: true,
    userId: authUser.id,
    handle: dbUser?.handle || authUser.handle,
    is_adult: Boolean(dbUser?.is_adult),
    is_banned: Boolean(dbUser?.is_banned),
    is_verified: Boolean(dbUser?.is_verified),
    is_private: Boolean(dbUser?.is_private),
    is_admin: Boolean(settings.is_admin),
    settings,
    preferences
  };
}

function shapePostForViewer(post, isAdultViewer, survivalMode) {
  const internalId = String(post.id || '');
  const sokaelId = String(post.sokael_id || buildSokaelPostId(internalId));
  const isBanned = Boolean(post.is_banned);
  const creatorBanned = Boolean(post.creator_banned);
  const isSensitive = Boolean(post.is_sensitive);
  const blurForMinors = Boolean(post.blur_for_minors);
  const status = String(post.status || (isBanned ? 'banned' : 'active'));
  const visibility = String(post.visibility || 'public');
  const availability = creatorBanned
    ? 'unavailable'
    : String(post.availability || (isBanned ? 'removed' : 'available'));

  const likesVal = Math.max(0, Number(post.likes || 0));
  const commentsVal = Math.max(0, Number(post.comments_count || 0));

  const shouldBlur = !isAdultViewer && (blurForMinors || isSensitive);

  if (shouldBlur) {
    return {
      ...post,
      id: internalId,
      sokael_id: sokaelId,
      blurred: true,
      media_url: null,
      texto_preview: 'Conteúdo sensível para maiores de 18',
      is_sensitive: isSensitive,
      blur_for_minors: blurForMinors,
      is_banned: isBanned,
      creator_banned: creatorBanned,
      status,
      visibility,
      availability,
      likes: likesVal,
      comments_count: commentsVal,
      likesFormatted: formatCounterDisplay(likesVal, survivalMode),
      commentsCountFormatted: formatCounterDisplay(commentsVal, survivalMode)
    };
  }

  return {
    ...post,
    id: internalId,
    sokael_id: sokaelId,
    blurred: false,
    is_sensitive: isSensitive,
    blur_for_minors: blurForMinors,
    is_banned: isBanned,
    creator_banned: creatorBanned,
    status,
    visibility,
    availability,
    likes: likesVal,
    comments_count: commentsVal,
    likesFormatted: formatCounterDisplay(likesVal, survivalMode),
    commentsCountFormatted: formatCounterDisplay(commentsVal, survivalMode)
  };
}

async function authenticateBetterAuth(req, res, next) {
  try {
    const authHeader = String(req.headers.authorization || '');
    const token = authHeader.startsWith('Bearer ') ? authHeader.slice(7).trim() : '';
    const sessionCookieToken = String(req.headers['x-better-auth-token'] || '').trim();
    const effectiveToken = token || sessionCookieToken;

    if (!effectiveToken) {
      return res.status(401).json({ ok: false, error: 'Token de autenticacao obrigatorio.' });
    }

    if (process.env.BETTER_AUTH_URL) {
      const verifyResp = await fetch(`${process.env.BETTER_AUTH_URL.replace(/\/$/, '')}/api/auth/get-session`, {
        headers: {
          Authorization: `Bearer ${effectiveToken}`,
          Cookie: `better-auth.session_token=${effectiveToken}`
        }
      });

      if (!verifyResp.ok) {
        return res.status(401).json({ ok: false, error: 'Sessao invalida ou expirada.' });
      }

      const sessionData = await verifyResp.json();
      const authUser = sessionData?.user || sessionData?.session?.user;
      if (!authUser || !authUser.id) {
        return res.status(401).json({ ok: false, error: 'Usuario da sessao nao encontrado.' });
      }

      const handle = String(authUser.handle || authUser.username || authUser.email || authUser.id).replace(/^@/, '').trim();
      const nome = String(authUser.name || authUser.nome || handle).trim();
      const shardId = computeShardId(handle);

      req.authUser = {
        id: String(authUser.id),
        handle,
        nome,
        shard_id: shardId
      };
      return next();
    }

    const secret = getAuthSecret();
    if (!secret) {
      return res.status(503).json({ ok: false, error: 'Autenticacao nao configurada no servidor.' });
    }

    const parts = effectiveToken.split('.');
    if (parts.length !== 2) {
      return res.status(401).json({ ok: false, error: 'Formato de token invalido.' });
    }

    const [encodedPayload, signature] = parts;
    const expectedSig = crypto
      .createHmac('sha256', secret)
      .update(encodedPayload)
      .digest('base64url');

    const sigBuf = Buffer.from(signature);
    const expBuf = Buffer.from(expectedSig);
    if (sigBuf.length !== expBuf.length || !crypto.timingSafeEqual(sigBuf, expBuf)) {
      return res.status(401).json({ ok: false, error: 'Assinatura de token invalida.' });
    }

    const payload = JSON.parse(Buffer.from(encodedPayload, 'base64url').toString('utf8'));
    if (!payload.sub || (payload.exp && Date.now() > Number(payload.exp))) {
      return res.status(401).json({ ok: false, error: 'Token expirado ou sem usuario.' });
    }

    const handle = String(payload.handle || payload.sub).replace(/^@/, '').trim();
    req.authUser = {
      id: String(payload.sub),
      handle,
      nome: String(payload.name || handle).trim(),
      shard_id: computeShardId(handle)
    };
    return next();
  } catch {
    return res.status(401).json({ ok: false, error: 'Falha ao validar autenticacao.' });
  }
}

async function ensureUserRecord(user) {
  await ensureDatabaseSchemaColumns();
  await pgPool.query(
    `INSERT INTO users (id, handle, nome, avatar_url, shard_id)
     VALUES ($1, $2, $3, $4, $5)
     ON CONFLICT (id) DO UPDATE
       SET handle = EXCLUDED.handle,
           nome = EXCLUDED.nome,
           shard_id = EXCLUDED.shard_id`,
    [user.id, user.handle, user.nome, null, user.shard_id]
  );
}

function cleanupTempFiles(files = []) {
  for (const f of files) {
    if (f && f.path) {
      fs.promises.unlink(f.path).catch(() => {});
    }
  }
}

function uploadBufferToCloudinary(buffer, options = {}) {
  return new Promise((resolve, reject) => {
    const stream = cloudinary.uploader.upload_stream(options, (error, result) => {
      if (error || !result || !result.secure_url) {
        return reject(error || new Error('Falha ao enviar midia para o Cloudinary.'));
      }
      return resolve(result);
    });
    stream.end(buffer);
  });
}

function uploadFileStreamToCloudinary(filePath, options = {}) {
  return new Promise((resolve, reject) => {
    const stream = cloudinary.uploader.upload_stream(options, (error, result) => {
      if (error || !result || !result.secure_url) {
        return reject(error || new Error('Falha ao enviar midia para o Cloudinary.'));
      }
      return resolve(result);
    });
    fs.createReadStream(filePath).on('error', reject).pipe(stream);
  });
}

async function processPhotoVariantsFromFile(file, postId, survivalMode) {
  const thumbBuf = await sharp(file.path)
    .resize(120, 120, { fit: 'cover' })
    .blur(8)
    .jpeg({ quality: 45 })
    .toBuffer();

  const feedBuf = await sharp(file.path)
    .resize(900, null, { withoutEnlargement: true })
    .jpeg({ quality: 75 })
    .toBuffer();

  if (feedBuf.length > 2 * 1024 * 1024) {
    throw new Error('Foto excede 2MB apos compressao.');
  }

  const fullBuf = survivalMode
    ? feedBuf
    : await sharp(file.path)
        .resize(1600, null, { withoutEnlargement: true })
        .jpeg({ quality: 82 })
        .toBuffer();

  const [thumbRes, feedRes, fullRes] = await Promise.all([
    uploadBufferToCloudinary(thumbBuf, {
      folder: `sokael/posts/${postId}`,
      public_id: 'thumb',
      resource_type: 'image',
      format: 'jpg',
      overwrite: true
    }),
    uploadBufferToCloudinary(feedBuf, {
      folder: `sokael/posts/${postId}`,
      public_id: 'feed',
      resource_type: 'image',
      format: 'jpg',
      overwrite: true
    }),
    uploadBufferToCloudinary(fullBuf, {
      folder: `sokael/posts/${postId}`,
      public_id: 'full',
      resource_type: 'image',
      format: 'jpg',
      overwrite: true
    })
  ]);

  return {
    thumb: thumbRes.secure_url,
    feed: feedRes.secure_url,
    full: fullRes.secure_url,
    secure_url: fullRes.secure_url
  };
}

async function uploadStreamMediaFromFile(file, postId, survivalMode) {
  const mime = file.mimetype || '';

  if (mime.startsWith('image/')) {
    const photoUrls = await processPhotoVariantsFromFile(file, postId, survivalMode);
    return { type: 'image', ...photoUrls };
  }

  if (mime.startsWith('video/')) {
    if (survivalMode) {
      throw new Error('Envio de video pausado no modo sobrevivencia.');
    }
    if (file.size > 20 * 1024 * 1024) {
      throw new Error('Video excede 20MB.');
    }
    const ext = mime.includes('webm') ? 'webm' : 'mp4';
    const result = await uploadFileStreamToCloudinary(file.path, {
      folder: `sokael/posts/${postId}`,
      public_id: 'video',
      resource_type: 'video',
      format: ext,
      overwrite: true
    });

    if (typeof result.duration === 'number' && result.duration > 30) {
      if (result.public_id) {
        await cloudinary.uploader.destroy(result.public_id, { resource_type: 'video' }).catch(() => {});
      }
      throw new Error('Video excede o limite de 30 segundos.');
    }

    return {
      type: 'video',
      url: result.secure_url,
      secure_url: result.secure_url,
      maxDurationSec: 30
    };
  }

  if (mime.startsWith('audio/')) {
    const ext = mime.includes('ogg') ? 'ogg' : 'mp3';
    const result = await uploadFileStreamToCloudinary(file.path, {
      folder: `sokael/posts/${postId}`,
      public_id: 'audio',
      resource_type: 'video',
      format: ext,
      overwrite: true
    });

    if (typeof result.duration === 'number' && result.duration > 60) {
      if (result.public_id) {
        await cloudinary.uploader.destroy(result.public_id, { resource_type: 'video' }).catch(() => {});
      }
      throw new Error('Audio excede o limite de 60 segundos.');
    }

    return {
      type: 'audio',
      url: result.secure_url,
      secure_url: result.secure_url,
      maxDurationSec: 60
    };
  }

  throw new Error('Tipo de arquivo nao suportado.');
}

app.post('/auth/signup', async (req, res) => {
  try {
    await ensureDatabaseSchemaColumns();

    const body = req.body || {};
    const termsAccepted = body.terms_accepted === true;
    if (!termsAccepted) {
      return res.status(400).json({ ok: false, error: 'Precisa aceitar os termos' });
    }

    const nome = String(body.nome || '').trim();
    const handle = String(body.handle || '').replace(/^@/, '').trim().toLowerCase();
    const password = String(body.password || '');

    if (!nome || !handle || !password) {
      return res.status(400).json({ ok: false, error: 'Nome, handle e senha sao obrigatorios.' });
    }

    if (!/^[a-z0-9_]{3,20}$/.test(handle)) {
      return res.status(400).json({ ok: false, error: 'Handle deve ter 3-20 caracteres (a-z, 0-9, _).' });
    }

    if (password.length < 6) {
      return res.status(400).json({ ok: false, error: 'Senha deve ter no minimo 6 caracteres.' });
    }

    const existingHandle = await pgPool.query(
      'SELECT id FROM users WHERE LOWER(handle) = LOWER($1) LIMIT 1',
      [handle]
    );
    if (existingHandle.rows.length > 0) {
      return res.status(400).json({ ok: false, error: 'Handle já existe' });
    }

    const rawEmail = body.email !== undefined && body.email !== null ? String(body.email).trim().toLowerCase() : '';
    const email = rawEmail ? rawEmail : null;

    const rawPin = body.pin !== undefined && body.pin !== null ? String(body.pin).trim() : '';
    let pinHash = null;
    if (rawPin) {
      if (!/^\d{4,6}$/.test(rawPin)) {
        return res.status(400).json({ ok: false, error: 'PIN deve ter de 4 a 6 numeros.' });
      }
      pinHash = hashSecretValue(rawPin);
    }

    const isAdult = Boolean(body.isAdult);
    const gostos = Array.isArray(body.gostos)
      ? body.gostos.map(g => String(g).trim()).filter(Boolean).join(', ')
      : body.gostos !== undefined && body.gostos !== null
        ? String(body.gostos).trim()
        : '';

    const passwordHash = hashSecretValue(password);
    const userId = `acc_${crypto.randomBytes(8).toString('hex')}`;
    const shardId = computeShardId(handle);

    await pgPool.query(
      `INSERT INTO users (
         id, handle, nome, avatar_url, shard_id,
         password_hash, is_adult, email, pin_hash, gostos, terms_accepted
       )
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
      [
        userId,
        handle,
        nome,
        null,
        shardId,
        passwordHash,
        isAdult,
        email,
        pinHash,
        gostos || null,
        true
      ]
    );

    const token = signAuthToken({ id: userId, handle, nome });

    return res.status(201).json({
      ok: true,
      token,
      user: {
        id: userId,
        handle,
        nome
      }
    });
  } catch (err) {
    if (err && err.message === 'Autenticacao nao configurada no servidor.') {
      return res.status(503).json({ ok: false, error: err.message });
    }
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/auth/login', async (req, res) => {
  try {
    await ensureDatabaseSchemaColumns();

    const body = req.body || {};
    const rawEmail = body.email !== undefined && body.email !== null ? String(body.email).trim().toLowerCase() : '';
    const rawHandle = body.handle !== undefined && body.handle !== null ? String(body.handle).replace(/^@/, '').trim().toLowerCase() : '';
    const password = body.password !== undefined && body.password !== null ? String(body.password) : '';
    const pin = body.pin !== undefined && body.pin !== null ? String(body.pin).trim() : '';

    if ((!rawEmail && !rawHandle) || (!password && !pin)) {
      return res.status(401).json({ ok: false, error: 'Usuário ou senha inválidos' });
    }

    let queryRes;
    if (rawEmail) {
      queryRes = await pgPool.query(
        'SELECT id, handle, nome, password_hash, pin_hash FROM users WHERE LOWER(email) = LOWER($1) LIMIT 1',
        [rawEmail]
      );
    } else {
      queryRes = await pgPool.query(
        'SELECT id, handle, nome, password_hash, pin_hash FROM users WHERE LOWER(handle) = LOWER($1) LIMIT 1',
        [rawHandle]
      );
    }

    const userRow = queryRes.rows[0];
    if (!userRow) {
      return res.status(401).json({ ok: false, error: 'Usuário ou senha inválidos' });
    }

    let authenticated = false;
    if (password) {
      authenticated = verifySecretValue(password, userRow.password_hash);
    } else if (pin) {
      authenticated = verifySecretValue(pin, userRow.pin_hash);
    }

    if (!authenticated) {
      return res.status(401).json({ ok: false, error: 'Usuário ou senha inválidos' });
    }

    const cleanHandle = String(userRow.handle || '').replace(/^@/, '').trim().toLowerCase();
    const cleanNome = String(userRow.nome || cleanHandle).trim();
    const token = signAuthToken({ id: userRow.id, handle: cleanHandle, nome: cleanNome });

    return res.status(200).json({
      ok: true,
      token,
      user: {
        id: userRow.id,
        handle: cleanHandle,
        nome: cleanNome
      }
    });
  } catch (err) {
    if (err && err.message === 'Autenticacao nao configurada no servidor.') {
      return res.status(503).json({ ok: false, error: err.message });
    }
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/me/settings', authenticateBetterAuth, async (req, res) => {
  try {
    await ensureUserRecord(req.authUser);
    const { rows } = await pgPool.query(
      `SELECT settings, preferences, is_adult, is_banned, is_verified, is_private
       FROM users
       WHERE id = $1
       LIMIT 1`,
      [req.authUser.id]
    );
    const u = rows[0] || {};
    return res.json({
      ok: true,
      settings: safeJsonObj(u.settings),
      preferences: safeJsonObj(u.preferences),
      is_adult: Boolean(u.is_adult),
      is_banned: Boolean(u.is_banned),
      is_verified: Boolean(u.is_verified),
      is_private: Boolean(u.is_private)
    });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/me/settings', authenticateBetterAuth, async (req, res) => {
  try {
    await ensureUserRecord(req.authUser);
    const body = req.body || {};

    const { rows } = await pgPool.query(
      `SELECT settings, preferences, is_adult, is_banned, is_verified, is_private
       FROM users
       WHERE id = $1
       LIMIT 1`,
      [req.authUser.id]
    );
    const current = rows[0] || {};
    const currentSettings = safeJsonObj(current.settings);
    const currentPreferences = safeJsonObj(current.preferences);

    const incomingSettings = body.settings && typeof body.settings === 'object' && !Array.isArray(body.settings)
      ? body.settings
      : {};
    const incomingPreferences = body.preferences && typeof body.preferences === 'object' && !Array.isArray(body.preferences)
      ? body.preferences
      : {};

    const mergedSettings = { ...currentSettings, ...incomingSettings };
    const mergedPreferences = { ...currentPreferences, ...incomingPreferences };

    const nextIsPrivate = body.is_private !== undefined
      ? parseBoolFlag(body.is_private, Boolean(current.is_private))
      : Boolean(current.is_private);

    const updatedRes = await pgPool.query(
      `UPDATE users
       SET settings = $1::jsonb,
           preferences = $2::jsonb,
           is_private = $3
       WHERE id = $4
       RETURNING settings, preferences, is_adult, is_banned, is_verified, is_private`,
      [JSON.stringify(mergedSettings), JSON.stringify(mergedPreferences), nextIsPrivate, req.authUser.id]
    );

    const updated = updatedRes.rows[0] || {};
    return res.json({
      ok: true,
      settings: safeJsonObj(updated.settings),
      preferences: safeJsonObj(updated.preferences),
      is_adult: Boolean(updated.is_adult),
      is_banned: Boolean(updated.is_banned),
      is_verified: Boolean(updated.is_verified),
      is_private: Boolean(updated.is_private)
    });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/admin/ban-post', authenticateBetterAuth, async (req, res) => {
  try {
    const viewer = await getViewerContext(req);
    if (!viewer.is_admin) {
      return res.status(403).json({ ok: false, error: 'Acesso restrito a administradores.' });
    }

    const body = req.body || {};
    const sokaelId = String(body.sokael_id || '').trim();
    const banReason = body.ban_reason !== undefined && body.ban_reason !== null ? String(body.ban_reason).trim() : null;

    if (!sokaelId) {
      return res.status(400).json({ ok: false, error: 'sokael_id obrigatorio.' });
    }

    const { rows } = await pgPool.query(
      `UPDATE posts
       SET is_banned = TRUE,
           status = 'banned',
           availability = 'removed',
           ban_reason = COALESCE($2, ban_reason)
       WHERE sokael_id = $1 OR id = $1
       RETURNING id, sokael_id, status, availability, is_banned, ban_reason`,
      [sokaelId, banReason]
    );

    if (rows.length === 0) {
      return res.status(404).json({ ok: false, error: 'Post nao encontrado.' });
    }

    await redis.del('sokael:feed_cache:v1');

    return res.json({
      ok: true,
      post: rows[0]
    });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/admin/ban-user', authenticateBetterAuth, async (req, res) => {
  try {
    const viewer = await getViewerContext(req);
    if (!viewer.is_admin) {
      return res.status(403).json({ ok: false, error: 'Acesso restrito a administradores.' });
    }

    const body = req.body || {};
    const handle = String(body.handle || '').replace(/^@/, '').trim().toLowerCase();
    const banReason = body.ban_reason !== undefined && body.ban_reason !== null ? String(body.ban_reason).trim() : null;

    if (!handle) {
      return res.status(400).json({ ok: false, error: 'handle obrigatorio.' });
    }

    const nowIso = new Date().toISOString();
    const userRes = await pgPool.query(
      `UPDATE users
       SET is_banned = TRUE,
           ban_reason = COALESCE($2, ban_reason),
           banned_at = $3
       WHERE LOWER(handle) = LOWER($1)
       RETURNING id, handle, is_banned, ban_reason, banned_at`,
      [handle, banReason, nowIso]
    );

    if (userRes.rows.length === 0) {
      return res.status(404).json({ ok: false, error: 'Usuario nao encontrado.' });
    }

    const targetUser = userRes.rows[0];
    const postsRes = await pgPool.query(
      `UPDATE posts
       SET creator_banned = TRUE,
           availability = 'unavailable',
           created_by_banned_at = $2
       WHERE user_id = $1 OR LOWER(COALESCE((SELECT handle FROM users u WHERE u.id = posts.user_id), '')) = LOWER($3)
       RETURNING id`,
      [targetUser.id, nowIso, handle]
    );

    await redis.del('sokael:feed_cache:v1');

    return res.json({
      ok: true,
      user: targetUser,
      affected_posts: postsRes.rowCount || 0
    });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/health', async (_req, res) => {
  try {
    await pgPool.query('SELECT 1');
    const pong = await redis.ping();
    const survivalMode = await getSurvivalMode();
    res.json({ ok: true, postgres: 'ok', redis: pong, survivalMode });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/postar', authenticateBetterAuth, upload.any(), async (req, res) => {
  const files = Array.isArray(req.files) ? req.files : [];
  try {
    await ensureUserRecord(req.authUser);

    const userRowRes = await pgPool.query(
      'SELECT is_adult, is_banned FROM users WHERE id = $1 LIMIT 1',
      [req.authUser.id]
    );
    const authorRecord = userRowRes.rows[0] || {};
    if (authorRecord.is_banned) {
      cleanupTempFiles(files);
      return res.status(403).json({ ok: false, error: 'Usuário banido' });
    }

    const isAuthorAdult = Boolean(authorRecord.is_adult);
    const requestedSensitive = parseBoolFlag(req.body.is_sensitive, false);
    const requestedBlurForMinors = parseBoolFlag(req.body.blur_for_minors, false);

    const isSensitive = isAuthorAdult ? requestedSensitive : false;
    const blurForMinors = isAuthorAdult ? requestedBlurForMinors : false;
    const sensitiveReason = req.body.sensitive_reason !== undefined && req.body.sensitive_reason !== null
      ? String(req.body.sensitive_reason).trim() || null
      : null;

    const allowedVisibilities = new Set(['public', 'followers', 'private', 'unlisted']);
    const rawVisibility = String(req.body.visibility || 'public').trim().toLowerCase();
    const visibility = allowedVisibilities.has(rawVisibility) ? rawVisibility : 'public';

    const survivalMode = await getSurvivalMode();
    const texto = String(req.body.texto || '').trim();
    const topic = String(req.body.topic || 'geral').trim().replace(/^#/, '') || 'geral';

    if (texto.length > 500) {
      cleanupTempFiles(files);
      return res.status(400).json({ ok: false, error: 'Texto excede 500 caracteres.' });
    }

    if (!texto && files.length === 0) {
      cleanupTempFiles(files);
      return res.status(400).json({ ok: false, error: 'Post vazio.' });
    }

    const postId = `post_${Date.now()}_${crypto.randomBytes(3).toString('hex')}`;
    const sokaelId = buildSokaelPostId(postId);
    const createdAt = new Date().toISOString();

    let mediaPayload = null;
    if (files.length > 0) {
      const uploadedList = [];
      for (const f of files.slice(0, 8)) {
        const up = await uploadStreamMediaFromFile(f, postId, survivalMode);
        uploadedList.push(up);
      }
      mediaPayload = uploadedList.length === 1 ? uploadedList[0].secure_url : uploadedList.map(item => item.secure_url);
    }

    cleanupTempFiles(files);

    const optimisticPost = {
      id: postId,
      sokael_id: sokaelId,
      user_id: req.authUser.id,
      handle: req.authUser.handle,
      nome: req.authUser.nome,
      texto,
      media_url: mediaPayload,
      topic,
      visibility,
      status: 'active',
      is_banned: false,
      ban_reason: null,
      is_sensitive: isSensitive,
      sensitive_reason: sensitiveReason,
      blur_for_minors: blurForMinors,
      creator_banned: false,
      availability: 'available',
      created_by_banned_at: null,
      likes: 0,
      reposts: 0,
      comments_count: 0,
      shard_id: req.authUser.shard_id,
      created_at: createdAt
    };

    await mainQueue.add('create_post', optimisticPost, {
      removeOnComplete: true,
      removeOnFail: 500
    });

    await redis.lpush('sokael:recent_posts_cache', JSON.stringify(optimisticPost));
    await redis.ltrim('sokael:recent_posts_cache', 0, 99);
    await redis.del('sokael:feed_cache:v1');

    await redisPub.publish('sokael:live_updates', JSON.stringify({
      type: 'new_post',
      post: optimisticPost
    }));

    return res.status(202).json({
      ok: true,
      queued: true,
      survivalMode,
      post: optimisticPost
    });
  } catch (err) {
    cleanupTempFiles(files);
    return res.status(400).json({ ok: false, error: err.message });
  }
});

app.post('/curtir', authenticateBetterAuth, async (req, res) => {
  try {
    await ensureUserRecord(req.authUser);

    const postId = String(req.body.post_id || req.body.postId || '').trim();
    const userId = req.authUser.id;
    const action = req.body.action === 'unlike' ? 'unlike' : 'like';

    if (!postId) {
      return res.status(400).json({ ok: false, error: 'post_id obrigatorio.' });
    }

    const toggleKey = `sokael:toggle_5s:${userId}:${postId}`;
    const prevAction = await redis.get(toggleKey);
    const now = Date.now();

    if (prevAction && prevAction !== action) {
      await redis.del(toggleKey);
      await redis.set(`sokael:cancelled_like:${userId}:${postId}`, String(now), 'EX', 10);
      const current = await getCurrentRedisLikes(postId);
      const survivalMode = await getSurvivalMode();
      return res.status(200).json({
        ok: true,
        discardedNoise: true,
        likes: current,
        likesFormatted: formatCounterDisplay(current, survivalMode)
      });
    }

    await redis.set(toggleKey, action, 'EX', 5);

    const counterKey = `post:${postId}:likes`;
    const newCount = action === 'like'
      ? await redis.incr(counterKey)
      : await redis.decr(counterKey);

    if (newCount < 0) {
      await redis.set(counterKey, '0');
    }

    await mainQueue.add('like_event', {
      postId,
      userId,
      action,
      delta: action === 'like' ? 1 : -1,
      timestamp: now
    }, {
      removeOnComplete: true,
      removeOnFail: 500
    });

    const survivalMode = await getSurvivalMode();
    const finalLikes = Math.max(0, Number(newCount) || 0);

    return res.status(200).json({
      ok: true,
      post_id: postId,
      likes: finalLikes,
      likesFormatted: formatCounterDisplay(finalLikes, survivalMode)
    });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

async function getCurrentRedisLikes(postId) {
  const val = await redis.get(`post:${postId}:likes`);
  if (val !== null) return Math.max(0, Number(val) || 0);
  const { rows } = await pgPool.query('SELECT likes FROM posts WHERE id = $1', [postId]);
  const dbLikes = rows[0] ? Number(rows[0].likes || 0) : 0;
  await redis.set(`post:${postId}:likes`, String(dbLikes));
  return dbLikes;
}

app.post('/comentar', authenticateBetterAuth, async (req, res) => {
  try {
    await ensureUserRecord(req.authUser);

    const postId = String(req.body.post_id || req.body.postId || '').trim();
    const texto = String(req.body.texto || '').trim();

    if (!postId || !texto) {
      return res.status(400).json({ ok: false, error: 'post_id e texto obrigatorios.' });
    }
    if (texto.length > 280) {
      return res.status(400).json({ ok: false, error: 'Comentario excede 280 caracteres.' });
    }

    const commentId = `cmt_${Date.now()}_${crypto.randomBytes(3).toString('hex')}`;
    const createdAt = new Date().toISOString();

    const commentObj = {
      id: commentId,
      post_id: postId,
      user_id: req.authUser.id,
      texto,
      created_at: createdAt
    };

    await redis.incr(`post:${postId}:comments_count`);
    await mainQueue.add('comment_batch', commentObj, {
      removeOnComplete: true,
      removeOnFail: 500
    });

    return res.status(202).json({
      ok: true,
      queued: true,
      comment: commentObj
    });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.post('/telemetry/ignore', async (_req, res) => {
  return res.status(204).send();
});

app.get('/post/:lookupId', async (req, res) => {
  try {
    await ensureDatabaseSchemaColumns();
    const lookupId = decodeURIComponent(String(req.params.lookupId || '')).trim();
    if (!lookupId) {
      return res.status(400).json({ ok: false, error: 'Identificador de post obrigatorio.' });
    }

    const { rows } = await pgPool.query(
      `SELECT p.id, p.sokael_id, p.user_id, p.texto, p.media_url, p.topic,
              p.visibility, p.status, p.is_banned, p.ban_reason,
              p.is_sensitive, p.sensitive_reason, p.blur_for_minors,
              p.creator_banned, p.availability, p.created_by_banned_at,
              p.likes, p.reposts, p.comments_count, p.shard_id, p.created_at,
              u.handle, u.nome, u.avatar_url, u.is_banned AS user_is_banned
       FROM posts p
       LEFT JOIN users u ON u.id = p.user_id
       WHERE p.sokael_id = $1 OR p.id = $1
       LIMIT 1`,
      [lookupId]
    );

    let postRow = rows[0];
    if (!postRow) {
      const recentCache = await redis.lrange('sokael:recent_posts_cache', 0, 99);
      for (const item of recentCache) {
        try {
          const parsed = JSON.parse(item);
          const candidateSokael = parsed.sokael_id || buildSokaelPostId(parsed.id);
          if (parsed.id === lookupId || candidateSokael === lookupId) {
            postRow = parsed;
            break;
          }
        } catch {
          // ignora entrada invalida
        }
      }
    }

    if (!postRow) {
      return res.status(404).json({ ok: false, error: 'Post nao encontrado.' });
    }

    const sokaelId = String(postRow.sokael_id || buildSokaelPostId(postRow.id));
    const isBanned = Boolean(postRow.is_banned) || String(postRow.status || '').toLowerCase() === 'banned';

    if (isBanned) {
      return res.status(410).json({
        ok: false,
        status: 'banned',
        ban_reason: postRow.ban_reason || null,
        sokael_id: sokaelId,
        availability: 'removed'
      });
    }

    const viewer = await getViewerContext(req);
    const survivalMode = await getSurvivalMode();
    const rawLikes = await redis.get(`post:${postRow.id}:likes`);
    const rawComments = await redis.get(`post:${postRow.id}:comments_count`);

    const mergedPost = {
      ...postRow,
      sokael_id: sokaelId,
      creator_banned: Boolean(postRow.creator_banned || postRow.user_is_banned),
      likes: rawLikes !== null && rawLikes !== undefined ? Math.max(0, Number(rawLikes) || 0) : Math.max(0, Number(postRow.likes || 0)),
      comments_count: rawComments !== null && rawComments !== undefined ? Math.max(0, Number(rawComments) || 0) : Math.max(0, Number(postRow.comments_count || 0))
    };

    const shaped = shapePostForViewer(mergedPost, viewer.is_adult, survivalMode);
    return res.json({
      ok: true,
      post: shaped
    });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/feed', async (req, res) => {
  try {
    const viewer = await getViewerContext(req);
    const survivalMode = await getSurvivalMode();
    const cacheTtlSec = survivalMode ? 300 : 30;
    const cacheKey = 'sokael:feed_cache:v1';

    let basePosts = null;
    const cachedRaw = await redis.get(cacheKey);
    if (cachedRaw) {
      try {
        const parsed = JSON.parse(cachedRaw);
        if (Array.isArray(parsed)) {
          basePosts = parsed;
        }
      } catch {
        basePosts = null;
      }
    }

    if (!basePosts) {
      const { rows } = await pgPool.query(
        `SELECT p.id, p.sokael_id, p.user_id, p.texto, p.media_url, p.topic,
                p.visibility, p.status, p.is_banned, p.ban_reason,
                p.is_sensitive, p.sensitive_reason, p.blur_for_minors,
                p.creator_banned, p.availability, p.created_by_banned_at,
                p.likes, p.reposts, p.comments_count, p.shard_id, p.created_at,
                u.handle, u.nome, u.avatar_url, u.is_banned AS user_is_banned
         FROM posts p
         LEFT JOIN users u ON u.id = p.user_id
         ORDER BY p.created_at DESC
         LIMIT 50`
      );

      const recentCache = await redis.lrange('sokael:recent_posts_cache', 0, 49);
      const recentParsed = recentCache.map(item => JSON.parse(item));

      const mapById = new Map();
      for (const item of [...recentParsed, ...rows]) {
        if (item && item.id && !mapById.has(item.id)) {
          mapById.set(item.id, {
            ...item,
            sokael_id: item.sokael_id || buildSokaelPostId(item.id),
            creator_banned: Boolean(item.creator_banned || item.user_is_banned)
          });
        }
      }

      const merged = Array.from(mapById.values())
        .sort((a, b) => new Date(b.created_at).getTime() - new Date(a.created_at).getTime())
        .slice(0, 50);

      const likeKeys = merged.map(p => `post:${p.id}:likes`);
      const commentKeys = merged.map(p => `post:${p.id}:comments_count`);

      const [likeValues, commentValues] = await Promise.all([
        likeKeys.length > 0 ? redis.mget(...likeKeys) : Promise.resolve([]),
        commentKeys.length > 0 ? redis.mget(...commentKeys) : Promise.resolve([])
      ]);

      basePosts = merged.map((post, idx) => {
        const rawLike = likeValues[idx];
        const likesVal = rawLike !== null && rawLike !== undefined
          ? Math.max(0, Number(rawLike) || 0)
          : Math.max(0, Number(post.likes || 0));

        const rawCmt = commentValues[idx];
        const commentsVal = rawCmt !== null && rawCmt !== undefined
          ? Math.max(0, Number(rawCmt) || 0)
          : Math.max(0, Number(post.comments_count || 0));

        return {
          ...post,
          sokael_id: post.sokael_id || buildSokaelPostId(post.id),
          likes: likesVal,
          comments_count: commentsVal
        };
      });

      await redis.set(cacheKey, JSON.stringify(basePosts), 'EX', cacheTtlSec);
    }

    const filteredPosts = basePosts
      .filter(p => {
        const st = String(p.status || 'active').toLowerCase();
        const av = String(p.availability || 'available').toLowerCase();
        if (Boolean(p.is_banned)) return false;
        if (st === 'banned' || st === 'deleted') return false;
        if (av === 'removed') return false;
        return true;
      })
      .map(p => shapePostForViewer(p, viewer.is_adult, survivalMode));

    return res.json({
      ok: true,
      cached: Boolean(cachedRaw),
      survivalMode,
      posts: filteredPosts
    });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/search', async (req, res) => {
  try {
    const viewer = await getViewerContext(req);
    const survivalMode = await getSurvivalMode();
    if (survivalMode) {
      return res.status(503).json({
        ok: false,
        survivalMode: true,
        error: 'Busca pausada temporariamente no modo sobrevivencia.'
      });
    }

    const q = String(req.query.q || '').trim();
    if (!q) {
      return res.json({ ok: true, hits: [], trending: await getTrendingTopics() });
    }

    const nowSec = Math.floor(Date.now() / 1000);
    const hourBucket = Math.floor(nowSec / 3600);
    await redis.zincrby(`sokael:trending:${hourBucket}`, 1, q.toLowerCase());
    await redis.expire(`sokael:trending:${hourBucket}`, 7200);

    let hits = [];
    if (meili) {
      try {
        const index = meili.index('posts');
        const searchRes = await index.search(q, { limit: 30 });
        hits = searchRes.hits || [];
      } catch {
        hits = [];
      }
    }

    const filteredHits = hits
      .filter(h => {
        const st = String(h.status || 'active').toLowerCase();
        const av = String(h.availability || 'available').toLowerCase();
        if (Boolean(h.is_banned)) return false;
        if (st === 'banned' || st === 'deleted') return false;
        if (av === 'removed') return false;
        return true;
      })
      .map(h => {
        const internalId = String(h.id || '');
        const sokaelId = String(h.sokael_id || buildSokaelPostId(internalId));
        return {
          ...h,
          id: internalId,
          sokael_id: sokaelId,
          creator_banned: Boolean(h.creator_banned),
          availability: h.creator_banned ? 'unavailable' : (h.availability || 'available')
        };
      });

    return res.json({
      ok: true,
      query: q,
      hits: filteredHits,
      trending: await getTrendingTopics()
    });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

async function getTrendingTopics() {
  const nowSec = Math.floor(Date.now() / 1000);
  const currentBucket = `sokael:trending:${Math.floor(nowSec / 3600)}`;
  const prevBucket = `sokael:trending:${Math.floor(nowSec / 3600) - 1}`;

  const currentItems = await redis.zrevrange(currentBucket, 0, 9, 'WITHSCORES');
  const prevItems = await redis.zrevrange(prevBucket, 0, 9, 'WITHSCORES');

  const scoreMap = new Map();
  for (let i = 0; i < currentItems.length; i += 2) {
    scoreMap.set(currentItems[i], (scoreMap.get(currentItems[i]) || 0) + Number(currentItems[i + 1] || 0));
  }
  for (let i = 0; i < prevItems.length; i += 2) {
    scoreMap.set(prevItems[i], (scoreMap.get(prevItems[i]) || 0) + Number(prevItems[i + 1] || 0) * 0.5);
  }

  return Array.from(scoreMap.entries())
    .sort((a, b) => b[1] - a[1])
    .slice(0, 10)
    .map(([topic, count]) => ({ topic, count: Math.round(count) }));
}

app.listen(PORT, () => {
  console.log(`API SoKael rodando na porta ${PORT}`);
});
