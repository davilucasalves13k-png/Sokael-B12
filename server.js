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
import { S3Client, PutObjectCommand } from '@aws-sdk/client-s3';
import { MeiliSearch } from 'meilisearch';

const app = express();
const PORT = Number(process.env.PORT || 3000);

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

const r2Client = new S3Client({
  region: process.env.S3_REGION || 'auto',
  endpoint: process.env.S3_ENDPOINT,
  forcePathStyle: process.env.S3_FORCE_PATH_STYLE === 'true',
  credentials: {
    accessKeyId: process.env.S3_ACCESS_KEY || '',
    secretAccessKey: process.env.S3_SECRET_KEY || ''
  }
});

const bucketName = process.env.S3_BUCKET || 'sokael-media';
const publicMediaBase = String(process.env.S3_PUBLIC_URL || '').replace(/\/$/, '');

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

    const secret = process.env.BETTER_AUTH_SECRET || process.env.AUTH_SECRET;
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

async function processPhotoVariantsFromFile(file, postId, survivalMode) {
  if (file.size > 2 * 1024 * 1024) {
    throw new Error('Foto excede 2MB apos compressao.');
  }

  const thumbBuf = await sharp(file.path)
    .resize(120, 120, { fit: 'cover' })
    .blur(8)
    .jpeg({ quality: 45 })
    .toBuffer();

  const feedBuf = await sharp(file.path)
    .resize(900, null, { withoutEnlargement: true })
    .jpeg({ quality: 75 })
    .toBuffer();

  const fullBuf = survivalMode
    ? feedBuf
    : await sharp(file.path)
        .resize(1600, null, { withoutEnlargement: true })
        .jpeg({ quality: 82 })
        .toBuffer();

  const variants = [
    { key: `posts/${postId}/thumb.jpg`, body: thumbBuf },
    { key: `posts/${postId}/feed.jpg`, body: feedBuf },
    { key: `posts/${postId}/full.jpg`, body: fullBuf }
  ];

  const urls = {};
  const fields = ['thumb', 'feed', 'full'];

  for (let i = 0; i < variants.length; i++) {
    const v = variants[i];
    await r2Client.send(
      new PutObjectCommand({
        Bucket: bucketName,
        Key: v.key,
        Body: v.body,
        ContentType: 'image/jpeg'
      })
    );
    urls[fields[i]] = publicMediaBase ? `${publicMediaBase}/${v.key}` : v.key;
  }

  return urls;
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
    const key = `posts/${postId}/video.${ext}`;
    const stream = fs.createReadStream(file.path);

    await r2Client.send(
      new PutObjectCommand({
        Bucket: bucketName,
        Key: key,
        Body: stream,
        ContentLength: file.size,
        ContentType: mime
      })
    );

    return {
      type: 'video',
      url: publicMediaBase ? `${publicMediaBase}/${key}` : key,
      maxDurationSec: 30
    };
  }

  if (mime.startsWith('audio/')) {
    const ext = mime.includes('ogg') ? 'ogg' : 'mp3';
    const key = `posts/${postId}/audio.${ext}`;
    const stream = fs.createReadStream(file.path);

    await r2Client.send(
      new PutObjectCommand({
        Bucket: bucketName,
        Key: key,
        Body: stream,
        ContentLength: file.size,
        ContentType: mime
      })
    );

    return {
      type: 'audio',
      url: publicMediaBase ? `${publicMediaBase}/${key}` : key,
      maxDurationSec: 60
    };
  }

  throw new Error('Tipo de arquivo nao suportado.');
}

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
    const createdAt = new Date().toISOString();

    let mediaPayload = null;
    if (files.length > 0) {
      const uploadedList = [];
      for (const f of files.slice(0, 8)) {
        const up = await uploadStreamMediaFromFile(f, postId, survivalMode);
        uploadedList.push(up);
      }
      mediaPayload = uploadedList.length === 1 ? uploadedList[0] : { type: 'gallery', items: uploadedList };
    }

    cleanupTempFiles(files);

    const optimisticPost = {
      id: postId,
      user_id: req.authUser.id,
      handle: req.authUser.handle,
      nome: req.authUser.nome,
      texto,
      media_url: mediaPayload,
      topic,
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

app.get('/feed', async (_req, res) => {
  try {
    const survivalMode = await getSurvivalMode();
    const cacheTtlSec = survivalMode ? 300 : 30;
    const cacheKey = 'sokael:feed_cache:v1';

    const cachedRaw = await redis.get(cacheKey);
    if (cachedRaw) {
      const parsed = JSON.parse(cachedRaw);
      return res.json({
        ok: true,
        cached: true,
        survivalMode,
        posts: parsed.map(p => ({
          ...p,
          likesFormatted: formatCounterDisplay(p.likes, survivalMode),
          commentsCountFormatted: formatCounterDisplay(p.comments_count, survivalMode)
        }))
      });
    }

    const { rows } = await pgPool.query(
      `SELECT p.id, p.user_id, p.texto, p.media_url, p.topic, p.likes, p.reposts, p.comments_count, p.shard_id, p.created_at,
              u.handle, u.nome, u.avatar_url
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
        mapById.set(item.id, item);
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

    const enriched = merged.map((post, idx) => {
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
        likes: likesVal,
        comments_count: commentsVal,
        likesFormatted: formatCounterDisplay(likesVal, survivalMode),
        commentsCountFormatted: formatCounterDisplay(commentsVal, survivalMode)
      };
    });

    await redis.set(cacheKey, JSON.stringify(enriched), 'EX', cacheTtlSec);

    return res.json({
      ok: true,
      cached: false,
      survivalMode,
      posts: enriched
    });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err.message });
  }
});

app.get('/search', async (req, res) => {
  try {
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

    return res.json({
      ok: true,
      query: q,
      hits,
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
