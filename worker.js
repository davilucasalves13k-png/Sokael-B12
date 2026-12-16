import 'dotenv/config';
import crypto from 'crypto';
import http from 'http';
import { Pool } from 'pg';
import Redis from 'ioredis';
import { Worker, Queue } from 'bullmq';
import { MeiliSearch } from 'meilisearch';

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
const workerConnection = new Redis(redisUrl, { maxRetriesPerRequest: null });

const mainQueue = new Queue('sokael-events', {
  connection: new Redis(redisUrl, { maxRetriesPerRequest: null })
});

const dlqQueue = new Queue('sokael-events-dlq', {
  connection: new Redis(redisUrl, { maxRetriesPerRequest: null })
});

const meili = process.env.MEILI_HOST
  ? new MeiliSearch({
      host: process.env.MEILI_HOST,
      apiKey: process.env.MEILI_API_KEY || ''
    })
  : null;

const COMMENT_REDIS_KEY = 'sokael:comment_buffer';
const LIKE_INSERT_REDIS_KEY = 'sokael:like_insert_buffer';
const LIKE_DELETE_REDIS_KEY = 'sokael:like_delete_buffer';

let processedJobsCount = 0;
let flushingComments = false;
let flushingLikesBatch = false;

function markJobProcessed() {
  processedJobsCount += 1;
  if (processedJobsCount % 100 === 0) {
    console.log(`Jobs processados: ${processedJobsCount}`);
  }
}

function computeShardId(handle = '') {
  const clean = String(handle).replace(/^@/, '').trim().toLowerCase() || 'anon';
  const digest = crypto.createHash('sha256').update(clean).digest();
  return digest.readUInt32BE(0) % 10;
}

async function isSurvivalMode() {
  try {
    const counts = await mainQueue.getJobCounts('waiting', 'delayed');
    const waitingTotal = (counts.waiting || 0) + (counts.delayed || 0);
    return waitingTotal > 100000;
  } catch {
    return false;
  }
}

async function handleCreatePost(data) {
  const shardId = Number.isInteger(data.shard_id)
    ? data.shard_id
    : computeShardId(data.handle || data.user_id);

  const handle = String(data.handle || data.user_id || 'usuario').trim();
  const nome = String(data.nome || handle).trim();

  await pgPool.query(
    `INSERT INTO users (id, handle, nome, avatar_url, shard_id)
     VALUES ($1, $2, $3, $4, $5)
     ON CONFLICT (id) DO UPDATE
       SET handle = EXCLUDED.handle,
           nome = EXCLUDED.nome,
           shard_id = EXCLUDED.shard_id`,
    [data.user_id, handle, nome, data.avatar_url || null, shardId]
  );

  await pgPool.query(
    `INSERT INTO posts (id, user_id, texto, media_url, topic, likes, reposts, comments_count, shard_id, created_at)
     VALUES ($1, $2, $3, $4::jsonb, $5, 0, 0, 0, $6, $7)
     ON CONFLICT (id) DO NOTHING`,
    [
      data.id,
      data.user_id,
      data.texto || '',
      data.media_url ? JSON.stringify(data.media_url) : null,
      data.topic || 'geral',
      shardId,
      data.created_at || new Date().toISOString()
    ]
  );

  await redis.set(`post:${data.id}:likes`, '0', 'NX');
  await redis.set(`post:${data.id}:comments_count`, '0', 'NX');

  const survival = await isSurvivalMode();
  if (!survival && meili) {
    try {
      await meili.index('posts').addDocuments([
        {
          id: data.id,
          user_id: data.user_id,
          handle,
          nome,
          texto: data.texto || '',
          topic: data.topic || 'geral',
          shard_id: shardId,
          created_at: data.created_at || new Date().toISOString()
        }
      ]);
    } catch (err) {
      console.error('Erro ao indexar post no Meilisearch:', err.message);
    }
  }

  return { ok: true, postId: data.id };
}

async function handleLikeEvent(data) {
  const postId = String(data.postId || '').trim();
  const userId = String(data.userId || '').trim();
  const action = data.action === 'unlike' ? 'unlike' : 'like';
  const ts = Number(data.timestamp || Date.now());

  if (!postId || !userId) {
    return { ignored: true };
  }

  const cancelledTs = await redis.get(`sokael:cancelled_like:${userId}:${postId}`);
  if (cancelledTs && Math.abs(ts - Number(cancelledTs)) <= 5000) {
    return { discarded: true, reason: 'like_unlike_5s' };
  }

  const delta = Number(data.delta !== undefined ? data.delta : action === 'like' ? 1 : -1);
  await redis.incrby(`sokael:pending_like_delta:${postId}`, delta);
  await redis.sadd('sokael:dirty_like_posts', postId);

  const pairPayload = JSON.stringify({ postId, userId });
  if (action === 'like') {
    await redis.rpush(LIKE_INSERT_REDIS_KEY, pairPayload);
  } else {
    await redis.rpush(LIKE_DELETE_REDIS_KEY, pairPayload);
  }

  const survival = await isSurvivalMode();
  const batchLimit = survival ? 2000 : 500;
  const insertLen = await redis.llen(LIKE_INSERT_REDIS_KEY);
  const deleteLen = await redis.llen(LIKE_DELETE_REDIS_KEY);

  if (insertLen >= batchLimit || deleteLen >= batchLimit) {
    await flushLikesRowsBatch(batchLimit);
  }

  return { ok: true };
}

async function popBatchFromRedisList(listKey, maxItems) {
  const items = [];
  for (let i = 0; i < maxItems; i++) {
    const raw = await redis.lpop(listKey);
    if (!raw) break;
    try {
      items.push(JSON.parse(raw));
    } catch {
      // ignora payload malformado
    }
  }
  return items;
}

async function flushLikesRowsBatch(customLimit = null) {
  if (flushingLikesBatch) return;
  flushingLikesBatch = true;

  try {
    const survival = await isSurvivalMode();
    const limit = customLimit || (survival ? 2000 : 500);

    const inserts = await popBatchFromRedisList(LIKE_INSERT_REDIS_KEY, limit);
    const deletes = await popBatchFromRedisList(LIKE_DELETE_REDIS_KEY, limit);

    if (inserts.length === 0 && deletes.length === 0) return;

    const client = await pgPool.connect();
    try {
      await client.query('BEGIN');

      if (inserts.length > 0) {
        const uniqueInserts = new Map();
        for (const item of inserts) {
          if (item.postId && item.userId) {
            uniqueInserts.set(`${item.postId}::${item.userId}`, item);
          }
        }
        const rowsToInsert = Array.from(uniqueInserts.values());
        if (rowsToInsert.length > 0) {
          const placeholders = [];
          const params = [];
          for (let i = 0; i < rowsToInsert.length; i++) {
            const idx = i * 2;
            placeholders.push(`($${idx + 1}, $${idx + 2})`);
            params.push(rowsToInsert[i].postId, rowsToInsert[i].userId);
          }
          await client.query(
            `INSERT INTO likes (post_id, user_id)
             VALUES ${placeholders.join(', ')}
             ON CONFLICT (post_id, user_id) DO NOTHING`,
            params
          );
        }
      }

      if (deletes.length > 0) {
        const postIds = [];
        const userIds = [];
        for (const item of deletes) {
          if (item.postId && item.userId) {
            postIds.push(item.postId);
            userIds.push(item.userId);
          }
        }
        if (postIds.length > 0) {
          await client.query(
            `DELETE FROM likes AS l
             USING UNNEST($1::text[], $2::text[]) AS t(post_id, user_id)
             WHERE l.post_id = t.post_id AND l.user_id = t.user_id`,
            [postIds, userIds]
          );
        }
      }

      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK');
      for (const item of inserts.reverse()) {
        await redis.lpush(LIKE_INSERT_REDIS_KEY, JSON.stringify(item));
      }
      for (const item of deletes.reverse()) {
        await redis.lpush(LIKE_DELETE_REDIS_KEY, JSON.stringify(item));
      }
      console.error('Erro ao gravar lote de likes no Postgres:', err.message);
    } finally {
      client.release();
    }
  } finally {
    flushingLikesBatch = false;
  }
}

async function consolidateLikesCounterBatch() {
  try {
    const dirtyIds = await redis.smembers('sokael:dirty_like_posts');
    for (const postId of dirtyIds) {
      const deltaRaw = await redis.getdel(`sokael:pending_like_delta:${postId}`);
      await redis.srem('sokael:dirty_like_posts', postId);
      const totalDelta = Number(deltaRaw || 0);
      if (totalDelta !== 0) {
        await pgPool.query(
          `UPDATE posts
           SET likes = GREATEST(0, likes + $1)
           WHERE id = $2`,
          [totalDelta, postId]
        );
      }
    }
  } catch (err) {
    console.error('Erro ao consolidar contador de curtidas:', err.message);
  }
}

async function flushCommentsFromRedis() {
  if (flushingComments) return;
  flushingComments = true;

  try {
    const survival = await isSurvivalMode();
    const batchLimit = survival ? 2000 : 500;
    const batch = await popBatchFromRedisList(COMMENT_REDIS_KEY, batchLimit);
    if (batch.length === 0) return;

    const valuesSql = [];
    const params = [];
    const countByPost = new Map();

    for (let i = 0; i < batch.length; i++) {
      const c = batch[i];
      const baseIdx = i * 5;
      valuesSql.push(`($${baseIdx + 1}, $${baseIdx + 2}, $${baseIdx + 3}, $${baseIdx + 4}, $${baseIdx + 5})`);
      params.push(
        c.id,
        c.post_id,
        c.user_id,
        String(c.texto || '').slice(0, 280),
        c.created_at || new Date().toISOString()
      );
      countByPost.set(c.post_id, (countByPost.get(c.post_id) || 0) + 1);
    }

    const client = await pgPool.connect();
    try {
      await client.query('BEGIN');

      await client.query(
        `INSERT INTO comments (id, post_id, user_id, texto, created_at)
         VALUES ${valuesSql.join(', ')}
         ON CONFLICT (id) DO NOTHING`,
        params
      );

      for (const [postId, addedCount] of countByPost.entries()) {
        await client.query(
          `UPDATE posts
           SET comments_count = GREATEST(0, comments_count + $1)
           WHERE id = $2`,
          [addedCount, postId]
        );
      }

      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK');
      for (const item of batch.reverse()) {
        await redis.lpush(COMMENT_REDIS_KEY, JSON.stringify(item));
      }
      console.error('Erro ao inserir lote de comentarios do Redis:', err.message);
    } finally {
      client.release();
    }
  } finally {
    flushingComments = false;
  }
}

async function handleCommentBatchJob(data) {
  await redis.rpush(COMMENT_REDIS_KEY, JSON.stringify(data));
  const survival = await isSurvivalMode();
  const batchLimit = survival ? 2000 : 500;
  const currentLen = await redis.llen(COMMENT_REDIS_KEY);
  if (currentLen >= batchLimit) {
    await flushCommentsFromRedis();
  }
  return { queuedInRedisBuffer: true };
}

const sokaelWorker = new Worker(
  'sokael-events',
  async (job) => {
    const data = job.data || {};
    let result;

    if (job.name === 'create_post') {
      result = await handleCreatePost(data);
    } else if (job.name === 'like_event') {
      result = await handleLikeEvent(data);
    } else if (job.name === 'comment_batch') {
      result = await handleCommentBatchJob(data);
    } else {
      result = { ignored: true };
    }

    markJobProcessed();
    return result;
  },
  {
    connection: workerConnection,
    concurrency: 20,
    settings: {
      backoffStrategy: () => 500
    }
  }
);

sokaelWorker.on('failed', async (job, err) => {
  const attemptsMade = job?.attemptsMade || 0;
  if (job && attemptsMade >= 3) {
    try {
      await dlqQueue.add(
        'dead_letter',
        {
          originalJobName: job.name,
          originalJobId: job.id,
          data: job.data,
          error: err?.message || 'Erro desconhecido',
          failedAt: new Date().toISOString()
        },
        {
          removeOnComplete: 1000,
          removeOnFail: 1000
        }
      );
      console.error(`Job ${job.id} (${job.name}) movido para DLQ apos 3 tentativas.`);
    } catch (dlqErr) {
      console.error('Falha ao enviar para DLQ:', dlqErr.message);
    }
  }
});

let likeTimer = null;
async function scheduleLikeLoop() {
  await consolidateLikesCounterBatch();
  await flushLikesRowsBatch();
  const survival = await isSurvivalMode();
  const nextDelayMs = survival ? 30000 : 10000;
  likeTimer = setTimeout(scheduleLikeLoop, nextDelayMs);
}

const commentTimer = setInterval(flushCommentsFromRedis, 5000);

scheduleLikeLoop();
console.log('Worker SoKael rodando');

// Porta fake só pra o Render não reclamar - Web Service grátis
const PORT = process.env.PORT || 10000;
http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('Worker SoKael rodando');
}).listen(PORT, () => {
  console.log(`Worker ouvindo na porta ${PORT} (só pra Render)`);
});

process.on('SIGTERM', async () => {
  clearTimeout(likeTimer);
  clearInterval(commentTimer);
  await flushCommentsFromRedis();
  await consolidateLikesCounterBatch();
  await flushLikesRowsBatch(2000);
  await sokaelWorker.close();
  await pgPool.end();
  process.exit(0);
});
