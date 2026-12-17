require('dotenv').config();

const express = require('express');
const http = require('http');
const cors = require('cors');
const jwt = require('jsonwebtoken');
const { Server } = require('socket.io');
const admin = require('firebase-admin');
const { Pool } = require('pg');
const crypto = require('crypto');

const JWT_SECRET = process.env.JWT_SECRET || 'sokael_b12_secret_key_2026';
const PORT = process.env.PORT || 3000;
const OPENAI_API_KEY = process.env.OPENAI_API_KEY || '';
const CLOUDINARY_CLOUD_NAME = process.env.CLOUDINARY_CLOUD_NAME || '';
const CLOUDINARY_API_KEY = process.env.CLOUDINARY_API_KEY || '';
const CLOUDINARY_API_SECRET = process.env.CLOUDINARY_API_SECRET || '';

// ============================================================================
// 1. CONEXÃO FIREBASE FIRESTORE (POSTS, USUÁRIOS, CONFIGURAÇÕES, DMS, FOLLOWS)
// ============================================================================
let firestore = null;
try {
  const rawServiceAccount = process.env.FIREBASE_SERVICE_ACCOUNT;
  if (!rawServiceAccount) {
    throw new Error('FIREBASE_SERVICE_ACCOUNT ausente');
  }
  const serviceAccount =
    typeof rawServiceAccount === 'string'
      ? JSON.parse(rawServiceAccount)
      : rawServiceAccount;

  if (serviceAccount.private_key && typeof serviceAccount.private_key === 'string') {
    serviceAccount.private_key = serviceAccount.private_key.replace(/\\n/g, '\n');
  }

  if (!admin.apps.length) {
    admin.initializeApp({
      credential: admin.credential.cert(serviceAccount),
    });
  }
  firestore = admin.firestore();
  console.log('[Sokael] Firestore conectado');
} catch (err) {
  firestore = null;
  console.log('[Sokael] Firestore off', err && err.message ? `- ${err.message}` : '');
}

// ============================================================================
// 2. CONEXÃO POSTGRESQL NEON (POST_ID + INFORMAÇÕES / CONTADORES DO POST)
// ============================================================================
let pgPool = null;
const memoryFallback = {
  postInfo: new Map(),
  postLikes: new Set(),
  postComments: new Map(),
  postEdicoes: [],
  postSalvos: new Set(),
  postReposts: new Set(),
  postCompartilhados: new Map(),
  postLeituras: new Set(),
  denuncias: [],
};

if (process.env.DATABASE_URL) {
  pgPool = new Pool({
    connectionString: process.env.DATABASE_URL,
    ssl: { rejectUnauthorized: false },
  });
  pgPool.on('error', (err) => {
    console.log('[Sokael] Neon pool error:', err.message);
  });
} else {
  console.log('[Sokael] Neon off');
}

// ============================================================================
// 3. CACHE EM MEMÓRIA (ÚLTIMOS 100 POSTS + USUÁRIOS)
// ============================================================================
const memoryStore = {
  users: new Map(),
  posts: new Map(),
};

function cachePost(post) {
  if (!post || !post.id) return;
  if (memoryStore.posts.has(post.id)) {
    memoryStore.posts.delete(post.id);
  }
  memoryStore.posts.set(post.id, post);
  while (memoryStore.posts.size > 100) {
    const oldestKey = memoryStore.posts.keys().next().value;
    memoryStore.posts.delete(oldestKey);
  }
}

async function loadRecentPostsToCache() {
  if (!firestore) return;
  try {
    const snap = await firestore
      .collection('posts')
      .orderBy('created_at', 'desc')
      .limit(100)
      .get();

    memoryStore.posts.clear();
    const docs = [];
    snap.forEach((doc) => {
      docs.push(doc.data());
    });
    docs.reverse().forEach((p) => cachePost(p));
    console.log(`[Sokael] Cache carregado com ${memoryStore.posts.size} posts recentes`);
  } catch (err) {
    console.log('[Sokael] Erro ao carregar cache de posts:', err.message);
  }
}

// ============================================================================
// 4. INICIALIZAÇÃO DE TABELAS NO POSTGRESQL NEON
// ============================================================================
async function initNeonTables() {
  if (!pgPool) return;
  const queries = [
    `CREATE TABLE IF NOT EXISTS post_info (
      post_id TEXT PRIMARY KEY,
      likes INT DEFAULT 0,
      comentarios INT DEFAULT 0,
      republicados INT DEFAULT 0,
      salvos INT DEFAULT 0,
      compartilhados INT DEFAULT 0,
      leituras INT DEFAULT 0,
      atualizado_em TIMESTAMP DEFAULT NOW()
    )`,
    `CREATE TABLE IF NOT EXISTS post_likes (
      post_id TEXT,
      user_id TEXT,
      PRIMARY KEY (post_id, user_id)
    )`,
    `CREATE TABLE IF NOT EXISTS post_comments (
      id TEXT PRIMARY KEY,
      post_id TEXT,
      user_id TEXT,
      handle TEXT,
      texto TEXT,
      created_at TEXT
    )`,
    `CREATE TABLE IF NOT EXISTS post_edicoes (
      id TEXT PRIMARY KEY,
      post_id TEXT,
      texto_antigo TEXT,
      texto_novo TEXT,
      foto_antiga TEXT,
      foto_nova TEXT,
      audio_antigo TEXT,
      audio_novo TEXT,
      edited_at TEXT
    )`,
    `CREATE TABLE IF NOT EXISTS post_salvos (
      post_id TEXT,
      user_id TEXT,
      PRIMARY KEY (post_id, user_id)
    )`,
    `CREATE TABLE IF NOT EXISTS post_reposts (
      post_id TEXT,
      user_id TEXT,
      PRIMARY KEY (post_id, user_id)
    )`,
    `CREATE TABLE IF NOT EXISTS post_leituras (
      post_id TEXT,
      user_id TEXT,
      dia TEXT,
      PRIMARY KEY (post_id, user_id, dia)
    )`,
    `CREATE TABLE IF NOT EXISTS denuncias (
      id TEXT PRIMARY KEY,
      post_id TEXT,
      user_id TEXT,
      motivo TEXT,
      created_at TEXT
    )`,
  ];

  for (const sql of queries) {
    await pgPool.query(sql);
  }
  console.log('[Sokael] Tabelas Neon verificadas/criadas');
}

// ============================================================================
// 5. HELPERS NEON / MEMÓRIA PARA POST_INFO
// ============================================================================
function defaultPostInfo(postId) {
  return {
    post_id: String(postId),
    likes: 0,
    comentarios: 0,
    republicados: 0,
    salvos: 0,
    compartilhados: 0,
    leituras: 0,
    atualizado_em: new Date().toISOString(),
  };
}

async function ensurePostInfo(postId) {
  const id = String(postId);
  if (!pgPool) {
    if (!memoryFallback.postInfo.has(id)) {
      memoryFallback.postInfo.set(id, defaultPostInfo(id));
    }
    return memoryFallback.postInfo.get(id);
  }
  await pgPool.query(
    `INSERT INTO post_info (post_id) VALUES ($1) ON CONFLICT (post_id) DO NOTHING`,
    [id]
  );
  const res = await pgPool.query(`SELECT * FROM post_info WHERE post_id = $1`, [id]);
  return res.rows[0] || defaultPostInfo(id);
}

async function getStatsForIds(ids) {
  const cleanIds = Array.from(
    new Set((Array.isArray(ids) ? ids : []).map((x) => String(x || '').trim()).filter(Boolean))
  );
  if (cleanIds.length === 0) return {};

  if (!pgPool) {
    const result = {};
    for (const id of cleanIds) {
      const info = await ensurePostInfo(id);
      result[id] = {
        likes: Number(info.likes || 0),
        comentarios: Number(info.comentarios || 0),
        republicados: Number(info.republicados || 0),
        salvos: Number(info.salvos || 0),
        compartilhados: Number(info.compartilhados || 0),
        leituras: Number(info.leituras || 0),
        atualizado_em: info.atualizado_em,
      };
    }
    return result;
  }

  // Garante que todos os IDs existam em post_info
  for (const id of cleanIds) {
    await pgPool.query(
      `INSERT INTO post_info (post_id) VALUES ($1) ON CONFLICT (post_id) DO NOTHING`,
      [id]
    );
  }

  const res = await pgPool.query(
    `SELECT * FROM post_info WHERE post_id = ANY($1::text[])`,
    [cleanIds]
  );

  const map = {};
  for (const row of res.rows) {
    map[row.post_id] = {
      likes: Number(row.likes || 0),
      comentarios: Number(row.comentarios || 0),
      republicados: Number(row.republicados || 0),
      salvos: Number(row.salvos || 0),
      compartilhados: Number(row.compartilhados || 0),
      leituras: Number(row.leituras || 0),
      atualizado_em: row.atualizado_em,
    };
  }
  for (const id of cleanIds) {
    if (!map[id]) {
      map[id] = {
        likes: 0,
        comentarios: 0,
        republicados: 0,
        salvos: 0,
        compartilhados: 0,
        leituras: 0,
        atualizado_em: new Date().toISOString(),
      };
    }
  }
  return map;
}

// ============================================================================
// 6. AUTENTICAÇÃO (decodeToken + middleware)
// ============================================================================
function decodeToken(authHeaderOrToken) {
  if (!authHeaderOrToken) return null;
  let raw = String(authHeaderOrToken).trim();
  if (raw.toLowerCase().startsWith('bearer ')) {
    raw = raw.slice(7).trim();
  }
  if (!raw || raw === 'guest' || raw === 'null' || raw === 'undefined') {
    return null;
  }

  // 1) Tenta JWT válido
  try {
    const decoded = jwt.verify(raw, JWT_SECRET);
    if (decoded && (decoded.userId || decoded.id || decoded.sub)) {
      return {
        userId: String(decoded.userId || decoded.id || decoded.sub),
        handle: decoded.handle || null,
        name: decoded.name || null,
      };
    }
  } catch (_) {
    // Fallback para base64 se não for JWT assinado
  }

  // 2) Fallback base64 (aceita JSON base64 ou "userId:handle" em base64)
  try {
    const normalized = raw.replace(/-/g, '+').replace(/_/g, '/');
    const padLen = (4 - (normalized.length % 4)) % 4;
    const padded = normalized + '='.repeat(padLen);
    const decodedStr = Buffer.from(padded, 'base64').toString('utf8');

    if (decodedStr.startsWith('{')) {
      const obj = JSON.parse(decodedStr);
      const uid = obj.userId || obj.id || obj.uid || obj.sub;
      if (uid) {
        return {
          userId: String(uid),
          handle: obj.handle || null,
          name: obj.name || null,
        };
      }
    } else if (decodedStr.includes(':')) {
      const [uid, handle] = decodedStr.split(':');
      if (uid) {
        return {
          userId: String(uid.trim()),
          handle: handle ? String(handle.trim()) : null,
          name: null,
        };
      }
    } else if (/^[a-zA-Z0-9_-]{3,80}$/.test(decodedStr.trim())) {
      return {
        userId: decodedStr.trim(),
        handle: null,
        name: null,
      };
    }
  } catch (_) {
    // Ignora falha de base64
  }

  return null;
}

function requireAuth(req, res, next) {
  const header = req.headers.authorization || req.query.token || req.body?.token || '';
  const user = decodeToken(header);
  if (!user || !user.userId) {
    return res.status(401).json({ ok: false, error: 'Autenticação obrigatória' });
  }
  req.authUser = user;
  next();
}

function optionalAuth(req, _res, next) {
  const header = req.headers.authorization || req.query.token || req.body?.token || '';
  req.authUser = decodeToken(header);
  next();
}

// ============================================================================
// 7. HELPERS DE USUÁRIO NO FIRESTORE + CACHE
// ============================================================================
async function getOrCreateUser(userId, fallbackHandle = null, fallbackName = null) {
  const id = String(userId);
  const now = new Date().toISOString();

  if (!firestore) {
    if (!memoryStore.users.has(id)) {
      memoryStore.users.set(id, {
        id,
        handle: fallbackHandle || `user_${id.slice(0, 6)}`,
        name: fallbackName || fallbackHandle || `Usuário ${id.slice(0, 6)}`,
        avatar_url: null,
        bio: '',
        tema: 'dark',
        notificacoes: true,
        conta_privada: false,
        idioma: 'pt',
        versao: '1.2',
        banido: false,
        tentativas_bloqueadas: 0,
        seguidores: [],
        created_at: now,
        updated_at: now,
      });
    }
    return memoryStore.users.get(id);
  }

  const ref = firestore.collection('users').doc(id);
  const snap = await ref.get();
  if (!snap.exists) {
    const newUser = {
      id,
      handle: fallbackHandle || `user_${id.slice(0, 6)}`,
      name: fallbackName || fallbackHandle || `Usuário ${id.slice(0, 6)}`,
      avatar_url: null,
      bio: '',
      tema: 'dark',
      notificacoes: true,
      conta_privada: false,
      idioma: 'pt',
      versao: '1.2',
      banido: false,
      tentativas_bloqueadas: 0,
      seguidores: [],
      created_at: now,
      updated_at: now,
    };
    await ref.set(newUser, { merge: true });
    memoryStore.users.set(id, newUser);
    return newUser;
  }

  const data = snap.data();
  const normalized = {
    id,
    handle: data.handle || fallbackHandle || `user_${id.slice(0, 6)}`,
    name: data.name || fallbackName || data.handle || `Usuário ${id.slice(0, 6)}`,
    avatar_url: data.avatar_url || null,
    bio: data.bio || '',
    tema: data.tema === 'light' ? 'light' : 'dark',
    notificacoes: typeof data.notificacoes === 'boolean' ? data.notificacoes : true,
    conta_privada: typeof data.conta_privada === 'boolean' ? data.conta_privada : false,
    idioma: data.idioma || 'pt',
    versao: data.versao || '1.2',
    banido: Boolean(data.banido),
    tentativas_bloqueadas: Number(data.tentativas_bloqueadas || 0),
    seguidores: Array.isArray(data.seguidores) ? data.seguidores : [],
    created_at: data.created_at || now,
    updated_at: data.updated_at || now,
  };
  memoryStore.users.set(id, normalized);
  return normalized;
}

// ============================================================================
// 8. MODERAÇÃO COM IA (TEXTO, FOTO, ÁUDIO) + LIMPEZA CLOUDINARY
// ============================================================================
const BLOCKED_TERMS_PT_EN = [
  // Xingamentos / ofensas
  'idiota', 'imbecil', 'otario', 'otário', 'lixo', 'merda', 'porra', 'caralho',
  'fdp', 'arrombado', 'desgraca', 'desgraça', 'vagabundo', 'safado', 'babaca',
  'idiot', 'moron', 'dumbass', 'asshole', 'bitch', 'bastard', 'shit', 'fuck',
  // Racismo / xenofobia
  'macaco', 'preto imundo', 'racista', 'nazista', 'nazi', 'kkk', 'nigger', 'nigga',
  'chink', 'spic', 'wetback', 'white power',
  // Homofobia / transfobia
  'viado', 'bicha', 'sapatão', 'sapatao', 'traveco', 'faggot', 'dyke', 'tranny',
  // Ameaça / violência / gore
  'vou te matar', 'te mato', 'matar voce', 'matar você', 'morte a', 'estupro',
  'estuprar', 'degolar', 'decapitar', 'gore', 'kill you', 'rape', 'behead',
  // Sexual explícito
  'pornografia', 'porno', 'pornô', 'sexo explicito', 'sexo explícito', 'boquete',
  'buceta', 'rola', 'pica', 'porn', 'nsfw explicit', 'xxx',
  // Suicídio / automutilação
  'suicidio', 'suicídio', 'me matar', 'tirar minha vida', 'cortar os pulsos',
  'self harm', 'suicide', 'kill myself',
];

function normalizeForModeration(text) {
  return String(text || '')
    .toLowerCase()
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .replace(/0/g, 'o')
    .replace(/1/g, 'i')
    .replace(/3/g, 'e')
    .replace(/4/g, 'a')
    .replace(/5/g, 's')
    .replace(/7/g, 't')
    .replace(/[@$]/g, 'a')
    .replace(/[^a-z0-9\s]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
}

async function moderarTexto(texto) {
  const raw = String(texto || '').trim();
  if (!raw) {
    return { blocked: false, pendingAI: !OPENAI_API_KEY, motivo: null };
  }

  // Camada 1: lista bloqueada PT + EN
  const normalized = normalizeForModeration(raw);
  const words = new Set(normalized.split(' '));
  for (const term of BLOCKED_TERMS_PT_EN) {
    const normTerm = normalizeForModeration(term);
    if (!normTerm) continue;
    if (normTerm.includes(' ')) {
      if (normalized.includes(normTerm)) {
        return { blocked: true, pendingAI: false, motivo: `Termo proibido detectado (${term})` };
      }
    } else if (words.has(normTerm)) {
      return { blocked: true, pendingAI: false, motivo: `Termo proibido detectado (${term})` };
    }
  }

  // Camada 2: OpenAI Moderation API (se houver chave)
  if (!OPENAI_API_KEY) {
    return { blocked: false, pendingAI: true, motivo: null };
  }

  try {
    const resp = await fetch('https://api.openai.com/v1/moderations', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${OPENAI_API_KEY}`,
      },
      body: JSON.stringify({ input: raw }),
    });

    if (!resp.ok) {
      return { blocked: false, pendingAI: true, motivo: null };
    }

    const data = await resp.json();
    const result = data && data.results && data.results[0];
    if (result) {
      const scores = result.category_scores || {};
      const highScore =
        (scores.hate || 0) > 0.7 ||
        (scores['hate/threatening'] || 0) > 0.7 ||
        (scores.harassment || 0) > 0.7 ||
        (scores['harassment/threatening'] || 0) > 0.7 ||
        (scores.sexual || 0) > 0.7 ||
        (scores['sexual/minors'] || 0) > 0.7 ||
        (scores['self-harm'] || 0) > 0.7 ||
        (scores['self-harm/intent'] || 0) > 0.7 ||
        (scores['self-harm/instructions'] || 0) > 0.7 ||
        (scores.violence || 0) > 0.7 ||
        (scores['violence/graphic'] || 0) > 0.7;

      if (result.flagged === true || highScore) {
        return {
          blocked: true,
          pendingAI: false,
          motivo: 'Conteúdo sinalizado pela moderação de texto IA',
        };
      }
    }
    return { blocked: false, pendingAI: false, motivo: null };
  } catch (_) {
    return { blocked: false, pendingAI: true, motivo: null };
  }
}

async function moderarFoto(fotoUrl, fotoModeration = null) {
  if (!fotoUrl) {
    return { blocked: false, pendingAI: false, motivo: null };
  }

  // Se Cloudinary mandar moderation: rejected bloqueia na hora
  if (
    fotoModeration === 'rejected' ||
    (typeof fotoModeration === 'object' &&
      fotoModeration !== null &&
      (fotoModeration.status === 'rejected' || fotoModeration.moderation === 'rejected'))
  ) {
    return {
      blocked: true,
      pendingAI: false,
      motivo: 'Imagem rejeitada pela moderação do Cloudinary',
    };
  }

  // Sem chave OpenAI: deixa passar mas marca status: pending
  if (!OPENAI_API_KEY) {
    return { blocked: false, pendingAI: true, motivo: null };
  }

  try {
    const resp = await fetch('https://api.openai.com/v1/chat/completions', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${OPENAI_API_KEY}`,
      },
      body: JSON.stringify({
        model: 'gpt-4o-mini',
        max_tokens: 5,
        temperature: 0,
        messages: [
          {
            role: 'user',
            content: [
              {
                type: 'text',
                text: 'Essa foto tem nudez, gore, violência, ódio, conteúdo sensível? Responda só SIM ou NÃO',
              },
              {
                type: 'image_url',
                image_url: { url: String(fotoUrl) },
              },
            ],
          },
        ],
      }),
    });

    if (!resp.ok) {
      return { blocked: false, pendingAI: true, motivo: null };
    }

    const data = await resp.json();
    const answer = String(data?.choices?.[0]?.message?.content || '')
      .trim()
      .toUpperCase();

    if (answer.startsWith('SIM') || answer.includes('SIM')) {
      return {
        blocked: true,
        pendingAI: false,
        motivo: 'Imagem bloqueada pela moderação visual IA',
      };
    }
    return { blocked: false, pendingAI: false, motivo: null };
  } catch (_) {
    return { blocked: false, pendingAI: true, motivo: null };
  }
}

async function moderarAudio(audioUrl, transcricao = '') {
  if (!audioUrl) {
    return { blocked: false, pendingAI: false, motivo: null, transcricao: '' };
  }

  let textoTranscrito = String(transcricao || '').trim();

  // Se não veio transcrição do front e tiver OPENAI_API_KEY, chama Whisper API (até 60s)
  if (!textoTranscrito && OPENAI_API_KEY) {
    try {
      const audioResp = await fetch(String(audioUrl));
      if (audioResp.ok) {
        const arrayBuf = await audioResp.arrayBuffer();
        const fileBlob = new Blob([arrayBuf], {
          type: audioResp.headers.get('content-type') || 'audio/mpeg',
        });
        const formData = new FormData();
        formData.append('file', fileBlob, 'audio.mp3');
        formData.append('model', 'whisper-1');

        const whisperResp = await fetch('https://api.openai.com/v1/audio/transcriptions', {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${OPENAI_API_KEY}`,
          },
          body: formData,
        });

        if (whisperResp.ok) {
          const wData = await whisperResp.json();
          textoTranscrito = String(wData?.text || '').trim();
        }
      }
    } catch (_) {
      // Se falhar transcrição, segue validação
    }
  }

  if (textoTranscrito) {
    const textMod = await moderarTexto(textoTranscrito);
    if (textMod.blocked) {
      return {
        blocked: true,
        pendingAI: false,
        motivo: `Áudio bloqueado: ${textMod.motivo}`,
        transcricao: textoTranscrito,
      };
    }
    return {
      blocked: false,
      pendingAI: Boolean(textMod.pendingAI),
      motivo: null,
      transcricao: textoTranscrito,
    };
  }

  return {
    blocked: false,
    pendingAI: !OPENAI_API_KEY,
    motivo: null,
    transcricao: '',
  };
}

function extractCloudinaryPublicId(url) {
  if (!url || typeof url !== 'string') return null;
  try {
    const parsed = new URL(url);
    if (!parsed.hostname.includes('res.cloudinary.com')) return null;
    const parts = parsed.pathname.split('/').filter(Boolean);
    const uploadIdx = parts.indexOf('upload');
    if (uploadIdx === -1) return null;
    let rest = parts.slice(uploadIdx + 1);
    if (rest[0] && /^v\d+$/.test(rest[0])) {
      rest = rest.slice(1);
    }
    if (rest.length === 0) return null;
    const joined = rest.join('/');
    return joined.replace(/\.[a-zA-Z0-9]+$/, '');
  } catch (_) {
    return null;
  }
}

async function destroyCloudinaryAsset(url, resourceType = 'image') {
  const publicId = extractCloudinaryPublicId(url);
  if (!publicId || !CLOUDINARY_CLOUD_NAME || !CLOUDINARY_API_KEY || !CLOUDINARY_API_SECRET) {
    return false;
  }
  try {
    const timestamp = Math.floor(Date.now() / 1000);
    const signatureBase = `public_id=${publicId}&timestamp=${timestamp}${CLOUDINARY_API_SECRET}`;
    const signature = crypto.createHash('sha1').update(signatureBase).digest('hex');

    const body = new URLSearchParams({
      public_id: publicId,
      timestamp: String(timestamp),
      api_key: CLOUDINARY_API_KEY,
      signature,
    });

    const resp = await fetch(
      `https://api.cloudinary.com/v1_1/${CLOUDINARY_CLOUD_NAME}/${resourceType}/destroy`,
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
        body,
      }
    );
    return resp.ok;
  } catch (_) {
    return false;
  }
}

async function registrarBloqueioUsuario(userId, fotoUrl = null, audioUrl = null) {
  const id = String(userId);
  if (fotoUrl) await destroyCloudinaryAsset(fotoUrl, 'image');
  if (audioUrl) await destroyCloudinaryAsset(audioUrl, 'video');

  const user = await getOrCreateUser(id);
  const nextCount = Number(user.tentativas_bloqueadas || 0) + 1;
  const shouldBan = nextCount >= 2;
  const now = new Date().toISOString();

  const updated = {
    ...user,
    tentativas_bloqueadas: nextCount,
    banido: user.banido || shouldBan,
    updated_at: now,
  };
  memoryStore.users.set(id, updated);

  if (firestore) {
    await firestore
      .collection('users')
      .doc(id)
      .set(
        {
          tentativas_bloqueadas: nextCount,
          banido: updated.banido,
          updated_at: now,
        },
        { merge: true }
      );
  }
  return updated;
}

// ============================================================================
// 9. RATE LIMITER PARA CURTIDAS (MAX 10 LIKES EM 5s)
// ============================================================================
const likeRateMap = new Map(); // userId -> [timestamps]

function checkLikeRateLimit(userId) {
  const now = Date.now();
  const windowMs = 5000;
  const maxLikes = 10;
  const prev = (likeRateMap.get(userId) || []).filter((ts) => now - ts < windowMs);
  if (prev.length >= maxLikes) {
    const oldest = prev[0];
    const retryAfterSec = Math.max(1, Math.ceil((windowMs - (now - oldest)) / 1000));
    likeRateMap.set(userId, prev);
    return { allowed: false, retryAfter: retryAfterSec };
  }
  prev.push(now);
  likeRateMap.set(userId, prev);
  return { allowed: true, retryAfter: 0 };
}

// ============================================================================
// 10. EXPRESS + HTTP + SOCKET.IO
// ============================================================================
const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST'],
  },
  pingTimeout: 20000,
  pingInterval: 10000,
});

app.use(cors({ origin: '*' }));
app.use(express.json({ limit: '2mb' }));

// ============================================================================
// 11. ROTAS GERAIS, USUÁRIOS E FEED (FIRESTORE)
// ============================================================================
app.get('/', (_req, res) => {
  res.json({ status: 'ok' });
});

app.get('/feed', async (_req, res) => {
  try {
    if (!firestore) {
      const cached = Array.from(memoryStore.posts.values())
        .filter((p) => p.status === 'approved')
        .sort((a, b) => String(b.created_at).localeCompare(String(a.created_at)))
        .slice(0, 100)
        .map((p) => ({
          id: p.id,
          userId: p.userId,
          handle: p.handle,
          texto: p.texto,
          foto_url: p.foto_url || null,
          audio_url: p.audio_url || null,
          created_at: p.created_at,
        }));
      return res.json({ ok: true, posts: cached });
    }

    const snap = await firestore
      .collection('posts')
      .where('status', '==', 'approved')
      .orderBy('created_at', 'desc')
      .limit(100)
      .get();

    const posts = [];
    snap.forEach((doc) => {
      const d = doc.data();
      posts.push({
        id: d.id || doc.id,
        userId: d.userId,
        handle: d.handle,
        texto: d.texto || '',
        foto_url: d.foto_url || null,
        audio_url: d.audio_url || null,
        created_at: d.created_at,
      });
    });

    return res.json({ ok: true, posts });
  } catch (err) {
    console.error('[Sokael] GET /feed error:', err.message);
    return res.status(500).json({ ok: false, error: 'Erro ao carregar feed' });
  }
});

app.post('/feed', requireAuth, async (req, res) => {
  try {
    const userId = req.authUser.userId;
    const user = await getOrCreateUser(userId, req.authUser.handle, req.authUser.name);

    if (user.banido === true) {
      return res.status(403).json({
        ok: false,
        error: 'Usuário banido pela moderação',
        banido: true,
      });
    }

    const texto = typeof req.body.texto === 'string' ? req.body.texto.trim() : '';
    const fotoUrl = req.body.foto_url ? String(req.body.foto_url).trim() : null;
    const audioUrl = req.body.audio_url ? String(req.body.audio_url).trim() : null;
    const fotoModeration = req.body.foto_moderation || null;
    const audioTranscricao = req.body.audio_transcricao || '';

    // Bloqueia explicitamente base64 caso algum cliente envie
    if (
      (fotoUrl && fotoUrl.startsWith('data:')) ||
      (audioUrl && audioUrl.startsWith('data:'))
    ) {
      return res.status(400).json({
        ok: false,
        error: 'Base64 não é permitido; envie apenas secure_url do Cloudinary',
      });
    }

    if (!texto && !fotoUrl && !audioUrl) {
      return res.status(400).json({
        ok: false,
        error: 'O post precisa conter texto, foto ou áudio',
      });
    }

    // 1. Modera texto
    const textMod = await moderarTexto(texto);
    if (textMod.blocked) {
      const updatedUser = await registrarBloqueioUsuario(userId, fotoUrl, audioUrl);
      return res.status(403).json({
        ok: false,
        error: 'Conteúdo bloqueado pela moderação',
        motivo: textMod.motivo,
        banido: updatedUser.banido,
      });
    }

    // 2. Modera foto se tiver
    const photoMod = await moderarFoto(fotoUrl, fotoModeration);
    if (photoMod.blocked) {
      const updatedUser = await registrarBloqueioUsuario(userId, fotoUrl, audioUrl);
      return res.status(403).json({
        ok: false,
        error: 'Conteúdo bloqueado pela moderação',
        motivo: photoMod.motivo,
        banido: updatedUser.banido,
      });
    }

    // 3. Modera áudio se tiver
    const audioMod = await moderarAudio(audioUrl, audioTranscricao);
    if (audioMod.blocked) {
      const updatedUser = await registrarBloqueioUsuario(userId, fotoUrl, audioUrl);
      return res.status(403).json({
        ok: false,
        error: 'Conteúdo bloqueado pela moderação',
        motivo: audioMod.motivo,
        banido: updatedUser.banido,
      });
    }

    const needsPending =
      !OPENAI_API_KEY ||
      Boolean(textMod.pendingAI) ||
      Boolean(photoMod.pendingAI) ||
      Boolean(audioMod.pendingAI);

    const status = needsPending ? 'pending' : 'approved';
    const postId = `post_${Date.now()}_${crypto.randomBytes(4).toString('hex')}`;
    const createdAt = new Date().toISOString();

    const postDoc = {
      id: postId,
      userId,
      handle: user.handle,
      texto,
      foto_url: fotoUrl || null,
      audio_url: audioUrl || null,
      status,
      created_at: createdAt,
    };

    if (firestore) {
      await firestore.collection('posts').doc(postId).set(postDoc);
    }
    cachePost(postDoc);

    // Cria linha correspondente em post_info no Neon
    await ensurePostInfo(postId);

    const publicPost = {
      id: postId,
      userId,
      handle: user.handle,
      texto,
      foto_url: fotoUrl || null,
      audio_url: audioUrl || null,
      status,
      created_at: createdAt,
    };

    if (status === 'approved') {
      io.emit('new_post', publicPost);
    }

    return res.status(201).json({
      ok: true,
      post: publicPost,
      status,
      aguardando_revisao: status === 'pending',
    });
  } catch (err) {
    console.error('[Sokael] POST /feed error:', err.message);
    return res.status(500).json({ ok: false, error: 'Erro ao criar post' });
  }
});

app.post('/perfil/editar', requireAuth, async (req, res) => {
  try {
    const userId = req.authUser.userId;
    const current = await getOrCreateUser(userId, req.authUser.handle, req.authUser.name);
    const now = new Date().toISOString();

    const patch = {
      updated_at: now,
    };

    if (typeof req.body.name === 'string') patch.name = req.body.name.trim();
    if (typeof req.body.bio === 'string') patch.bio = req.body.bio.trim();
    if (typeof req.body.avatar_url === 'string' || req.body.avatar_url === null) {
      patch.avatar_url = req.body.avatar_url ? req.body.avatar_url.trim() : null;
    }
    if (req.body.tema === 'light' || req.body.tema === 'dark') {
      patch.tema = req.body.tema;
    }
    if (typeof req.body.notificacoes === 'boolean') {
      patch.notificacoes = req.body.notificacoes;
    }
    if (typeof req.body.conta_privada === 'boolean') {
      patch.conta_privada = req.body.conta_privada;
    }

    if (firestore) {
      await firestore.collection('users').doc(userId).set(patch, { merge: true });
    }

    const merged = { ...current, ...patch };
    memoryStore.users.set(userId, merged);

    return res.json({ ok: true, user: merged });
  } catch (err) {
    console.error('[Sokael] POST /perfil/editar error:', err.message);
    return res.status(500).json({ ok: false, error: 'Erro ao atualizar perfil' });
  }
});

app.get('/users/:id', async (req, res) => {
  try {
    const targetId = String(req.params.id || '').trim();
    if (!targetId) {
      return res.status(400).json({ ok: false, error: 'ID inválido' });
    }

    if (firestore) {
      const snap = await firestore.collection('users').doc(targetId).get();
      if (!snap.exists) {
        return res.status(404).json({ ok: false, error: 'Usuário não encontrado' });
      }
      const d = snap.data();
      return res.json({
        ok: true,
        user: {
          id: d.id || targetId,
          handle: d.handle || '',
          name: d.name || '',
          avatar_url: d.avatar_url || null,
          bio: d.bio || '',
          banido: Boolean(d.banido),
          seguidores: Array.isArray(d.seguidores) ? d.seguidores : [],
          created_at: d.created_at || null,
          updated_at: d.updated_at || null,
        },
        config: {
          tema: d.tema === 'light' ? 'light' : 'dark',
          notificacoes: typeof d.notificacoes === 'boolean' ? d.notificacoes : true,
          conta_privada: typeof d.conta_privada === 'boolean' ? d.conta_privada : false,
          idioma: d.idioma || 'pt',
          versao: d.versao || '1.2',
        },
      });
    }

    const mem = memoryStore.users.get(targetId);
    if (!mem) {
      return res.status(404).json({ ok: false, error: 'Usuário não encontrado' });
    }
    return res.json({
      ok: true,
      user: {
        id: mem.id,
        handle: mem.handle,
        name: mem.name,
        avatar_url: mem.avatar_url,
        bio: mem.bio,
        banido: mem.banido,
        seguidores: mem.seguidores,
        created_at: mem.created_at,
        updated_at: mem.updated_at,
      },
      config: {
        tema: mem.tema,
        notificacoes: mem.notificacoes,
        conta_privada: mem.conta_privada,
        idioma: mem.idioma,
        versao: mem.versao,
      },
    });
  } catch (err) {
    console.error('[Sokael] GET /users/:id error:', err.message);
    return res.status(500).json({ ok: false, error: 'Erro ao buscar usuário' });
  }
});

app.get('/search', async (req, res) => {
  try {
    const q = String(req.query.q || req.query.query || '')
      .trim()
      .toLowerCase();
    if (!q) {
      return res.json({ ok: true, users: [], posts: [] });
    }

    if (!firestore) {
      const users = Array.from(memoryStore.users.values()).filter(
        (u) =>
          String(u.handle || '').toLowerCase().includes(q) ||
          String(u.name || '').toLowerCase().includes(q)
      );
      const posts = Array.from(memoryStore.posts.values()).filter(
        (p) =>
          p.status === 'approved' &&
          (String(p.texto || '').toLowerCase().includes(q) ||
            String(p.handle || '').toLowerCase().includes(q))
      );
      return res.json({ ok: true, users, posts });
    }

    const [usersSnap, postsSnap] = await Promise.all([
      firestore.collection('users').limit(100).get(),
      firestore.collection('posts').where('status', '==', 'approved').limit(100).get(),
    ]);

    const users = [];
    usersSnap.forEach((doc) => {
      const d = doc.data();
      const handle = String(d.handle || '');
      const name = String(d.name || '');
      if (handle.toLowerCase().includes(q) || name.toLowerCase().includes(q)) {
        users.push({
          id: d.id || doc.id,
          handle,
          name,
          avatar_url: d.avatar_url || null,
          bio: d.bio || '',
        });
      }
    });

    const posts = [];
    postsSnap.forEach((doc) => {
      const d = doc.data();
      const texto = String(d.texto || '');
      const handle = String(d.handle || '');
      if (texto.toLowerCase().includes(q) || handle.toLowerCase().includes(q)) {
        posts.push({
          id: d.id || doc.id,
          userId: d.userId,
          handle,
          texto,
          foto_url: d.foto_url || null,
          audio_url: d.audio_url || null,
          created_at: d.created_at,
        });
      }
    });

    return res.json({ ok: true, users, posts });
  } catch (err) {
    console.error('[Sokael] GET /search error:', err.message);
    return res.status(500).json({ ok: false, error: 'Erro na busca' });
  }
});

// ============================================================================
// 12. ROTAS DE ENGAJAMENTO E INFORMAÇÕES DO POST (POSTGRESQL NEON)
// ============================================================================
app.post('/stats', async (req, res) => {
  try {
    const ids = Array.isArray(req.body.ids) ? req.body.ids : [];
    const stats = await getStatsForIds(ids);
    return res.json({ ok: true, stats });
  } catch (err) {
    console.error('[Sokael] POST /stats error:', err.message);
    return res.status(500).json({ ok: false, error: 'Erro ao buscar estatísticas' });
  }
});

app.post('/curtir', requireAuth, async (req, res) => {
  try {
    const userId = req.authUser.userId;
    const postId = String(req.body.postId || req.body.post_id || '').trim();
    if (!postId) {
      return res.status(400).json({ ok: false, error: 'postId obrigatório' });
    }

    const rate = checkLikeRateLimit(userId);
    if (!rate.allowed) {
      io.emit('rate_limited', {
        userId,
        postId,
        retry_after: rate.retryAfter,
      });
      return res.status(429).json({
        ok: false,
        error: 'Muitas curtidas em pouco tempo',
        retry_after: rate.retryAfter,
      });
    }

    await ensurePostInfo(postId);

    let liked = false;
    let totalLikes = 0;

    if (!pgPool) {
      const key = `${postId}:${userId}`;
      const info = await ensurePostInfo(postId);
      if (memoryFallback.postLikes.has(key)) {
        memoryFallback.postLikes.delete(key);
        info.likes = Math.max(0, Number(info.likes || 0) - 1);
        liked = false;
      } else {
        memoryFallback.postLikes.add(key);
        info.likes = Number(info.likes || 0) + 1;
        liked = true;
      }
      info.atualizado_em = new Date().toISOString();
      totalLikes = info.likes;
    } else {
      const existsRes = await pgPool.query(
        `SELECT 1 FROM post_likes WHERE post_id = $1 AND user_id = $2`,
        [postId, userId]
      );
      if (existsRes.rowCount > 0) {
        await pgPool.query(`DELETE FROM post_likes WHERE post_id = $1 AND user_id = $2`, [
          postId,
          userId,
        ]);
        const upd = await pgPool.query(
          `UPDATE post_info
           SET likes = GREATEST(0, likes - 1), atualizado_em = NOW()
           WHERE post_id = $1
           RETURNING likes`,
          [postId]
        );
        liked = false;
        totalLikes = Number(upd.rows[0]?.likes || 0);
      } else {
        await pgPool.query(
          `INSERT INTO post_likes (post_id, user_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
          [postId, userId]
        );
        const upd = await pgPool.query(
          `UPDATE post_info
           SET likes = likes + 1, atualizado_em = NOW()
           WHERE post_id = $1
           RETURNING likes`,
          [postId]
        );
        liked = true;
        totalLikes = Number(upd.rows[0]?.likes || 0);
      }
    }

    io.emit('post_liked', { postId, likes: totalLikes, liked, userId });
    return res.json({ ok: true, postId, likes: totalLikes, liked });
  } catch (err) {
    console.error('[Sokael] POST /curtir error:', err.message);
    return res.status(500).json({ ok: false, error: 'Erro ao curtir post' });
  }
});

app.get('/comentar', async (req, res) => {
  try {
    const postId = String(req.query.post_id || req.query.postId || '').trim();
    if (!postId) {
      return res.status(400).json({ ok: false, error: 'post_id obrigatório' });
    }

    if (!pgPool) {
      const list = memoryFallback.postComments.get(postId) || [];
      return res.json({ ok: true, comments: list });
    }

    const r = await pgPool.query(
      `SELECT id, post_id, user_id, handle, texto, created_at
       FROM post_comments
       WHERE post_id = $1
       ORDER BY created_at ASC`,
      [postId]
    );
    return res.json({ ok: true, comments: r.rows });
  } catch (err) {
    console.error('[Sokael] GET /comentar error:', err.message);
    return res.status(500).json({ ok: false, error: 'Erro ao buscar comentários' });
  }
});

app.post('/comentar', requireAuth, async (req, res) => {
  try {
    const userId = req.authUser.userId;
    const user = await getOrCreateUser(userId, req.authUser.handle, req.authUser.name);

    if (user.banido === true) {
      return res.status(403).json({
        ok: false,
        error: 'Usuário banido pela moderação',
        banido: true,
      });
    }

    const postId = String(req.body.postId || req.body.post_id || '').trim();
    const texto = typeof req.body.texto === 'string' ? req.body.texto.trim() : '';

    if (!postId || !texto) {
      return res.status(400).json({ ok: false, error: 'postId e texto são obrigatórios' });
    }

    // 1. Modera texto antes de salvar
    const mod = await moderarTexto(texto);
    if (mod.blocked) {
      const updatedUser = await registrarBloqueioUsuario(userId);
      return res.status(403).json({
        ok: false,
        error: 'Conteúdo bloqueado pela moderação',
        motivo: mod.motivo,
        banido: updatedUser.banido,
      });
    }

    await ensurePostInfo(postId);

    const commentId = `cmt_${Date.now()}_${crypto.randomBytes(4).toString('hex')}`;
    const createdAt = new Date().toISOString();
    const commentObj = {
      id: commentId,
      post_id: postId,
      user_id: userId,
      handle: user.handle,
      texto,
      created_at: createdAt,
    };

    let totalComentarios = 0;

    if (!pgPool) {
      const list = memoryFallback.postComments.get(postId) || [];
      list.push(commentObj);
      memoryFallback.postComments.set(postId, list);
      const info = await ensurePostInfo(postId);
      info.comentarios = Number(info.comentarios || 0) + 1;
      info.atualizado_em = createdAt;
      totalComentarios = info.comentarios;
    } else {
      await pgPool.query(
        `INSERT INTO post_comments (id, post_id, user_id, handle, texto, created_at)
         VALUES ($1, $2, $3, $4, $5, $6)`,
        [commentId, postId, userId, user.handle, texto, createdAt]
      );
      const upd = await pgPool.query(
        `UPDATE post_info
         SET comentarios = comentarios + 1, atualizado_em = NOW()
         WHERE post_id = $1
         RETURNING comentarios`,
        [postId]
      );
      totalComentarios = Number(upd.rows[0]?.comentarios || 0);
    }

    io.emit('new_comment', {
      postId,
      comment: commentObj,
      comentarios: totalComentarios,
    });

    return res.status(201).json({
      ok: true,
      comment: commentObj,
      comentarios: totalComentarios,
    });
  } catch (err) {
    console.error('[Sokael] POST /comentar error:', err.message);
    return res.status(500).json({ ok: false, error: 'Erro ao comentar' });
  }
});

app.post('/leitura', requireAuth, async (req, res) => {
  try {
    const userId = req.authUser.userId;
    const postId = String(req.body.postId || req.body.post_id || '').trim();
    if (!postId) {
      return res.status(400).json({ ok: false, error: 'postId obrigatório' });
    }

    await ensurePostInfo(postId);
    const dia = new Date().toISOString().slice(0, 10);
    let inserted = false;
    let totalLeituras = 0;

    if (!pgPool) {
      const key = `${postId}:${userId}:${dia}`;
      const info = await ensurePostInfo(postId);
      if (!memoryFallback.postLeituras.has(key)) {
        memoryFallback.postLeituras.add(key);
        info.leituras = Number(info.leituras || 0) + 1;
        info.atualizado_em = new Date().toISOString();
        inserted = true;
      }
      totalLeituras = info.leituras;
    } else {
      const ins = await pgPool.query(
        `INSERT INTO post_leituras (post_id, user_id, dia)
         VALUES ($1, $2, $3)
         ON CONFLICT (post_id, user_id, dia) DO NOTHING`,
        [postId, userId, dia]
      );
      if (ins.rowCount > 0) {
        inserted = true;
        const upd = await pgPool.query(
          `UPDATE post_info
           SET leituras = leituras + 1, atualizado_em = NOW()
           WHERE post_id = $1
           RETURNING leituras`,
          [postId]
        );
        totalLeituras = Number(upd.rows[0]?.leituras || 0);
      } else {
        const sel = await pgPool.query(
          `SELECT leituras FROM post_info WHERE post_id = $1`,
          [postId]
        );
        totalLeituras = Number(sel.rows[0]?.leituras || 0);
      }
    }

    return res.json({ ok: true, postId, counted: inserted, leituras: totalLeituras });
  } catch (err) {
    console.error('[Sokael] POST /leitura error:', err.message);
    return res.status(500).json({ ok: false, error: 'Erro ao registrar leitura' });
  }
});

app.post('/salvar', requireAuth, async (req, res) => {
  try {
    const userId = req.authUser.userId;
    const postId = String(req.body.postId || req.body.post_id || '').trim();
    if (!postId) return res.status(400).json({ ok: false, error: 'postId obrigatório' });

    await ensurePostInfo(postId);
    let saved = false;
    let totalSalvos = 0;

    if (!pgPool) {
      const key = `${postId}:${userId}`;
      const info = await ensurePostInfo(postId);
      if (memoryFallback.postSalvos.has(key)) {
        memoryFallback.postSalvos.delete(key);
        info.salvos = Math.max(0, Number(info.salvos || 0) - 1);
        saved = false;
      } else {
        memoryFallback.postSalvos.add(key);
        info.salvos = Number(info.salvos || 0) + 1;
        saved = true;
      }
      totalSalvos = info.salvos;
    } else {
      const exists = await pgPool.query(
        `SELECT 1 FROM post_salvos WHERE post_id = $1 AND user_id = $2`,
        [postId, userId]
      );
      if (exists.rowCount > 0) {
        await pgPool.query(`DELETE FROM post_salvos WHERE post_id = $1 AND user_id = $2`, [
          postId,
          userId,
        ]);
        const upd = await pgPool.query(
          `UPDATE post_info
           SET salvos = GREATEST(0, salvos - 1), atualizado_em = NOW()
           WHERE post_id = $1 RETURNING salvos`,
          [postId]
        );
        saved = false;
        totalSalvos = Number(upd.rows[0]?.salvos || 0);
      } else {
        await pgPool.query(
          `INSERT INTO post_salvos (post_id, user_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
          [postId, userId]
        );
        const upd = await pgPool.query(
          `UPDATE post_info
           SET salvos = salvos + 1, atualizado_em = NOW()
           WHERE post_id = $1 RETURNING salvos`,
          [postId]
        );
        saved = true;
        totalSalvos = Number(upd.rows[0]?.salvos || 0);
      }
    }

    io.emit('post_saved', { postId, salvos: totalSalvos, saved, userId });
    return res.json({ ok: true, postId, salvos: totalSalvos, saved });
  } catch (err) {
    console.error('[Sokael] POST /salvar error:', err.message);
    return res.status(500).json({ ok: false, error: 'Erro ao salvar post' });
  }
});

app.post('/repostar', requireAuth, async (req, res) => {
  try {
    const userId = req.authUser.userId;
    const postId = String(req.body.postId || req.body.post_id || '').trim();
    if (!postId) return res.status(400).json({ ok: false, error: 'postId obrigatório' });

    await ensurePostInfo(postId);
    let reposted = false;
    let totalRepublicados = 0;

    if (!pgPool) {
      const key = `${postId}:${userId}`;
      const info = await ensurePostInfo(postId);
      if (memoryFallback.postReposts.has(key)) {
        memoryFallback.postReposts.delete(key);
        info.republicados = Math.max(0, Number(info.republicados || 0) - 1);
        reposted = false;
      } else {
        memoryFallback.postReposts.add(key);
        info.republicados = Number(info.republicados || 0) + 1;
        reposted = true;
      }
      totalRepublicados = info.republicados;
    } else {
      const exists = await pgPool.query(
        `SELECT 1 FROM post_reposts WHERE post_id = $1 AND user_id = $2`,
        [postId, userId]
      );
      if (exists.rowCount > 0) {
        await pgPool.query(`DELETE FROM post_reposts WHERE post_id = $1 AND user_id = $2`, [
          postId,
          userId,
        ]);
        const upd = await pgPool.query(
          `UPDATE post_info
           SET republicados = GREATEST(0, republicados - 1), atualizado_em = NOW()
           WHERE post_id = $1 RETURNING republicados`,
          [postId]
        );
        reposted = false;
        totalRepublicados = Number(upd.rows[0]?.republicados || 0);
      } else {
        await pgPool.query(
          `INSERT INTO post_reposts (post_id, user_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
          [postId, userId]
        );
        const upd = await pgPool.query(
          `UPDATE post_info
           SET republicados = republicados + 1, atualizado_em = NOW()
           WHERE post_id = $1 RETURNING republicados`,
          [postId]
        );
        reposted = true;
        totalRepublicados = Number(upd.rows[0]?.republicados || 0);
      }
    }

    io.emit('post_reposted', { postId, republicados: totalRepublicados, reposted, userId });
    return res.json({ ok: true, postId, republicados: totalRepublicados, reposted });
  } catch (err) {
    console.error('[Sokael] POST /repostar error:', err.message);
    return res.status(500).json({ ok: false, error: 'Erro ao repostar' });
  }
});

app.post('/compartilhar', optionalAuth, async (req, res) => {
  try {
    const userId = req.authUser?.userId || 'guest';
    const postId = String(req.body.postId || req.body.post_id || '').trim();
    if (!postId) return res.status(400).json({ ok: false, error: 'postId obrigatório' });

    await ensurePostInfo(postId);
    let totalCompartilhados = 0;

    if (!pgPool) {
      const info = await ensurePostInfo(postId);
      info.compartilhados = Number(info.compartilhados || 0) + 1;
      info.atualizado_em = new Date().toISOString();
      totalCompartilhados = info.compartilhados;
    } else {
      const upd = await pgPool.query(
        `UPDATE post_info
         SET compartilhados = compartilhados + 1, atualizado_em = NOW()
         WHERE post_id = $1 RETURNING compartilhados`,
        [postId]
      );
      totalCompartilhados = Number(upd.rows[0]?.compartilhados || 0);
    }

    io.emit('post_shared', { postId, compartilhados: totalCompartilhados, userId });
    return res.json({ ok: true, postId, compartilhados: totalCompartilhados });
  } catch (err) {
    console.error('[Sokael] POST /compartilhar error:', err.message);
    return res.status(500).json({ ok: false, error: 'Erro ao compartilhar' });
  }
});

app.post('/editar', requireAuth, async (req, res) => {
  try {
    const userId = req.authUser.userId;
    const user = await getOrCreateUser(userId, req.authUser.handle, req.authUser.name);

    if (user.banido === true) {
      return res.status(403).json({
        ok: false,
        error: 'Usuário banido pela moderação',
        banido: true,
      });
    }

    const postId = String(req.body.postId || req.body.post_id || '').trim();
    if (!postId) {
      return res.status(400).json({ ok: false, error: 'postId obrigatório' });
    }

    let existingPost = memoryStore.posts.get(postId) || null;
    if (!existingPost && firestore) {
      const snap = await firestore.collection('posts').doc(postId).get();
      if (snap.exists) existingPost = snap.data();
    }

    if (!existingPost) {
      return res.status(404).json({ ok: false, error: 'Post não encontrado' });
    }

    if (String(existingPost.userId) !== String(userId)) {
      return res.status(403).json({ ok: false, error: 'Apenas o dono pode editar o post' });
    }

    const novoTexto =
      typeof req.body.texto === 'string'
        ? req.body.texto.trim()
        : String(existingPost.texto || '');
    const novaFoto =
      req.body.foto_url !== undefined
        ? req.body.foto_url
          ? String(req.body.foto_url).trim()
          : null
        : existingPost.foto_url || null;
    const novoAudio =
      req.body.audio_url !== undefined
        ? req.body.audio_url
          ? String(req.body.audio_url).trim()
          : null
        : existingPost.audio_url || null;

    if (
      (novaFoto && novaFoto.startsWith('data:')) ||
      (novoAudio && novoAudio.startsWith('data:'))
    ) {
      return res.status(400).json({
        ok: false,
        error: 'Base64 não é permitido; envie apenas secure_url do Cloudinary',
      });
    }

    // Mesma moderação do POST /feed
    const textMod = await moderarTexto(novoTexto);
    if (textMod.blocked) {
      const updatedUser = await registrarBloqueioUsuario(userId, novaFoto, novoAudio);
      return res.status(403).json({
        ok: false,
        error: 'Conteúdo bloqueado pela moderação',
        motivo: textMod.motivo,
        banido: updatedUser.banido,
      });
    }

    const photoMod = await moderarFoto(novaFoto, req.body.foto_moderation || null);
    if (photoMod.blocked) {
      const updatedUser = await registrarBloqueioUsuario(userId, novaFoto, novoAudio);
      return res.status(403).json({
        ok: false,
        error: 'Conteúdo bloqueado pela moderação',
        motivo: photoMod.motivo,
        banido: updatedUser.banido,
      });
    }

    const audioMod = await moderarAudio(novaAudio, req.body.audio_transcricao || '');
    if (audioMod.blocked) {
      const updatedUser = await registrarBloqueioUsuario(userId, novaFoto, novoAudio);
      return res.status(403).json({
        ok: false,
        error: 'Conteúdo bloqueado pela moderação',
        motivo: audioMod.motivo,
        banido: updatedUser.banido,
      });
    }

    const needsPending =
      !OPENAI_API_KEY ||
      Boolean(textMod.pendingAI) ||
      Boolean(photoMod.pendingAI) ||
      Boolean(audioMod.pendingAI);

    const novoStatus = needsPending ? 'pending' : 'approved';
    const editedAt = new Date().toISOString();
    const editId = `edit_${Date.now()}_${crypto.randomBytes(4).toString('hex')}`;

    const edicaoRecord = {
      id: editId,
      post_id: postId,
      texto_antigo: existingPost.texto || '',
      texto_novo: novoTexto,
      foto_antiga: existingPost.foto_url || null,
      foto_nova: novaFoto,
      audio_antigo: existingPost.audio_url || null,
      audio_novo: novoAudio,
      edited_at: editedAt,
    };

    if (!pgPool) {
      memoryFallback.postEdicoes.push(edicaoRecord);
      const info = await ensurePostInfo(postId);
      info.atualizado_em = editedAt;
    } else {
      await pgPool.query(
        `INSERT INTO post_edicoes
         (id, post_id, texto_antigo, texto_novo, foto_antiga, foto_nova, audio_antigo, audio_novo, edited_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
        [
          edicaoRecord.id,
          edicaoRecord.post_id,
          edicaoRecord.texto_antigo,
          edicaoRecord.texto_novo,
          edicaoRecord.foto_antiga,
          edicaoRecord.foto_nova,
          edicaoRecord.audio_antigo,
          edicaoRecord.audio_novo,
          edicaoRecord.edited_at,
        ]
      );
      await pgPool.query(`UPDATE post_info SET atualizado_em = NOW() WHERE post_id = $1`, [
        postId,
      ]);
    }

    const updatedPost = {
      ...existingPost,
      texto: novoTexto,
      foto_url: novaFoto,
      audio_url: novoAudio,
      status: novoStatus,
    };

    if (firestore) {
      await firestore.collection('posts').doc(postId).set(updatedPost, { merge: true });
    }
    cachePost(updatedPost);

    io.emit('post_edited', {
      postId,
      post: {
        id: updatedPost.id,
        userId: updatedPost.userId,
        handle: updatedPost.handle,
        texto: updatedPost.texto,
        foto_url: updatedPost.foto_url,
        audio_url: updatedPost.audio_url,
        status: updatedPost.status,
        created_at: updatedPost.created_at,
        edited_at: editedAt,
      },
    });

    return res.json({
      ok: true,
      post: updatedPost,
      edited_at: editedAt,
      aguardando_revisao: novoStatus === 'pending',
    });
  } catch (err) {
    console.error('[Sokael] POST /editar error:', err.message);
    return res.status(500).json({ ok: false, error: 'Erro ao editar post' });
  }
});

app.post('/denunciar', requireAuth, async (req, res) => {
  try {
    const userId = req.authUser.userId;
    const postId = String(req.body.postId || req.body.post_id || '').trim();
    const motivo =
      typeof req.body.motivo === 'string' && req.body.motivo.trim()
        ? req.body.motivo.trim()
        : 'Denúncia de usuário';

    if (!postId) {
      return res.status(400).json({ ok: false, error: 'postId obrigatório' });
    }

    const denunciaId = `den_${Date.now()}_${crypto.randomBytes(4).toString('hex')}`;
    const createdAt = new Date().toISOString();
    let totalDenuncias = 0;

    if (!pgPool) {
      memoryFallback.denuncias.push({
        id: denunciaId,
        post_id: postId,
        user_id: userId,
        motivo,
        created_at: createdAt,
      });
      totalDenuncias = memoryFallback.denuncias.filter((d) => d.post_id === postId).length;
    } else {
      await pgPool.query(
        `INSERT INTO denuncias (id, post_id, user_id, motivo, created_at)
         VALUES ($1, $2, $3, $4, $5)`,
        [denunciaId, postId, userId, motivo, createdAt]
      );
      const cnt = await pgPool.query(
        `SELECT COUNT(*)::int AS total FROM denuncias WHERE post_id = $1`,
        [postId]
      );
      totalDenuncias = Number(cnt.rows[0]?.total || 0);
    }

    let hiddenFromFeed = false;
    if (totalDenuncias >= 3) {
      hiddenFromFeed = true;
      if (firestore) {
        await firestore
          .collection('posts')
          .doc(postId)
          .set({ status: 'pending' }, { merge: true });
      }
      const cached = memoryStore.posts.get(postId);
      if (cached) {
        cached.status = 'pending';
        memoryStore.posts.set(postId, cached);
      }
      io.emit('post_hidden', { postId, denuncias: totalDenuncias });
    }

    return res.json({
      ok: true,
      postId,
      denuncias: totalDenuncias,
      hidden_from_feed: hiddenFromFeed,
    });
  } catch (err) {
    console.error('[Sokael] POST /denunciar error:', err.message);
    return res.status(500).json({ ok: false, error: 'Erro ao registrar denúncia' });
  }
});

// ============================================================================
// 13. FOLLOW / SEGUIDORES NO FIRESTORE
// ============================================================================
app.post('/follow', requireAuth, async (req, res) => {
  try {
    const followerId = req.authUser.userId;
    const targetUserId = String(
      req.body.targetUserId || req.body.userId || req.body.target_id || ''
    ).trim();

    if (!targetUserId || targetUserId === followerId) {
      return res.status(400).json({ ok: false, error: 'targetUserId inválido' });
    }

    const targetUser = await getOrCreateUser(targetUserId);
    const currentFollowers = new Set(
      Array.isArray(targetUser.seguidores) ? targetUser.seguidores : []
    );

    let following = false;
    if (currentFollowers.has(followerId)) {
      currentFollowers.delete(followerId);
      following = false;
    } else {
      currentFollowers.add(followerId);
      following = true;
    }

    const updatedList = Array.from(currentFollowers);
    const now = new Date().toISOString();

    if (firestore) {
      await firestore
        .collection('users')
        .doc(targetUserId)
        .set({ seguidores: updatedList, updated_at: now }, { merge: true });
    }

    const memTarget = memoryStore.users.get(targetUserId);
    if (memTarget) {
      memTarget.seguidores = updatedList;
      memTarget.updated_at = now;
    }

    return res.json({
      ok: true,
      targetUserId,
      followerId,
      following,
      seguidores_count: updatedList.length,
      seguidores: updatedList,
    });
  } catch (err) {
    console.error('[Sokael] POST /follow error:', err.message);
    return res.status(500).json({ ok: false, error: 'Erro ao atualizar seguidor' });
  }
});

// ============================================================================
// 14. SOCKET.IO (DM, TYPING, LIVE SÓ ÁUDIO, PRESENÇA, SEGUIDORES)
// ============================================================================
const onlineUsers = new Map(); // userId -> Set<socketId>
const liveRooms = new Map(); // roomId -> { hostId, title, viewers: Set<socketId>, startedAt }

function getSocketUser(socket) {
  if (socket.data && socket.data.user) return socket.data.user;
  const authToken =
    socket.handshake?.auth?.token ||
    socket.handshake?.headers?.authorization ||
    socket.handshake?.query?.token ||
    '';
  const decoded = decodeToken(authToken);
  if (decoded && decoded.userId) {
    socket.data.user = decoded;
    return decoded;
  }
  return null;
}

async function getFollowerIds(userId) {
  if (!firestore) {
    const u = memoryStore.users.get(userId);
    return Array.isArray(u?.seguidores) ? u.seguidores : [];
  }
  try {
    const snap = await firestore.collection('users').doc(userId).get();
    if (!snap.exists) return [];
    const data = snap.data();
    return Array.isArray(data.seguidores) ? data.seguidores : [];
  } catch (_) {
    return [];
  }
}

io.use((socket, next) => {
  const token =
    socket.handshake?.auth?.token ||
    socket.handshake?.headers?.authorization ||
    socket.handshake?.query?.token ||
    '';
  socket.data.user = decodeToken(token); // null = guest (pode ver feed, não pode postar/DM)
  next();
});

io.on('connection', async (socket) => {
  const user = getSocketUser(socket);

  if (user && user.userId) {
    const uid = String(user.userId);
    socket.join(`user:${uid}`);
    if (!onlineUsers.has(uid)) {
      onlineUsers.set(uid, new Set());
    }
    onlineUsers.get(uid).add(socket.id);

    const followers = await getFollowerIds(uid);
    for (const fid of followers) {
      io.to(`user:${fid}`).emit('user_online', { userId: uid, online: true });
    }
  }

  // --- DM ---
  socket.on('join_dm', (payload = {}) => {
    const u = getSocketUser(socket);
    if (!u) {
      return socket.emit('error_event', { error: 'Guest não pode acessar DM' });
    }
    const roomId = String(payload.roomId || payload.room_id || '').trim();
    if (roomId) {
      socket.join(`dm:${roomId}`);
    }
  });

  socket.on('leave_dm', (payload = {}) => {
    const roomId = String(payload.roomId || payload.room_id || '').trim();
    if (roomId) {
      socket.leave(`dm:${roomId}`);
    }
  });

  socket.on('dm_message', async (payload = {}) => {
    try {
      const u = getSocketUser(socket);
      if (!u) {
        return socket.emit('error_event', { error: 'Guest não pode enviar DM' });
      }
      const roomId = String(payload.roomId || payload.room_id || '').trim();
      const texto = typeof payload.texto === 'string' ? payload.texto.trim() : '';
      const audioUrl = payload.audio_url ? String(payload.audio_url).trim() : null;

      if (!roomId || (!texto && !audioUrl)) {
        return socket.emit('error_event', { error: 'roomId e mensagem são obrigatórios' });
      }

      if (texto) {
        const mod = await moderarTexto(texto);
        if (mod.blocked) {
          await registrarBloqueioUsuario(u.userId);
          return socket.emit('error_event', {
            error: 'Mensagem bloqueada pela moderação',
            motivo: mod.motivo,
          });
        }
      }

      const dbUser = await getOrCreateUser(u.userId, u.handle, u.name);
      const msgId = `msg_${Date.now()}_${crypto.randomBytes(4).toString('hex')}`;
      const createdAt = new Date().toISOString();

      const msgDoc = {
        id: msgId,
        roomId,
        senderId: u.userId,
        handle: dbUser.handle,
        texto,
        audio_url: audioUrl,
        created_at: createdAt,
      };

      if (firestore) {
        await firestore
          .collection('dms')
          .doc(roomId)
          .collection('messages')
          .doc(msgId)
          .set(msgDoc);
      }

      io.to(`dm:${roomId}`).emit('dm_message', msgDoc);
    } catch (err) {
      console.error('[Sokael] dm_message error:', err.message);
      socket.emit('error_event', { error: 'Falha ao enviar DM' });
    }
  });

  // --- TYPING COM DEBOUNCE 2000ms ---
  const typingTimers = new Map();
  socket.on('typing', (payload = {}) => {
    const u = getSocketUser(socket);
    if (!u) return;
    const roomId = String(payload.roomId || payload.room_id || '').trim();
    if (!roomId) return;

    const isTyping = payload.isTyping !== false;
    io.to(`dm:${roomId}`).emit('typing', {
      roomId,
      userId: u.userId,
      handle: u.handle || u.userId,
      isTyping,
    });

    if (typingTimers.has(roomId)) {
      clearTimeout(typingTimers.get(roomId));
    }

    if (isTyping) {
      const timer = setTimeout(() => {
        io.to(`dm:${roomId}`).emit('typing', {
          roomId,
          userId: u.userId,
          handle: u.handle || u.userId,
          isTyping: false,
        });
        typingTimers.delete(roomId);
      }, 2000);
      typingTimers.set(roomId, timer);
    }
  });

  // --- LIVE SÓ ÁUDIO + COMENTÁRIO (SEM VÍDEO) ---
  socket.on('start_live', (payload = {}) => {
    const u = getSocketUser(socket);
    if (!u) {
      return socket.emit('error_event', { error: 'Guest não pode iniciar live' });
    }
    const roomId = String(payload.roomId || payload.room_id || `live_${u.userId}`).trim();
    const title = typeof payload.title === 'string' ? payload.title.trim() : 'Live de Áudio';

    const room = {
      roomId,
      hostId: u.userId,
      title,
      audioOnly: true,
      viewers: new Set([socket.id]),
      startedAt: new Date().toISOString(),
    };
    liveRooms.set(roomId, room);
    socket.join(`live:${roomId}`);

    io.to(`live:${roomId}`).emit('live_viewers', {
      roomId,
      hostId: u.userId,
      title,
      audioOnly: true,
      viewersCount: room.viewers.size,
    });
  });

  socket.on('join_live', (payload = {}) => {
    const roomId = String(payload.roomId || payload.room_id || '').trim();
    if (!roomId) return;

    socket.join(`live:${roomId}`);
    let room = liveRooms.get(roomId);
    if (!room) {
      room = {
        roomId,
        hostId: null,
        title: 'Live de Áudio',
        audioOnly: true,
        viewers: new Set(),
        startedAt: new Date().toISOString(),
      };
      liveRooms.set(roomId, room);
    }
    room.viewers.add(socket.id);

    io.to(`live:${roomId}`).emit('live_viewers', {
      roomId,
      hostId: room.hostId,
      title: room.title,
      audioOnly: true,
      viewersCount: room.viewers.size,
    });
  });

  socket.on('leave_live', (payload = {}) => {
    const roomId = String(payload.roomId || payload.room_id || '').trim();
    if (!roomId) return;
    socket.leave(`live:${roomId}`);
    const room = liveRooms.get(roomId);
    if (room) {
      room.viewers.delete(socket.id);
      io.to(`live:${roomId}`).emit('live_viewers', {
        roomId,
        hostId: room.hostId,
        title: room.title,
        audioOnly: true,
        viewersCount: room.viewers.size,
      });
    }
  });

  socket.on('live_comment', async (payload = {}) => {
    const u = getSocketUser(socket);
    if (!u) {
      return socket.emit('error_event', { error: 'Guest não pode comentar na live' });
    }
    const roomId = String(payload.roomId || payload.room_id || '').trim();
    const texto = typeof payload.texto === 'string' ? payload.texto.trim() : '';
    if (!roomId || !texto) return;

    const mod = await moderarTexto(texto);
    if (mod.blocked) {
      await registrarBloqueioUsuario(u.userId);
      return socket.emit('error_event', {
        error: 'Comentário bloqueado pela moderação',
        motivo: mod.motivo,
      });
    }

    const dbUser = await getOrCreateUser(u.userId, u.handle, u.name);
    io.to(`live:${roomId}`).emit('live_comment', {
      id: `lcmt_${Date.now()}_${crypto.randomBytes(3).toString('hex')}`,
      roomId,
      userId: u.userId,
      handle: dbUser.handle,
      texto,
      created_at: new Date().toISOString(),
    });
  });

  socket.on('end_live', (payload = {}) => {
    const u = getSocketUser(socket);
    const roomId = String(payload.roomId || payload.room_id || '').trim();
    if (!roomId) return;
    const room = liveRooms.get(roomId);
    if (room && (!u || room.hostId === u.userId)) {
      liveRooms.delete(roomId);
      io.to(`live:${roomId}`).emit('end_live', {
        roomId,
        endedBy: u?.userId || null,
        ended_at: new Date().toISOString(),
      });
    }
  });

  // --- SINCRONIZAR SEGUIDORES NO FIRESTORE ---
  socket.on('sync_followers', async (payload = {}) => {
    try {
      const u = getSocketUser(socket);
      if (!u) return;

      const followers = Array.isArray(payload.followers)
        ? Array.from(new Set(payload.followers.map((x) => String(x || '').trim()).filter(Boolean)))
        : [];

      const now = new Date().toISOString();
      if (firestore) {
        await firestore
          .collection('users')
          .doc(u.userId)
          .set({ seguidores: followers, updated_at: now }, { merge: true });
      }

      const mem = memoryStore.users.get(u.userId);
      if (mem) {
        mem.seguidores = followers;
        mem.updated_at = now;
      }

      socket.emit('followers_synced', { userId: u.userId, seguidores: followers });
    } catch (err) {
      console.error('[Sokael] sync_followers error:', err.message);
    }
  });

  // --- DESCONEXÃO ---
  socket.on('disconnect', async () => {
    for (const timer of typingTimers.values()) {
      clearTimeout(timer);
    }
    typingTimers.clear();

    for (const [roomId, room] of liveRooms.entries()) {
      if (room.viewers.has(socket.id)) {
        room.viewers.delete(socket.id);
        if (room.hostId === user?.userId) {
          liveRooms.delete(roomId);
          io.to(`live:${roomId}`).emit('end_live', {
            roomId,
            endedBy: user?.userId || null,
            ended_at: new Date().toISOString(),
          });
        } else {
          io.to(`live:${roomId}`).emit('live_viewers', {
            roomId,
            hostId: room.hostId,
            title: room.title,
            audioOnly: true,
            viewersCount: room.viewers.size,
          });
        }
      }
    }

    if (user && user.userId) {
      const uid = String(user.userId);
      const set = onlineUsers.get(uid);
      if (set) {
        set.delete(socket.id);
        if (set.size === 0) {
          onlineUsers.delete(uid);
          const followers = await getFollowerIds(uid);
          for (const fid of followers) {
            io.to(`user:${fid}`).emit('user_offline', { userId: uid, online: false });
          }
        }
      }
    }
  });
});

// ============================================================================
// 15. BOOT DO SERVIDOR
// ============================================================================
async function startServer() {
  try {
    await initNeonTables();
  } catch (err) {
    console.log('[Sokael] Neon init warning:', err.message);
  }

  try {
    await loadRecentPostsToCache();
  } catch (err) {
    console.log('[Sokael] Cache init warning:', err.message);
  }

  server.listen(PORT, '0.0.0.0', () => {
    console.log(`[Sokael] B12 rodando na porta ${PORT}`);
  });
}

startServer();
