'use strict';

const fs = require('fs');
const path = require('path');
const express = require('express');
const { login } = require('ws3-fca');

// ==================== CONFIG ====================
const CONFIG = {
    COOKIE_FILE: path.join(__dirname, 'cookies.txt'),
    CONVO_FILE: path.join(__dirname, 'convo.txt'),
    GROUPNAME_FILE: path.join(__dirname, 'groupname.txt'),
    NICKNAME_FILE: path.join(__dirname, 'nickname.txt'),
    REVERT_DELAY_MS: 5000,              // 5s revert delay
    BULK_DELAY_MIN_MS: 4000,            // bulk apply min delay
    BULK_DELAY_MAX_MS: 7000,            // bulk apply max delay
    WATCH_INTERVAL_MS: 5000,            // file watcher interval
    PORT: process.env.PORT || 3000,
    RENDER_URL: process.env.RENDER_EXTERNAL_URL || '',
    API_RETRY_ATTEMPTS: 3,
    API_RETRY_DELAY_MS: 3000,
};

// ==================== STATE ====================
let api = null;
let botUID = null;
let threadID = null;
let groupNameLock = null;
let nicknameLock = null;      
const revertTimers = {};
let threadInfoCache = null;
let threadInfoCacheTs = 0;
let bulkRunning = false;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ==================== LOGGER ====================
function log(...a) {
    const ts = new Date().toISOString().replace('T', ' ').slice(0, 19);
    console.log(`[${ts}]`, ...a);
}

// ==================== COOKIE PARSER ====================
function parseCookieString(s) {
    if (!s) return [];
    return s
        .split(/;\s*/)
        .map((p) => p.trim())
        .filter((p) => p.includes('='))
        .map((p) => {
            const i = p.indexOf('=');
            return {
                key: p.substring(0, i).trim(),
                value: p.substring(i + 1).trim(),
                domain: '.facebook.com',
                path: '/',
                hostOnly: false,
            };
        })
        .filter((c) => c.key && c.value);
}

function readCookies() {
    if (!fs.existsSync(CONFIG.COOKIE_FILE)) {
        log('❌ cookies.txt missing — REQUIRED');
        process.exit(1);
    }
    const raw = fs.readFileSync(CONFIG.COOKIE_FILE, 'utf8').trim();
    const state = parseCookieString(raw);
    if (!state.length) {
        log('❌ cookies.txt invalid — format: c_user=123; xs=abc; datr=xyz;');
        process.exit(1);
    }
    log(`✅ ${state.length} cookies parsed`);
    return state;
}

// ==================== CONVO (REQUIRED) ====================
function readConvoID() {
    if (!fs.existsSync(CONFIG.CONVO_FILE)) {
        log('❌ convo.txt missing — REQUIRED (group thread ID)');
        process.exit(1);
    }
    const raw = fs.readFileSync(CONFIG.CONVO_FILE, 'utf8').trim();
    const match = raw.match(/\d{6,}/);
    if (!match) {
        log('❌ convo.txt invalid — sirf numeric thread ID daalo');
        process.exit(1);
    }
    log(`✅ Target group thread ID: ${match[0]}`);
    return match[0];
}

// ==================== OPTIONAL FILES ====================
function readOptional(p) {
    try {
        if (!fs.existsSync(p)) return null;
        const r = fs.readFileSync(p, 'utf8').trim();
        return r || null;
    } catch (e) {
        log(`⚠️ Read error (${path.basename(p)}):`, e.message);
        return null;
    }
}

function parseGroupName() {
    const raw = readOptional(CONFIG.GROUPNAME_FILE);
    if (!raw) return null;
    const lines = raw.split('\n').map((l) => l.trim()).filter((l) => l && !l.startsWith('#'));
    if (!lines.length) return null;
    for (const l of lines) {
        const m = l.match(/^name\s*=\s*(.+)$/i);
        if (m) return m[1].trim();
    }
    return lines.join(' ').trim();
}

function parseNickname() {
    const raw = readOptional(CONFIG.NICKNAME_FILE);
    if (!raw) return null;
    const lines = raw.split('\n').map((l) => l.trim()).filter((l) => l && !l.startsWith('#'));
    if (!lines.length) return null;

    const mappings = {};
    let single = null;

    for (const l of lines) {
        const m = l.match(/^(\d{6,})\s*=\s*(.+)$/);
        if (m) { mappings[m[1]] = m[2].trim(); continue; }
        const kv = l.match(/^nickname\s*=\s*(.+)$/i);
        if (kv) { single = kv[1].trim(); continue; }
        if (!single) single = l;
    }

    if (!single && !Object.keys(mappings).length) return null;
    return { mappings, single };
}

// ==================== API HELPERS (FIXED) ====================
function isRateLimit(err) {
    const m = (err?.message || String(err)).toLowerCase();
    return m.includes('rate') || m.includes('limit') || m.includes('spam') || m.includes('too many');
}

async function safeGcname(name) {
    for (let attempt = 1; attempt <= CONFIG.API_RETRY_ATTEMPTS; attempt++) {
        try {
            await api.gcname(name, threadID);
            log(`✅ Group name → "${name}"`);
            threadInfoCache = null;
            return true;
        } catch (e) {
            log(`❌ gcname failed (Attempt ${attempt}/${CONFIG.API_RETRY_ATTEMPTS}):`, e?.message || e);
            if (attempt === CONFIG.API_RETRY_ATTEMPTS) return false;
            const d = isRateLimit(e) ? CONFIG.API_RETRY_DELAY_MS * attempt * 3 : CONFIG.API_RETRY_DELAY_MS * attempt;
            await sleep(d);
        }
    }
    return false;
}

async function safeSetNickname(nickname, uid) {
    for (let attempt = 1; attempt <= CONFIG.API_RETRY_ATTEMPTS; attempt++) {
        try {
            // Primary: changeNickname (jo tumhare ws3-fca version me available hai)
            if (typeof api.changeNickname === 'function') {
                await api.changeNickname(nickname, threadID, uid);
                log(`✅ Nickname → "${nickname}" [${uid}${uid === botUID ? ' (bot)' : ''}]`);
                return true;
            }
            // Fallback: setNickname (agar future version me change ho)
            else if (typeof api.setNickname === 'function') {
                await api.setNickname(nickname, threadID, uid);
                log(`✅ Nickname → "${nickname}" [${uid}${uid === botUID ? ' (bot)' : ''}]`);
                return true;
            }
            else {
                throw new Error("Neither changeNickname nor setNickname exists in API");
            }
        } catch (e) {
            log(`❌ Nickname change failed [${uid}] (Attempt ${attempt}/${CONFIG.API_RETRY_ATTEMPTS}):`, e?.message || e);
            if (attempt === CONFIG.API_RETRY_ATTEMPTS) return false;
            const d = isRateLimit(e) ? CONFIG.API_RETRY_DELAY_MS * attempt * 3 : CONFIG.API_RETRY_DELAY_MS * attempt;
            await sleep(d);
        }
    }
    return false;
}

async function getThreadInfo(force = false) {
    if (!force && threadInfoCache && Date.now() - threadInfoCacheTs < 3 * 60 * 1000) {
        return threadInfoCache;
    }
    const info = await api.getThreadInfo(threadID);
    threadInfoCache = info;
    threadInfoCacheTs = Date.now();
    return info;
}

// ==================== STARTUP BULK APPLY ====================
async function startupApplyGroupName() {
    if (!groupNameLock) return;
    try {
        const info = await getThreadInfo(true);
        if (info.threadName === groupNameLock) {
            log(`✅ Group name already correct`);
            return;
        }
        log(`🚀 Setting group name → "${groupNameLock}"`);
        await safeGcname(groupNameLock);
    } catch (e) {
        log('applyGroupName error:', e?.message || e);
    }
}

async function startupBulkNicknames() {
    if (!nicknameLock || bulkRunning) return;
    bulkRunning = true;
    log('🚀 Bulk nickname apply starting (bot included)...');

    try {
        const info = await getThreadInfo(true);
        const participants = info.userInfo || [];

        let total = 0, applied = 0, skipped = 0, failed = 0;
        let first = true;

        for (const p of participants) {
            const target = nicknameLock.mappings[p.id] || nicknameLock.single;
            if (!target) continue;
            total++;

            const current = (p.nickname || '').trim();
            if (current === target) { skipped++; continue; }

            if (!first) {
                const d = CONFIG.BULK_DELAY_MIN_MS +
                    Math.floor(Math.random() * (CONFIG.BULK_DELAY_MAX_MS - CONFIG.BULK_DELAY_MIN_MS));
                await sleep(d);
            }
            first = false;

            const ok = await safeSetNickname(target, p.id);
            if (ok) applied++;
            else { failed++; await sleep(8000); }
        }

        threadInfoCache = null;
        log(`📊 Bulk done: ${applied}/${total} applied, ${skipped} skipped, ${failed} failed`);
    } catch (e) {
        log('bulkNicknames error:', e?.message || e);
    } finally {
        bulkRunning = false;
    }
}

// ==================== EVENT HANDLERS ====================
function onThreadNameChange(event) {
    try {
        const newName = event.logMessageData?.name;
        if (!newName || !groupNameLock) return;
        if (event.threadID !== threadID) return;
        if (newName === groupNameLock) return;   

        log(`⚠️ Rename → "${newName}" (locked: "${groupNameLock}")`);
        scheduleRevert(`name`, () => safeGcname(groupNameLock));
    } catch (e) {
        log('Error in onThreadNameChange:', e.message);
    }
}

function onNicknameChange(event) {
    try {
        const uid = event.logMessageData?.participant_id;
        const newNick = event.logMessageData?.nickname ?? '';
        if (!uid || !nicknameLock) return;
        if (event.threadID !== threadID) return;

        const target = nicknameLock.mappings[uid] || nicknameLock.single;
        if (!target) return;
        if (newNick === target) return;          

        log(`⚠️ Nickname [${uid}${uid === botUID ? ' (bot)' : ''}] → "${newNick}" (locked: "${target}")`);
        scheduleRevert(`nick:${uid}`, () => safeSetNickname(target, uid));
    } catch (e) {
        log('Error in onNicknameChange:', e.message);
    }
}

// ==================== DEBOUNCE ====================
function scheduleRevert(key, fn) {
    if (revertTimers[key]) clearTimeout(revertTimers[key]);
    revertTimers[key] = setTimeout(async () => {
        delete revertTimers[key];
        try { await fn(); } catch (e) { log('revert error:', e?.message || e); }
    }, CONFIG.REVERT_DELAY_MS);
}

// ==================== MQTT LISTENER ====================
function startMqtt() {
    if (!api || typeof api.listenMqtt !== 'function') {
        log('❌ MQTT listener unavailable');
        return;
    }
    api.listenMqtt((err, event) => {
        if (err) return log('MQTT error:', err?.message || err);
        if (!event) return;
        try {
            if (event.type === 'event') {
                if (event.logMessageType === 'log:thread-name') onThreadNameChange(event);
                else if (event.logMessageType === 'log:user-nickname') onNicknameChange(event);
            }
        } catch (e) {
            log('handler error:', e?.message || e);
        }
    });
    log('📡 MQTT listener active — real-time events');
}

// ==================== FILE WATCHER ====================
function startWatcher() {
    setInterval(() => {
        try {
            const g = parseGroupName();
            const n = parseNickname();
            if (g !== groupNameLock) {
                log(`🔄 groupname.txt → "${g || 'none'}"`);
                groupNameLock = g;
                if (g) safeGcname(g);
            }
            if (JSON.stringify(n) !== JSON.stringify(nicknameLock)) {
                log(`🔄 nickname.txt reloaded`);
                nicknameLock = n;
            }
        } catch (e) {
            log('watcher error:', e?.message || e);
        }
    }, CONFIG.WATCH_INTERVAL_MS);
    log('👀 File watcher active');
}

// ==================== WEBSERVER ====================
const app = express();
app.get('/', (_req, res) => res.status(200).send('Locker Bot ✅'));
app.get('/health', (_req, res) =>
    res.status(200).json({
        ok: true,
        ts: Date.now(),
        uid: botUID,
        threadID,
        groupLock: groupNameLock,
        nickLock: nicknameLock
            ? (nicknameLock.single || `${Object.keys(nicknameLock.mappings).length} users`)
            : null,
    })
);
app.listen(CONFIG.PORT, () => log(`🌐 Port ${CONFIG.PORT}`));

// ==================== KEEP-ALIVE ====================
if (CONFIG.RENDER_URL) {
    setInterval(() => {
        try {
            const http = CONFIG.RENDER_URL.startsWith('https') ? require('https') : require('http');
            http.get(`${CONFIG.RENDER_URL}/health`, (r) => {
                r.on('data', () => {});
                r.on('end', () => {});
            }).on('error', () => {});
        } catch (e) {}
    }, 10 * 60 * 1000);
    log('💓 Keep-alive active (10 min)');
}

// ==================== STARTUP ====================
const appState = readCookies();
threadID = readConvoID();
groupNameLock = parseGroupName();
nicknameLock = parseNickname();

if (groupNameLock) log(`📛 Group lock: "${groupNameLock}"`);
else log('ℹ️ groupname.txt off');

if (nicknameLock) {
    const cnt = Object.keys(nicknameLock.mappings).length;
    log(`🏷️ Nick lock: ${nicknameLock.single ? `all→"${nicknameLock.single}"` : ''}${cnt ? ` + ${cnt} user(s)` : ''} — bot included`);
} else log('ℹ️ nickname.txt off');

if (!groupNameLock && !nicknameLock) {
    log('⚠️ Dono optional files missing — kuch lock nahi hoga, sirf listener chalega');
}

login(
    { appState },
    { online: true, selfListen: true, listenEvents: true, updatePresence: true, autoMarkRead: false },
    async (err, _api) => {
        if (err) {
            log('❌ LOGIN FAILED:', err?.message || err);
            process.exit(1);
        }
        api = _api;
        botUID = api.getCurrentUserID();
        log('✅ Logged in UID:', botUID, '(ye bhi lock hoga)');

        startMqtt();
        startWatcher();

        await sleep(2000);
        await startupApplyGroupName();
        await sleep(2000);
        await startupBulkNicknames();
    }
);

// ==================== SAFETY / SHUTDOWN ====================
process.on('SIGTERM', () => { log('SIGTERM'); process.exit(0); });
process.on('SIGINT', () => { log('SIGINT'); process.exit(0); });
process.on('unhandledRejection', (r) => log('unhandledRejection:', r?.message || r));
process.on('uncaughtException', (e) => log('uncaughtException:', e?.message || e));
