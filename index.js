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
let nicknameLock = null;      // { mappings: {uid: nick}, single: string|null }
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
    return String(match[0]);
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

/**
 * nickname.txt formats:
 *   1. Plain (sabhi members same, bot included):
 *        Raj
 *   2. Per-user (bot ka bhi mapping daal sakte ho):
 *        9876543210=Raj
 *        1111111111=Mishra
 *   3. Mixed:
 *        Raj
 *        9876543210=Mishra
 */
function parseNickname() {
    const raw = readOptional(CONFIG.NICKNAME_FILE);
    if (!raw) return null;
    const lines = raw.split('\n').map((l) => l.trim()).filter((l) => l && !l.startsWith('#'));
    if (!lines.length) return null;

    const mappings = {};
    let single = null;

    for (const l of lines) {
        const m = l.match(/^(\d{6,})\s*=\s*(.+)$/);
        if (m) { mappings[String(m[1])] = m[2].trim(); continue; }
        const kv = l.match(/^nickname\s*=\s*(.+)$/i);
        if (kv) { single = kv[1].trim(); continue; }
        if (!single) single = l;
    }

    if (!single && !Object.keys(mappings).length) return null;
    return { mappings, single };
}

// ==================== API HELPERS ====================
function isRateLimit(err) {
    const m = (err?.message || err?.error || String(err)).toLowerCase();
    return m.includes('rate') || m.includes('limit') || m.includes('spam') || m.includes('too many');
}

function callApi(fn, ...args) {
    return new Promise((resolve, reject) => {
        if (typeof fn !== 'function') {
            return reject(new Error('API method is not a function'));
        }
        let attempt = 0;
        const run = () => {
            attempt++;
            let settled = false;
            const done = (err, data) => {
                if (settled) return;
                settled = true;
                if (err) {
                    if (attempt < CONFIG.API_RETRY_ATTEMPTS) {
                        const d = isRateLimit(err)
                            ? CONFIG.API_RETRY_DELAY_MS * attempt * 3
                            : CONFIG.API_RETRY_DELAY_MS * attempt;
                        log(`API retry ${attempt}/${CONFIG.API_RETRY_ATTEMPTS} in ${d}ms`);
                        setTimeout(run, d);
                    } else {
                        reject(err);
                    }
                } else {
                    resolve(data);
                }
            };

            try {
                const res = fn(...args, done);
                if (res && typeof res.then === 'function') {
                    res.then(
                        (data) => done(null, data),
                        (err) => done(err)
                    );
                }
            } catch (e) {
                done(e);
            }
        };
        run();
    });
}

function resolveTitleSetter(clientApi) {
    if (!clientApi) return null;
    return clientApi.gcname || clientApi.setTitle || clientApi.changeThreadName || null;
}

async function safeGcname(name) {
    try {
        const setter = resolveTitleSetter(api);
        if (!setter) {
            log('❌ Group title setter method not found on api (gcname / setTitle missing)');
            return false;
        }
        await callApi(setter, String(name), String(threadID));
        log(`✅ Group name → "${name}"`);
        threadInfoCache = null;
        return true;
    } catch (e) {
        log(`❌ gcname failed:`, e?.message || e?.error || e);
        return false;
    }
}

async function safeSetNickname(nickname, uid) {
    try {
        if (typeof api?.setNickname !== 'function') {
            log('❌ setNickname method not found on api');
            return false;
        }
        await callApi(api.setNickname, String(nickname), String(threadID), String(uid));
        log(`✅ Nickname → "${nickname}" [${uid}${String(uid) === String(botUID) ? ' (bot)' : ''}]`);
        return true;
    } catch (e) {
        log(`❌ setNickname failed [${uid}]:`, e?.message || e?.error || e);
        return false;
    }
}

async function getThreadInfo(force = false) {
    if (!force && threadInfoCache && Date.now() - threadInfoCacheTs < 3 * 60 * 1000) {
        return threadInfoCache;
    }
    const info = await callApi(api.getThreadInfo, String(threadID));
    threadInfoCache = info;
    threadInfoCacheTs = Date.now();
    return info;
}

// ==================== STARTUP BULK APPLY ====================
async function startupApplyGroupName() {
    if (!groupNameLock) return;
    try {
        log(`🔎 Checking current group name for thread ${threadID}...`);
        const info = await getThreadInfo(true);
        const currentTitle = (info?.threadName ?? info?.name ?? '').trim();
        if (currentTitle === groupNameLock) {
            log(`✅ Group name already correct ("${groupNameLock}")`);
            return;
        }
        log(`🚀 Setting group name → "${groupNameLock}" (was: "${currentTitle || 'none'}")`);
        await safeGcname(groupNameLock);
    } catch (e) {
        log('applyGroupName error:', e?.message || e?.error || e);
    }
}

async function startupBulkNicknames() {
    if (!nicknameLock || bulkRunning) return;
    bulkRunning = true;
    log('🚀 Bulk nickname apply starting (bot included)...');

    try {
        const info = await getThreadInfo(true);
        const participants = info?.userInfo || info?.participantIDs?.map((id) => ({ id })) || [];

        let total = 0, applied = 0, skipped = 0, failed = 0;
        let first = true;

        for (const p of participants) {
            const uid = String(p.id || p.userID || p || '');
            if (!uid) continue;
            const target = nicknameLock.mappings[uid] || nicknameLock.single;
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

            const ok = await safeSetNickname(target, uid);
            if (ok) applied++;
            else { failed++; await sleep(8000); }
        }

        threadInfoCache = null;
        log(`📊 Bulk done: ${applied}/${total} applied, ${skipped} skipped, ${failed} failed`);
    } catch (e) {
        log('bulkNicknames error:', e?.message || e?.error || e);
    } finally {
        bulkRunning = false;
    }
}

// ==================== EVENT HANDLERS ====================
function onThreadNameChange(event) {
    const newName = event.logMessageData?.name ?? event.logMessageData?.threadName;
    if (newName === undefined || newName === null || !groupNameLock) return;
    if (String(event.threadID) !== String(threadID)) return;
    if (String(newName) === groupNameLock) return;   // own revert skip

    log(`⚠️ Rename → "${newName}" (locked: "${groupNameLock}")`);
    scheduleRevert('name', () => safeGcname(groupNameLock));
}

function onNicknameChange(event) {
    const uid = event.logMessageData?.participant_id ?? event.logMessageData?.user_id;
    const newNick = event.logMessageData?.nickname ?? '';
    if (!uid || !nicknameLock) return;
    if (String(event.threadID) !== String(threadID)) return;

    const uidStr = String(uid);
    const target = nicknameLock.mappings[uidStr] || nicknameLock.single;
    if (!target) return;
    if (String(newNick) === target) return;          // own revert skip

    log(`⚠️ Nickname [${uidStr}${uidStr === String(botUID) ? ' (bot)' : ''}] → "${newNick}" (locked: "${target}")`);
    scheduleRevert(`nick:${uidStr}`, () => safeSetNickname(target, uidStr));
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
        if (!api) return;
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
                if (nicknameLock) startupBulkNicknames();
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
        botUID = String(api.getCurrentUserID());
        log('✅ Logged in UID:', botUID, '(ye bhi lock hoga)');

        startMqtt();
        startWatcher();

        await sleep(5000);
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
