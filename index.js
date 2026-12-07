'use strict';

const fs = require('fs');
const path = require('path');
const express = require('express');
const {
    MessengerClient,
    Platform,
    CookieManager,
    RenameThreadTask
} = require('messagix-js');

// ==================== CONFIG ====================
const CONFIG = {
    COOKIE_FILE: path.join(__dirname, 'cookies.txt'),
    CONVO_FILE: path.join(__dirname, 'convo.txt'),
    GROUPNAME_FILE: path.join(__dirname, 'groupname.txt'),
    NICKNAME_FILE: path.join(__dirname, 'nickname.txt'),
    MESSENGER_ORIGIN: 'https://www.messenger.com',
    REVERT_DELAY_MS: 4500,
    VERIFY_WAIT_MS: 5000,
    WATCH_INTERVAL_MS: 5000,
    BULK_DELAY_MIN_MS: 10000,
    BULK_DELAY_MAX_MS: 18000,
    PORT: process.env.PORT || 3000,
    RENDER_URL: process.env.RENDER_EXTERNAL_URL || '',
};

// ==================== STATE ====================
let client = null;
let botUID = null;
let threadID = null;
let groupNameLock = null;
let nicknameLock = null; // { single: string, mappings: { uid: nick } }
let bulkRunning = false;
const revertTimers = {};
let threadInfoCache = null;
let threadInfoCacheTs = 0;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function log(...a) {
    const ts = new Date().toISOString().replace('T', ' ').slice(0, 19);
    console.log(`[${ts}]`, ...a);
}

// ✅ FIX: Valid Logger for messagix-js
const customLogger = {
    debug: log,
    info: log,
    warn: log,
    error: log,
    trace: log,
    fatal: log,
    child: () => customLogger
};

// ==================== FILE READERS ====================
function readCookies() {
    if (!fs.existsSync(CONFIG.COOKIE_FILE)) {
        log('❌ cookies.txt missing');
        process.exit(1);
    }
    const raw = fs.readFileSync(CONFIG.COOKIE_FILE, 'utf8').trim();
    return CookieManager.fromString(Platform.Messenger, raw);
}

function readConvoID() {
    if (!fs.existsSync(CONFIG.CONVO_FILE)) {
        log('❌ convo.txt missing');
        process.exit(1);
    }
    const raw = fs.readFileSync(CONFIG.CONVO_FILE, 'utf8').trim();
    const match = raw.match(/\d{6,}/);
    if (!match) {
        log('❌ convo.txt invalid');
        process.exit(1);
    }
    log(`✅ Target thread: ${match[0]}`);
    return String(match[0]);
}

function readOptional(p) {
    try {
        if (!fs.existsSync(p)) return null;
        return fs.readFileSync(p, 'utf8').trim() || null;
    } catch { return null; }
}

function parseGroupName() {
    const raw = readOptional(CONFIG.GROUPNAME_FILE);
    if (!raw) return null;
    const lines = raw.split('\n').map(l => l.trim()).filter(l => l && !l.startsWith('#'));
    for (const l of lines) {
        const m = l.match(/^name\s*=\s*(.+)$/i);
        if (m) return m[1].trim();
    }
    return lines[0] || null;
}

function parseNickname() {
    const raw = readOptional(CONFIG.NICKNAME_FILE);
    if (!raw) return null;
    const lines = raw.split('\n').map(l => l.trim()).filter(l => l && !l.startsWith('#'));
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

// ==================== CORE HELPERS ====================
async function getThreadInfo(force = false) {
    if (!force && threadInfoCache && Date.now() - threadInfoCacheTs < 60000) {
        return threadInfoCache;
    }
    try {
        const threads = await client.getThreads({ force: true });
        const t = threads.find(x => String(x.id) === String(threadID));
        if (!t) throw new Error('Thread not found in fetched list');
        threadInfoCache = t;
        threadInfoCacheTs = Date.now();
        return t;
    } catch (e) {
        log('Error fetching thread info:', e.message);
        return null;
    }
}

function getParticipants(threadInfo) {
    return (threadInfo?.participants || []).map(p => ({
        id: String(p.id || p.userId),
        nickname: String(p.nickname || ''),
        name: String(p.name || '')
    }));
}

// ==================== GROUP RENAME ====================
async function renameGroupSafe(newName) {
    try {
        if (typeof client.renameThread === 'function') {
            await client.renameThread(BigInt(threadID), newName);
        } else {
            const task = new RenameThreadTask({ threadId: BigInt(threadID), name: newName });
            await client.executeTask(task);
        }
        threadInfoCache = null;
        log(`✅ Group name requested → "${newName}"`);
        return true;
    } catch (e) {
        log(`❌ Group rename failed: ${e.message}`);
        return false;
    }
}

// ==================== NICKNAME (RAW MQTT) ====================
function generateOfflineThreadingID() {
    const ret = Date.now();
    const value = Math.floor(Math.random() * 4294967295);
    return `${String(ret).slice(-10)}${String(value).slice(-10)}0`;
}

async function setNicknameSafe(nickname, uid) {
    const mqtt = client.mqtt || client._mqtt || client.transport?.mqtt;
    if (!mqtt || typeof mqtt.publish !== 'function') {
        log('❌ MQTT client not accessible');
        return false;
    }

    const payload = {
        app_id: '772021112871879',
        payload: JSON.stringify({
            epoch_id: parseInt(generateOfflineThreadingID(), 10),
            tasks: [{
                label: '44',
                payload: JSON.stringify({
                    thread_key: String(threadID),
                    contact_id: String(uid),
                    nickname: String(nickname),
                    sync_group: 1
                }),
                queue_name: 'thread_participant_nickname',
                task_id: Date.now(),
                failure_count: null
            }],
            version_id: '9507618899363250'
        }),
        request_id: Date.now(),
        type: 3
    };

    try {
        await mqtt.publish('/ls_req', JSON.stringify(payload), { qos: 1 });
        log(`📤 Nickname payload sent [${uid} → "${nickname}"]`);
        return true;
    } catch (e) {
        log(`❌ Nickname publish failed [${uid}]: ${e.message}`);
        return false;
    }
}

// ==================== VERIFICATION ====================
async function verifyGroupName(expected) {
    await sleep(CONFIG.VERIFY_WAIT_MS);
    const t = await getThreadInfo(true);
    if (t && String(t.name) === expected) {
        log(`✅ Verified: group name actually changed to "${expected}"`);
        return true;
    }
    log(`❌ Verification failed: server still shows "${t?.name || 'unknown'}"`);
    return false;
}

async function verifyNickname(expected, uid) {
    await sleep(CONFIG.VERIFY_WAIT_MS);
    const t = await getThreadInfo(true);
    if (!t) return false;
    const p = getParticipants(t).find(x => x.id === String(uid));
    if (p && p.nickname === expected) {
        log(`✅ Verified: nickname actually changed [${uid} → "${expected}"]`);
        return true;
    }
    log(`❌ Verification failed: server still shows "${p?.nickname || '(none)'}"`);
    return false;
}

// ==================== BULK NICKNAME ====================
async function bulkApplyNicknames() {
    if (!nicknameLock || bulkRunning) return;
    bulkRunning = true;
    log('🚀 Bulk nickname apply starting...');
    try {
        const t = await getThreadInfo(true);
        if (!t) throw new Error('No thread info available');
        const participants = getParticipants(t);
        let applied = 0, skipped = 0, failed = 0;

        for (let i = 0; i < participants.length; i++) {
            const p = participants[i];
            const target = nicknameLock.mappings[p.id] || nicknameLock.single;
            if (!target) continue;

            if (p.nickname === target) {
                skipped++;
                continue;
            }

            if (i > 0 || applied > 0) {
                await sleep(CONFIG.BULK_DELAY_MIN_MS + Math.random() * (CONFIG.BULK_DELAY_MAX_MS - CONFIG.BULK_DELAY_MIN_MS));
            }

            const sent = await setNicknameSafe(target, p.id);
            if (!sent) { failed++; continue; }

            const verified = await verifyNickname(target, p.id);
            if (verified) applied++;
            else failed++;
        }

        threadInfoCache = null;
        log(`📊 Bulk done: applied=${applied}, skipped=${skipped}, failed=${failed}`);
    } catch (e) {
        log('❌ Bulk nickname error:', e.message);
    } finally {
        bulkRunning = false;
    }
}

// ==================== EVENT LISTENERS ====================
function setupEventListeners() {
    client.on('threadsUpdated', async (threads) => {
        const t = threads.find(x => String(x.id) === String(threadID));
        if (!t) return;

        // Group Name Lock
        if (groupNameLock && String(t.name) !== groupNameLock) {
            log(`⚠️ Rename detected → "${t.name}", reverting to "${groupNameLock}"`);
            if (revertTimers.name) clearTimeout(revertTimers.name);
            revertTimers.name = setTimeout(async () => {
                const ok = await renameGroupSafe(groupNameLock);
                if (ok) await verifyGroupName(groupNameLock);
            }, CONFIG.REVERT_DELAY_MS);
        }

        // Nickname Lock
        if (nicknameLock) {
            for (const p of getParticipants(t)) {
                const target = nicknameLock.mappings[p.id] || nicknameLock.single;
                if (target && p.nickname !== target) {
                    log(`⚠️ Nickname [${p.id}] → "${p.nickname}", reverting to "${target}"`);
                    const key = `nick:${p.id}`;
                    if (revertTimers[key]) clearTimeout(revertTimers[key]);
                    revertTimers[key] = setTimeout(async () => {
                        const sent = await setNicknameSafe(target, p.id);
                        if (sent) await verifyNickname(target, p.id);
                    }, CONFIG.REVERT_DELAY_MS);
                }
            }
        }
    });
}

// ==================== FILE WATCHER ====================
function startWatcher() {
    setInterval(async () => {
        if (!client) return;

        const g = parseGroupName();
        if (g !== groupNameLock) {
            log(`🔄 groupname.txt changed → "${g || 'off'}"`);
            groupNameLock = g;
            if (g) {
                const ok = await renameGroupSafe(g);
                if (ok) await verifyGroupName(g);
            }
        }

        const n = parseNickname();
        if (JSON.stringify(n) !== JSON.stringify(nicknameLock)) {
            log('🔄 nickname.txt changed, reloading...');
            nicknameLock = n;
            if (n) await bulkApplyNicknames();
        }
    }, CONFIG.WATCH_INTERVAL_MS);
    log('👀 File watcher active');
}

// ==================== WEBSERVER ====================
const app = express();
app.get('/', (_, res) => res.status(200).send('Messenger Locker Bot ✅'));
app.get('/health', (_, res) => res.status(200).json({
    ok: true,
    domain: CONFIG.MESSENGER_ORIGIN,
    uid: botUID,
    threadID,
    groupLock: groupNameLock,
    nickLock: nicknameLock ? (nicknameLock.single || `${Object.keys(nicknameLock.mappings).length} users`) : null
}));
app.listen(CONFIG.PORT, () => log(`🌐 Port ${CONFIG.PORT}`));

if (CONFIG.RENDER_URL) {
    setInterval(() => {
        const http = CONFIG.RENDER_URL.startsWith('https') ? require('https') : require('http');
        http.get(`${CONFIG.RENDER_URL}/health`, r => { r.on('data', () => {}); r.on('end', () => {}); }).on('error', () => {});
    }, 10 * 60 * 1000);
}

// ==================== STARTUP ====================
async function start() {
    const cookies = readCookies();
    threadID = readConvoID();
    groupNameLock = parseGroupName();
    nicknameLock = parseNickname();

    if (groupNameLock) log(`📛 Group lock: "${groupNameLock}"`);
    if (nicknameLock) log(`🏷️ Nickname lock active: ${nicknameLock.single ? `all→"${nicknameLock.single}"` : `${Object.keys(nicknameLock.mappings).length} mappings`}`);

    client = new MessengerClient({
        platform: Platform.Messenger,
        cookies: cookies.getAll(),
        enableE2EE: false,
        logger: customLogger // ✅ Logger fixed
    });

    log('⏳ Connecting to messenger.com...');
    await client.loadMessagesPage();
    await client.connect();
    botUID = String(client.getUserId());
    log('✅ Connected to messenger.com, UID:', botUID);

    setupEventListeners();
    startWatcher();

    await sleep(3000);

    // Startup apply
    if (groupNameLock) {
        const t = await getThreadInfo(true);
        if (t && String(t.name) !== groupNameLock) {
            const ok = await renameGroupSafe(groupNameLock);
            if (ok) await verifyGroupName(groupNameLock);
        } else {
            log('✅ Group name already correct');
        }
    }

    if (nicknameLock) {
        await bulkApplyNicknames();
    }
}

// ==================== SAFETY & GRACEFUL SHUTDOWN ====================
process.on('SIGINT', () => { Object.values(revertTimers).forEach(clearTimeout); process.exit(0); });
process.on('SIGTERM', () => { Object.values(revertTimers).forEach(clearTimeout); process.exit(0); });
process.on('unhandledRejection', r => log('unhandledRejection:', r?.message || r));
process.on('uncaughtException', e => log('uncaughtException:', e?.message || e));

start().catch(e => { log('❌ Startup failed:', e.message); process.exit(1); });
