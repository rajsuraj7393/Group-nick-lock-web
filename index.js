'use strict';

const fs = require('fs');
const path = require('path');
const express = require('express');
const axios = require('axios');
const yts = require('yt-search');
const ytdl = require('ytdl-core');
const google = require('googlethis');
const { login } = require('ws3-fca');

// ==================== CONFIG ====================
const CONFIG = {
    COOKIE_FILE: path.join(__dirname, 'cookies.txt'),
    CONVO_FILE: path.join(__dirname, 'convo.txt'),
    GROUPNAME_FILE: path.join(__dirname, 'groupname.txt'),
    NICKNAME_FILE: path.join(__dirname, 'nickname.txt'),
    REVERT_DELAY_MS: 4500,
    BULK_DELAY_MIN_MS: 10000,          // 10s min delay (rate-limit safe)
    BULK_DELAY_MAX_MS: 18000,          // 18s max delay (rate-limit safe)
    VERIFY_WAIT_MS: 6000,              // bulk ke baad check karne se pehle wait
    WATCH_INTERVAL_MS: 5000,
    PORT: process.env.PORT || 3000,
    RENDER_URL: process.env.RENDER_EXTERNAL_URL || '',
    API_RETRY_ATTEMPTS: 3,
    API_RETRY_DELAY_MS: 4000,
    PREFIX: process.env.BOT_PREFIX || '/',
    ADMIN_ID: String(process.env.ADMIN_ID || ''),
    AUTO_REACT: true,
    ANTI_OUT: true,
    AUTO_WELCOME: true,
    BOT_MENTION_REPLY: true,
};

// ==================== STATE ====================
let api = null;
let botUID = null;
let threadID = null;
let groupNameLock = null;
let nicknameLock = null;      // { mappings: {uid: nick}, single: string|null }
const revertTimers = {};
const fytTimers = {};
let threadInfoCache = null;
let threadInfoCacheTs = 0;
let bulkRunning = false;
let fallbackReqNum = 0;
let fallbackTaskNum = 0;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ==================== DATA LISTS ====================
const hindiShayaris = [
    "तुम्हारे बिना दिन अधूरे हैं, रातें बेज़ान हैं 💔\nतुम्हारी यादें हर दम साथ हैं, दिल में तुम्हारा ही नाम है ❤️",
    "तुम्हारी मुस्कुराहट का है जादू, दिल को बेज़ार कर जाती हो 💕\nतुम्हारे पास हूँ तो सब कुछ सही है, तुम्हारे बिना सब कुछ गलत है ❤️",
    "प्यार की बातें करते हैं, दिल की सुनते हैं 💖\nतुम्हारे साथ हर पल खास है, यादें बन जाती हैं हमेशा ❤️",
    "दिल न लगा बैठा तुमसे तो सब ठीक था 💔\nअब तो तुम ही मेरा सब कुछ हो गए हो ❤️",
    "तुम्हारी याद में रातें जागता हूँ 😔\nतुम्हारे पास होने का सपना देखता हूँ हर दिन ❤️",
    "प्यार का यह सफर खूबसूरत है, तुम मेरे साथ हो 💕\nहमेशा ऐसे ही साथ रहेंगे हम दोनों ❤️",
    "तुम्हारा साथ ही मेरी खुशियों का राज़ है 🥰\nतुम्हारे बिना दिन अधूरा रह जाता है ❤️",
    "दिल की बातें कहता हूँ तुमसे 💭\nतुम बहुत प्यारे हो मेरे लिए ❤️"
];

const reactions = [
    '🥵', '💋', '☔', '🤍', '😇', '🩷', '🫶🏻', '😚', '😎', '✅', '😜', '🖤', '💙', '🩵',
    '💜', '💚', '💛', '💟', '💌', '💗', '❤️‍🔥', '❤️‍🩹', '💝', '☘️', '🍁', '🍄', '🌻',
    '🏵️', '🏖️', '🏆', '🎁', '🎀', '😁', '😀', '🥳', '🥰', '😱'
];

const mastiReplies = [
    "TER1 BEHEN K1 CHOOT KO MUJHE CHODNE ME B4D4 M4Z4 4RH4 H41 BEHENCHOD KE D1NNE K1N4R K1 4UL44D HEHEHEHEH <3😆",
    "TER1 TER1 BEHEN K1 CHOOT TO K4L4P K4L4P KE LOWD4 CHUSE J44 RH1 H41 HEN HEN BEHENCHOD KE D1NNE =]]😂",
    "44J4 BEHCOD KE LOWDE TER1 BEHEN K1 CHOOT KO M41 CHOD J4UNG4 LOWDE KE B44L R4ND1 KE D1NNE =]]😎",
    "TER1 BEHEN K1 CHOOT =]] F4T1 J44 RH1 H41 BHOSD KE B| TER1 BEHEN K1 CHOOT 1TN4 K4L4P K1YO RH1 H41 REEE R4ND1 KE B4CHEW =]]😜",
    "TER1 BEHEN KE BHOSDE ME M41 LOWD4 D44L KR TER1 BEHEN K1 CHOOT KO M41 CHOD J4UNG4 LOWDE KE B4CHEW 44J4 BEHCOD KE LOWDE =]]🤣",
    "TER1 B44J1 K1 CHOOT ME M41 SUNEH4R1 LOWDE KE 4T4KDEER L4G4 DUNG4 R44ND KE B4CHEW K1 TER1 BEHEN K1 BOOR K4PTE T4B4H1G1 LOWDE <3🔥",
    "TER1 BEHEN K1 CHOOT KO M41 CHOD M4RU BEHENCHOD KE LOWDE R4ND1 KE D1NNE =]]💕",
    "TER1 BEHEN K1 G44ND ME M41 LOWD4 M4RUNG4 BHOSD CHOD KE 4UL44D S4LE G4NDE N44L1 KE G4NDE B4CHEW BHOSDKE =]]😏",
    "M41 TER1 M44 KO K41SE CHODT4 HUN 44J TUJHE Y44D D1L4 DUNG4 R444ND KE B4CHEW :v 44J M41 TUJHE RUL RUL4 KE CHODUNG4 BEHHNCHOD KE D1NNE :v😂",
    "MERE B4CHEW 44J4 MERE LOWDE _||_ PE JHOOM M4THERCHOD KE GH4ST1 KE B4CHEW <3 TER1 BEHEN K1 CHOOT ME M41 B4ST1 B4S4 DU :v🤭",
    "4J4 =]] REG1ST44N KE D1NNE TER1 BEHEN K1 G44ND M4RU LOWDE KE D1NNE B|😁",
    "R4ND1 1NSH44N KE R4ND1 B4CHEW TER1 BEHEN K1 CHOOT KO M41 CHODTE J4UNG4 LOWDE KE D1NNE TER1 BEHEN K1 G44ND KO M41 CHEER J4U =]] 😘"
];

const funnyMemesQueries = [
    'hindi funny memes',
    'adult hindi memes',
    'dogesh bhai memes',
    'english funny memes',
    'hindi comedy memes',
    'indian memes',
    'viral funny memes'
];

const intelligentReplies = [
    "Haan bhai, kya bol rhe ho?",
    "Mujhe samjh aaya. Sunne mein interest hai 👂",
    "Ye toh interesting baat hai 🤔",
    "Handle kar, mein samajhta hoon 💪",
    "Jo bhi bolo, main sath hoon 🔥",
    "Bilkul sahi kaha tumne! 👍",
    "Mujhe ye baat pasand ayi 😊",
    "Arre, ye serious matter hai",
    "Samjh gaya bhai, samjh gaya 😎",
    "Haan haan, main sunta hu sab kuch 👌"
];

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
        log('❌ cookies.txt missing');
        process.exit(1);
    }
    const raw = fs.readFileSync(CONFIG.COOKIE_FILE, 'utf8').trim();
    const state = parseCookieString(raw);
    if (!state.length) {
        log('❌ cookies.txt invalid');
        process.exit(1);
    }
    log(`✅ ${state.length} cookies parsed`);
    return state;
}

// ==================== CONVO (REQUIRED) ====================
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
        if (m) { mappings[String(m[1])] = m[2].trim(); continue; }
        const kv = l.match(/^nickname\s*=\s*(.+)$/i);
        if (kv) { single = kv[1].trim(); continue; }
        if (!single) single = l;
    }
    if (!single && !Object.keys(mappings).length) return null;
    return { mappings, single };
}

// ==================== MQTT INJECTION LOGIC ====================
function generateOfflineThreadingID() {
    const ret = Date.now();
    const value = Math.floor(Math.random() * 4294967295);
    const str_value = ("" + value).length > 10 ? ("" + value).substring(0, 10) : "" + value;
    const timestamp = ("" + ret).length > 10 ? ("" + ret).substring(0, 10) : "" + ret;
    return (timestamp + str_value) + "0";
}

function getMqttClient(clientApi) {
    const ctx = clientApi?.ctx || clientApi?.context || {};
    return ctx.mqttClient || clientApi?.mqttClient || null;
}

function injectApis(clientApi) {
    if (!clientApi) return;
    const ctx = clientApi.ctx || clientApi.context || {};

    if (typeof clientApi.setNickname !== 'function') {
        clientApi.setNickname = function (nickname, tID, participantID, callback) {
            return new Promise((resolve, reject) => {
                const _callback = callback || ((err, d) => (err ? reject(err) : resolve(d || { success: true })));
                const mqttClient = getMqttClient(clientApi);
                if (!mqttClient) return _callback(new Error('MQTT client not ready yet'));

                let reqNum, taskNum;
                if (ctx && ctx.wsReqNumber !== undefined && ctx.wsTaskNumber !== undefined) {
                    ctx.wsReqNumber += 1;
                    ctx.wsTaskNumber += 1;
                    reqNum = ctx.wsReqNumber;
                    taskNum = ctx.wsTaskNumber;
                } else {
                    fallbackReqNum += 1;
                    fallbackTaskNum += 1;
                    reqNum = fallbackReqNum;
                    taskNum = fallbackTaskNum;
                }

                const appID = ctx.appID || "2220391788200892";
                const queryPayload = {
                    thread_key: String(tID),
                    contact_id: String(participantID),
                    nickname: String(nickname),
                    sync_group: 1,
                };

                const query = {
                    failure_count: null,
                    label: '44',
                    payload: JSON.stringify(queryPayload),
                    queue_name: 'thread_participant_nickname',
                    task_id: taskNum,
                };

                const context = {
                    app_id: appID,
                    payload: {
                        epoch_id: parseInt(generateOfflineThreadingID(), 10),
                        tasks: [query],
                        version_id: '24631415369801570',
                    },
                    request_id: reqNum,
                    type: 3,
                };
                context.payload = JSON.stringify(context.payload);

                mqttClient.publish('/ls_req', JSON.stringify(context), { qos: 1, retain: false }, (err) => {
                    if (err) _callback(err);
                    else _callback(null, { success: true });
                });
            });
        };
        clientApi.changeNickname = clientApi.setNickname;
        log('🔧 Injected setNickname API');
    }

    if (typeof clientApi.gcname !== 'function') {
        clientApi.gcname = function (newName, tID, callback) {
            return new Promise((resolve, reject) => {
                const _callback = callback || ((err, d) => (err ? reject(err) : resolve(d || { success: true })));
                const mqttClient = getMqttClient(clientApi);
                if (!mqttClient) return _callback(new Error('MQTT client not ready yet'));

                let reqNum, taskNum;
                if (ctx && ctx.wsReqNumber !== undefined && ctx.wsTaskNumber !== undefined) {
                    ctx.wsReqNumber += 1;
                    ctx.wsTaskNumber += 1;
                    reqNum = ctx.wsReqNumber;
                    taskNum = ctx.wsTaskNumber;
                } else {
                    fallbackReqNum += 1;
                    fallbackTaskNum += 1;
                    reqNum = fallbackReqNum;
                    taskNum = fallbackTaskNum;
                }

                const appID = ctx.appID || "2220391788200892";
                const queryPayload = {
                    thread_key: String(tID),
                    thread_name: String(newName),
                    sync_group: 1,
                };

                const query = {
                    failure_count: null,
                    label: '32',
                    payload: JSON.stringify(queryPayload),
                    queue_name: String(tID),
                    task_id: taskNum,
                };

                const context = {
                    app_id: appID,
                    payload: {
                        epoch_id: parseInt(generateOfflineThreadingID(), 10),
                        tasks: [query],
                        version_id: '24631415369801570',
                    },
                    request_id: reqNum,
                    type: 3,
                };
                context.payload = JSON.stringify(context.payload);

                mqttClient.publish('/ls_req', JSON.stringify(context), { qos: 1, retain: false }, (err) => {
                    if (err) _callback(err);
                    else _callback(null, { success: true });
                });
            });
        };
        log('🔧 Injected gcname API');
    }
}

// ==================== API HELPERS ====================
function isRateLimit(err) {
    const m = (err?.message || String(err)).toLowerCase();
    return m.includes('rate') || m.includes('limit') || m.includes('spam') || m.includes('too many');
}

function callThreadInfo(tID) {
    return new Promise((resolve, reject) => {
        if (typeof api?.getThreadInfo !== 'function') {
            return reject(new Error('getThreadInfo not available'));
        }
        let settled = false;
        const done = (err, data) => {
            if (settled) return;
            settled = true;
            if (err) reject(err);
            else resolve(data);
        };
        try {
            const res = api.getThreadInfo(String(tID), done);
            if (res && typeof res.then === 'function') {
                res.then((d) => done(null, d), (e) => done(e));
            }
        } catch (e) {
            done(e);
        }
    });
}

function callUserInfo(uid) {
    return new Promise((resolve, reject) => {
        if (typeof api?.getUserInfo !== 'function') {
            return reject(new Error('getUserInfo not available'));
        }
        let settled = false;
        const done = (err, data) => {
            if (settled) return;
            settled = true;
            if (err) reject(err);
            else resolve(data);
        };
        try {
            const res = api.getUserInfo(String(uid), done);
            if (res && typeof res.then === 'function') {
                res.then((d) => done(null, d), (e) => done(e));
            }
        } catch (e) {
            done(e);
        }
    });
}

function addUserSafe(uid, tID) {
    return new Promise((resolve, reject) => {
        if (typeof api?.addUserToGroup !== 'function') {
            return reject(new Error('addUserToGroup not available'));
        }
        let settled = false;
        const done = (err, data) => {
            if (settled) return;
            settled = true;
            if (err) reject(err);
            else resolve(data);
        };
        try {
            const res = api.addUserToGroup(String(uid), String(tID), done);
            if (res && typeof res.then === 'function') {
                res.then((d) => done(null, d), (e) => done(e));
            }
        } catch (e) {
            done(e);
        }
    });
}

function sendMsg(msg, tID = threadID) {
    return new Promise((resolve) => {
        if (!api || typeof api.sendMessage !== 'function') return resolve();
        try {
            api.sendMessage(msg, String(tID), () => resolve());
        } catch (e) {
            resolve();
        }
    });
}

async function sendImageFromUrl(imageUrl, bodyText, tID = threadID, extraOptions = {}) {
    const fileName = path.resolve(__dirname, `temp_${Date.now()}_${Math.random().toString(36).slice(2)}.jpg`);
    try {
        const writer = fs.createWriteStream(fileName);
        const imgRes = await axios({
            url: imageUrl,
            method: 'GET',
            responseType: 'stream',
            timeout: 15000,
        });
        imgRes.data.pipe(writer);
        await new Promise((resolve, reject) => {
            writer.on('finish', resolve);
            writer.on('error', reject);
        });

        await new Promise((resolve) => {
            api.sendMessage(
                {
                    body: bodyText,
                    attachment: fs.createReadStream(fileName),
                    ...extraOptions,
                },
                String(tID),
                () => resolve()
            );
        });
        return true;
    } catch (e) {
        return false;
    } finally {
        try { if (fs.existsSync(fileName)) fs.unlinkSync(fileName); } catch (_) {}
    }
}

async function safeGcname(name) {
    injectApis(api);
    for (let attempt = 1; attempt <= CONFIG.API_RETRY_ATTEMPTS; attempt++) {
        try {
            await api.gcname(String(name), String(threadID));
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
    injectApis(api);
    for (let attempt = 1; attempt <= CONFIG.API_RETRY_ATTEMPTS; attempt++) {
        try {
            await api.setNickname(String(nickname), String(threadID), String(uid));
            log(`✅ Nickname → "${nickname}" [${uid}${String(uid) === String(botUID) ? ' (bot)' : ''}]`);
            return true;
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
    if (!force && threadInfoCache && Date.now() - threadInfoCacheTs < 3 * 60 * 1000) return threadInfoCache;
    const info = await callThreadInfo(threadID);
    threadInfoCache = info;
    threadInfoCacheTs = Date.now();
    return info;
}

function extractParticipants(info) {
    const map = new Map();
    if (Array.isArray(info?.userInfo)) {
        for (const p of info.userInfo) {
            const uid = String(p?.id || p?.userID || '');
            if (!uid) continue;
            const nick = String(p?.nickname ?? info?.nicknames?.[uid] ?? '').trim();
            map.set(uid, { id: uid, nickname: nick });
        }
    }
    if (Array.isArray(info?.participantIDs)) {
        for (const id of info.participantIDs) {
            const uid = String(id || '');
            if (!uid) continue;
            if (!map.has(uid)) {
                const nick = String(info?.nicknames?.[uid] ?? '').trim();
                map.set(uid, { id: uid, nickname: nick });
            }
        }
    }
    if (botUID && !map.has(String(botUID))) {
        const nick = String(info?.nicknames?.[String(botUID)] ?? '').trim();
        map.set(String(botUID), { id: String(botUID), nickname: nick });
    }
    return Array.from(map.values());
}

function randomBulkDelay() {
    return CONFIG.BULK_DELAY_MIN_MS +
        Math.floor(Math.random() * (CONFIG.BULK_DELAY_MAX_MS - CONFIG.BULK_DELAY_MIN_MS));
}

// ==================== STARTUP BULK APPLY ====================
async function startupApplyGroupName() {
    if (!groupNameLock) return;
    try {
        const info = await getThreadInfo(true);
        const current = String(info?.threadName ?? info?.name ?? '').trim();
        if (current === groupNameLock) {
            log(`✅ Group name already correct`);
            return;
        }
        log(`🚀 Setting group name → "${groupNameLock}"`);
        await safeGcname(groupNameLock);
    } catch (e) {
        log('applyGroupName error:', e?.message || e);
    }
}

async function verifyAndRetryNicknames() {
    if (!nicknameLock) return;
    try {
        await sleep(CONFIG.VERIFY_WAIT_MS);
        const info = await getThreadInfo(true);
        const participants = extractParticipants(info);
        const pending = [];

        for (const p of participants) {
            const target = nicknameLock.mappings[p.id] || nicknameLock.single;
            if (!target) continue;
            if (p.nickname !== target) {
                pending.push({ uid: p.id, target, current: p.nickname });
            }
        }

        if (!pending.length) {
            log(`✅ All target nicknames verified on server`);
            return;
        }

        log(`🔁 ${pending.length} member(s) still not matching — retrying one by one...`);
        for (let i = 0; i < pending.length; i++) {
            if (!nicknameLock) break;
            const item = pending[i];
            const currentTarget = nicknameLock.mappings[item.uid] || nicknameLock.single;
            if (!currentTarget) continue;
            if (i > 0) await sleep(randomBulkDelay());
            await safeSetNickname(currentTarget, item.uid);
        }
        threadInfoCache = null;
    } catch (e) {
        log('verifyAndRetryNicknames error:', e?.message || e);
    }
}

async function startupBulkNicknames() {
    if (!nicknameLock || bulkRunning) return;
    bulkRunning = true;
    log('🚀 Bulk nickname apply starting (bot included)...');
    try {
        const info = await getThreadInfo(true);
        const participants = extractParticipants(info);
        let total = 0, applied = 0, skipped = 0, failed = 0;
        let first = true;

        for (const p of participants) {
            const target = nicknameLock.mappings[p.id] || nicknameLock.single;
            if (!target) continue;
            total++;

            if (p.nickname === target) {
                skipped++;
                continue;
            }

            if (!first) {
                await sleep(randomBulkDelay());
            }
            first = false;

            const ok = await safeSetNickname(target, p.id);
            if (ok) applied++;
            else {
                failed++;
                await sleep(10000);
            }
        }

        threadInfoCache = null;
        log(`📊 Bulk done: ${applied}/${total} applied, ${skipped} skipped, ${failed} failed`);
        await verifyAndRetryNicknames();
    } catch (e) {
        log('bulkNicknames error:', e?.message || e);
    } finally {
        bulkRunning = false;
    }
}

// ==================== COMMANDS & EXTRA FEATURES ====================
function isAdminUser(senderID) {
    if (!CONFIG.ADMIN_ID) return false;
    return String(senderID) === String(CONFIG.ADMIN_ID);
}

async function handleCommand(event) {
    const { senderID, body } = event;
    const evThreadID = String(event.threadID);
    const prefix = CONFIG.PREFIX;
    if (!body || !body.startsWith(prefix)) return;

    const args = body.slice(prefix.length).trim().split(/\s+/);
    const command = (args.shift() || '').toLowerCase();
    const admin = isAdminUser(senderID);

    if (command === 'help') {
        const helpMsg =
            `🤖 BOT COMMANDS (${prefix})\n\n` +
            `${prefix}help - Show commands\n` +
            `${prefix}music <song> - Search & stream audio\n` +
            `${prefix}video <song> - Search & stream video\n` +
            `${prefix}boysdpz / ${prefix}girlsdpz / ${prefix}couplesdpz - Random DP\n` +
            `${prefix}shayaris - Random Hindi shayari + pic\n` +
            `${prefix}funny - Funny meme pic\n` +
            `${prefix}ai <query> - Ask AI\n\n` +
            `Admin Only:\n` +
            `${prefix}fyt on <name> - Start FYT spam (10-15s)\n` +
            `${prefix}fyt off <name> - Stop FYT spam\n` +
            `${prefix}nudedpz - Random DP\n` +
            `${prefix}xxxvideos - Adult search pic`;
        await sendMsg(helpMsg, evThreadID);
        return;
    }

    if (command === 'music') {
        const query = args.join(' ').trim();
        if (!query) return sendMsg('Please provide a song name.', evThreadID);
        await sendMsg('searching 🔎', evThreadID);
        try {
            const r = await yts(query);
            const videos = r?.videos || [];
            if (!videos.length) return sendMsg("Sorry, couldn't find this song.", evThreadID);
            const video = videos[0];
            const stream = ytdl(video.url, { filter: 'audioonly', quality: 'highestaudio' });
            stream.on('error', () => sendMsg("Sorry, couldn't stream this song.", evThreadID));
            api.sendMessage({ body: `🎵 ${video.title}`, attachment: stream }, evThreadID, (err) => {
                if (err) sendMsg('Error sending audio.', evThreadID);
            });
        } catch (_) {
            await sendMsg("Sorry, couldn't find this song.", evThreadID);
        }
        return;
    }

    if (command === 'video') {
        const query = args.join(' ').trim();
        if (!query) return sendMsg('Please provide a video name.', evThreadID);
        await sendMsg('searching 🔎', evThreadID);
        try {
            const r = await yts(query);
            const videos = r?.videos || [];
            if (!videos.length) return sendMsg("Sorry, couldn't find this video.", evThreadID);
            const video = videos[0];
            const stream = ytdl(video.url, { filter: 'audioandvideo', quality: 'lowestvideo' });
            stream.on('error', () => sendMsg("Sorry, couldn't stream this video.", evThreadID));
            api.sendMessage({ body: `🎬 ${video.title}`, attachment: stream }, evThreadID, (err) => {
                if (err) sendMsg('Error sending video.', evThreadID);
            });
        } catch (_) {
            await sendMsg("Sorry, couldn't find this video.", evThreadID);
        }
        return;
    }

    if (['boysdpz', 'girlsdpz', 'couplesdpz'].includes(command)) {
        await sendMsg('searching 🔎', evThreadID);
        const queryMap = {
            boysdpz: 'boys profile picture pinterest',
            girlsdpz: 'girls profile picture pinterest',
            couplesdpz: 'couples profile picture pinterest',
        };
        try {
            const images = await google.image(queryMap[command], { safe: false });
            if (!images?.length) throw new Error('No images');
            const imgUrl = images[Math.floor(Math.random() * Math.min(images.length, 15))].url;
            const ok = await sendImageFromUrl(imgUrl, 'Here is your DP!', evThreadID);
            if (!ok) await sendMsg("Sorry, couldn't send DP right now.", evThreadID);
        } catch (_) {
            await sendMsg("Sorry, couldn't find a DP right now.", evThreadID);
        }
        return;
    }

    if (command === 'shayaris') {
        await sendMsg('searching 🔎', evThreadID);
        try {
            const images = await google.image('hindi love romantic sad shayari', { safe: true });
            const shayari = hindiShayaris[Math.floor(Math.random() * hindiShayaris.length)];
            if (images?.length) {
                const imgUrl = images[Math.floor(Math.random() * Math.min(images.length, 15))].url;
                const ok = await sendImageFromUrl(imgUrl, shayari, evThreadID);
                if (ok) return;
            }
            await sendMsg(shayari, evThreadID);
        } catch (_) {
            await sendMsg(hindiShayaris[Math.floor(Math.random() * hindiShayaris.length)], evThreadID);
        }
        return;
    }

    if (command === 'funny') {
        await sendMsg('searching 🔎', evThreadID);
        try {
            const q = funnyMemesQueries[Math.floor(Math.random() * funnyMemesQueries.length)];
            const images = await google.image(q, { safe: false });
            if (!images?.length) throw new Error('No images');
            const imgUrl = images[Math.floor(Math.random() * Math.min(images.length, 20))].url;
            const ok = await sendImageFromUrl(imgUrl, '😂 Funny Meme 😂', evThreadID);
            if (!ok) await sendMsg("Sorry, couldn't send meme right now.", evThreadID);
        } catch (_) {
            await sendMsg("Sorry, couldn't find meme right now.", evThreadID);
        }
        return;
    }

    if (command === 'ai') {
        const query = args.join(' ').trim();
        if (!query) return sendMsg('What do you want to ask AI?', evThreadID);
        try {
            const res = await axios.get(
                `https://chatgpt.apinepdev.workers.dev/?question=${encodeURIComponent(query)}`,
                { timeout: 15000 }
            );
            if (res?.data?.answer) {
                await sendMsg(String(res.data.answer), evThreadID);
            } else {
                await sendMsg('Sorry, invalid AI response.', evThreadID);
            }
        } catch (_) {
            await sendMsg('Sorry, trouble connecting to AI right now.', evThreadID);
        }
        return;
    }

    if (['fyt', 'nudedpz', 'xxxvideos'].includes(command)) {
        if (!admin) {
            return sendMsg('❌ Only admin can use this command.', evThreadID);
        }

        if (command === 'fyt') {
            const subCmd = (args[0] || '').toLowerCase();
            const targetName = args.slice(1).join(' ').trim();
            if (subCmd === 'on') {
                if (!targetName) return sendMsg(`Usage: ${prefix}fyt on <name>`, evThreadID);
                const key = `${evThreadID}_${targetName}`;
                if (fytTimers[key]) return sendMsg(`FYT already active for ${targetName}`, evThreadID);

                await sendMsg(`FYT activated for ${targetName}! 🔥`, evThreadID);
                const tick = () => {
                    const reply = mastiReplies[Math.floor(Math.random() * mastiReplies.length)];
                    sendMsg(`${targetName} ${reply}`, evThreadID);
                    const nextMs = Math.floor(Math.random() * (15000 - 10000 + 1)) + 10000;
                    fytTimers[key] = setTimeout(tick, nextMs);
                };
                const firstMs = Math.floor(Math.random() * (15000 - 10000 + 1)) + 10000;
                fytTimers[key] = setTimeout(tick, firstMs);
                log(`🔥 FYT ON for "${targetName}" in ${evThreadID}`);
            } else if (subCmd === 'off') {
                if (!targetName) return sendMsg(`Usage: ${prefix}fyt off <name>`, evThreadID);
                const key = `${evThreadID}_${targetName}`;
                if (fytTimers[key]) {
                    clearTimeout(fytTimers[key]);
                    delete fytTimers[key];
                    await sendMsg(`FYT stopped for ${targetName}! ✅`, evThreadID);
                    log(`🛑 FYT OFF for "${targetName}" in ${evThreadID}`);
                } else {
                    await sendMsg(`No active FYT for ${targetName}`, evThreadID);
                }
            } else {
                await sendMsg(`Usage: ${prefix}fyt on <name> or ${prefix}fyt off <name>`, evThreadID);
            }
            return;
        }

        if (command === 'nudedpz') {
            await sendMsg('searching 🔎', evThreadID);
            try {
                const images = await google.image('nude pictures pinterest', { safe: false });
                if (!images?.length) throw new Error('No images');
                const imgUrl = images[Math.floor(Math.random() * Math.min(images.length, 15))].url;
                const ok = await sendImageFromUrl(imgUrl, 'Here is your DP!', evThreadID);
                if (!ok) await sendMsg("Sorry, couldn't send DP right now.", evThreadID);
            } catch (_) {
                await sendMsg("Sorry, couldn't find a DP right now.", evThreadID);
            }
            return;
        }

        if (command === 'xxxvideos') {
            await sendMsg('searching 🔎', evThreadID);
            try {
                const images = await google.image('xxx porn videos', { safe: false });
                if (!images?.length) throw new Error('No images');
                const imgUrl = images[Math.floor(Math.random() * Math.min(images.length, 15))].url;
                const ok = await sendImageFromUrl(imgUrl, 'Adult Content 🔞', evThreadID);
                if (!ok) await sendMsg("Sorry, couldn't fetch content right now.", evThreadID);
            } catch (_) {
                await sendMsg("Sorry, couldn't fetch content right now.", evThreadID);
            }
        }
    }
}

async function onUnsubscribe(event) {
    if (!CONFIG.ANTI_OUT) return;
    if (String(event.threadID) !== String(threadID)) return;
    const leftUserId = String(event.logMessageData?.leftParticipantFbId || '');
    if (!leftUserId || leftUserId === String(botUID)) return;

    log(`🛡️ Anti-Out: [${leftUserId}] left, re-adding...`);
    await sleep(600);
    try {
        await addUserSafe(leftUserId, threadID);
        threadInfoCache = null;
        let userName = 'Member';
        try {
            const uInfo = await callUserInfo(leftUserId);
            if (uInfo?.[leftUserId]?.name) userName = uInfo[leftUserId].name;
        } catch (_) {}

        let memberCount = 'N/A';
        try {
            const tInfo = await getThreadInfo(true);
            if (Array.isArray(tInfo?.participantIDs)) memberCount = tInfo.participantIDs.length;
        } catch (_) {}

        const emoji = reactions[Math.floor(Math.random() * reactions.length)];
        await sendMsg(`Welcome back ${userName} ❤️ ${emoji}\n\n📊 Member #${memberCount}\n\nWelcome! 🎉`, threadID);
    } catch (e) {
        log(`❌ Anti-Out re-add failed [${leftUserId}]:`, e?.message || e);
    }
}

async function onSubscribe(event) {
    if (!CONFIG.AUTO_WELCOME) return;
    if (String(event.threadID) !== String(threadID)) return;
    const added = event.logMessageData?.addedParticipants || [];
    for (const p of added) {
        const uid = String(p?.userFbId || '');
        if (!uid || uid === String(botUID)) continue;

        await sleep(1000);
        let memberCount = 'N/A';
        try {
            const tInfo = await getThreadInfo(true);
            if (Array.isArray(tInfo?.participantIDs)) memberCount = tInfo.participantIDs.length;
        } catch (_) {}

        const emoji = reactions[Math.floor(Math.random() * reactions.length)];
        const shayari = hindiShayaris[Math.floor(Math.random() * hindiShayaris.length)];
        const fullName = p?.fullName || 'Member';
        const msg = `Welcome ${fullName} ❤️ ${emoji}\n\n${shayari}\n\n📊 Member #${memberCount}\n\nEnjoy! 🎉`;

        try {
            const images = await google.image('hindi love romantic sad shayari', { safe: true });
            if (images?.length) {
                const imgUrl = images[Math.floor(Math.random() * Math.min(images.length, 15))].url;
                const ok = await sendImageFromUrl(imgUrl, msg, threadID, {
                    mentions: [{ tag: `@${fullName}`, id: uid }],
                });
                if (ok) continue;
            }
        } catch (_) {}

        await sendMsg({
            body: msg,
            mentions: [{ tag: `@${fullName}`, id: uid }],
        }, threadID);
    }
}

// ==================== EVENT HANDLERS ====================
function onThreadNameChange(event) {
    try {
        const newName = event.logMessageData?.name ?? event.logMessageData?.threadName;
        if (newName === undefined || newName === null || !groupNameLock) return;
        if (String(event.threadID) !== String(threadID)) return;
        if (String(newName) === groupNameLock) return;
        log(`⚠️ Rename → "${newName}" (locked: "${groupNameLock}")`);
        scheduleRevert('name', () => safeGcname(groupNameLock));
    } catch (e) {
        log('Error in onThreadNameChange:', e.message);
    }
}

function onNicknameChange(event) {
    try {
        const data = event.logMessageData || {};
        const uid = data.participant_id ?? data.target_id ?? data.user_id;
        const newNick = data.nickname ?? '';
        if (!uid || !nicknameLock) return;
        if (String(event.threadID) !== String(threadID)) return;

        const uidStr = String(uid);
        const target = nicknameLock.mappings[uidStr] || nicknameLock.single;
        if (!target) return;
        if (String(newNick) === target) return;

        log(`⚠️ Nickname [${uidStr}${uidStr === String(botUID) ? ' (bot)' : ''}] → "${newNick}" (locked: "${target}")`);
        scheduleRevert(`nick:${uidStr}`, () => safeSetNickname(target, uidStr));
    } catch (e) {
        log('Error in onNicknameChange:', e.message);
    }
}

async function onMessageEvent(event) {
    if (String(event.threadID) !== String(threadID)) return;
    const senderID = String(event.senderID || '');
    const body = String(event.body || '');

    if (CONFIG.AUTO_REACT && event.messageID && typeof api?.setMessageReaction === 'function') {
        try {
            const r = reactions[Math.floor(Math.random() * reactions.length)];
            api.setMessageReaction(r, event.messageID, () => {}, true);
        } catch (_) {}
    }

    if (!body || senderID === String(botUID)) return;

    if (body.startsWith(CONFIG.PREFIX)) {
        await handleCommand(event);
        return;
    }

    if (CONFIG.BOT_MENTION_REPLY && body.toLowerCase().includes('bot')) {
        const reply = intelligentReplies[Math.floor(Math.random() * intelligentReplies.length)];
        await sendMsg(reply, String(event.threadID));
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
    api.listenMqtt(async (err, event) => {
        if (err) return log('MQTT error:', err?.message || err);
        if (!event) return;
        injectApis(api);
        try {
            if (event.type === 'event') {
                if (event.logMessageType === 'log:thread-name') onThreadNameChange(event);
                else if (event.logMessageType === 'log:user-nickname') onNicknameChange(event);
                else if (event.logMessageType === 'log:unsubscribe') await onUnsubscribe(event);
                else if (event.logMessageType === 'log:subscribe') await onSubscribe(event);
            } else if (event.type === 'message' || event.type === 'message_reply') {
                await onMessageEvent(event);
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
        activeFyt: Object.keys(fytTimers),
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
        injectApis(api);
        await startupApplyGroupName();
        await sleep(3000);
        await startupBulkNicknames();
    }
);

// ==================== SAFETY ====================
process.on('SIGTERM', () => {
    Object.values(fytTimers).forEach((t) => clearTimeout(t));
    log('SIGTERM');
    process.exit(0);
});
process.on('SIGINT', () => {
    Object.values(fytTimers).forEach((t) => clearTimeout(t));
    log('SIGINT');
    process.exit(0);
});
process.on('unhandledRejection', (r) => log('unhandledRejection:', r?.message || r));
process.on('uncaughtException', (e) => log('uncaughtException:', e?.message || e));
