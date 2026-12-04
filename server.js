const express = require('express');
const http = require('node:http');
const { createHash, createHmac } = require('node:crypto');
const { Server } = require('socket.io');
const cors = require('cors');
const Redis = require('ioredis');

const MAX_MEMBERS = 5;
const RECOVERY_MS = 30_000;
const PLAYBACK_TTL_SECONDS = 86_400;
const PLAYBACK_PROTOCOL = 2;
const recoverableReasons = new Set(['transport error', 'transport close', 'ping timeout', 'forced close']);
const rooms = new Map();
const pendingLookups = new Map();
const turnUrls = (process.env.TURN_URLS || '').split(',').map(url => url.trim())
  .filter(url => /^turns?:[^\s]+$/.test(url));
const turnSecret = process.env.TURN_SHARED_SECRET;
const turnConfigured = Boolean(turnSecret && turnUrls.length);
const turnIssuance = new Map();
const TURN_TTL_SECONDS = 6 * 3600;
const TURN_WINDOW_MS = 60_000;
const TURN_LIMIT_PER_IP = 30;

const redis = process.env.REDIS_URL ? new Redis(process.env.REDIS_URL, {
  enableOfflineQueue: false,
  maxRetriesPerRequest: 0,
  commandTimeout: 1500
}) : null;
redis?.on('error', err => console.warn('Playback storage unavailable:', err.message));
if (!turnConfigured) console.warn('TURN is unconfigured. Calls will use direct ICE candidates only.');

function playbackKey(roomId) {
  return `room:${roomId}:playback`;
}

async function readPlayback(roomId) {
  if (redis?.status !== 'ready') return null;
  try {
    const saved = await redis.get(playbackKey(roomId));
    if (saved) return JSON.parse(saved);
    const legacy = await redis.hgetall(`room:${roomId}:state`);
    return Object.keys(legacy).length ? legacy : null;
  } catch {
    return null;
  }
}

function savePlayback(roomId, state, time) {
  const room = rooms.get(roomId);
  if (!room || !Number.isFinite(time) || time < 0) return;
  const playback = { state, time, updatedAt: Date.now() };
  room.playback = playback;
  if (redis?.status === 'ready') {
    redis.set(playbackKey(roomId), JSON.stringify(playback), 'EX', PLAYBACK_TTL_SECONDS).catch(() => {});
  }
}

function getTurnCredentials(socket) {
  if (!turnConfigured) return null;
  const now = Date.now();
  if (socket.data.turn?.expiresAt > now + 5 * TURN_WINDOW_MS) return socket.data.turn;

  // Render supplies the connecting address in the final X-Forwarded-For entry.
  const forwarded = process.env.RENDER === 'true' && socket.handshake.headers['x-forwarded-for'];
  const ip = (typeof forwarded === 'string' && forwarded.split(',').at(-1).trim()) || socket.handshake.address;
  let usage = turnIssuance.get(ip);
  if (!usage || usage.until <= now) {
    usage = { count: 0, until: now + TURN_WINDOW_MS };
    turnIssuance.set(ip, usage);
  }
  if (usage.count >= TURN_LIMIT_PER_IP) return null;
  usage.count++;
  const expiry = Math.floor(now / 1000) + TURN_TTL_SECONDS;
  const username = `${expiry}:${socket.id}`;
  const credential = createHmac('sha1', turnSecret).update(username).digest('base64');
  socket.data.turn = { iceServers: [{ urls: turnUrls, username, credential }], expiresAt: expiry * 1000 };
  return socket.data.turn;
}

const cleanup = setInterval(() => {
  for (const [ip, usage] of turnIssuance) {
    if (usage.until <= Date.now()) turnIssuance.delete(ip);
  }
}, TURN_WINDOW_MS);
cleanup.unref();

const app = express();
app.use(cors());
app.get('/', (req, res) => {
  res.json({ status: 'ok', service: 'Teleparty Clone Server', activeRooms: rooms.size, turnConfigured, presenceVersion: 3, playbackProtocol: PLAYBACK_PROTOCOL });
});

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  connectionStateRecovery: { maxDisconnectionDuration: RECOVERY_MS, skipMiddlewares: false },
  pingInterval: 20_000,
  pingTimeout: 30_000,
  connectTimeout: 20_000
});

function finishLookup(targetId, payload) {
  const pending = pendingLookups.get(targetId);
  if (!pending) return;
  clearTimeout(pending.timeout);
  pendingLookups.delete(targetId);
  if (payload) pending.callback(payload);
}

function partyChannel(roomId) {
  return `party:${roomId}`;
}

function programmeTime(room, now = Date.now()) {
  const clock = room.programme;
  if (!clock) return null;
  if (clock.paused || room.holding) return clock.time;
  return clock.time + Math.max(0, now - clock.updatedAt) / 1000;
}

function programmeState(roomId, room) {
  const adHolders = [...room.pendingAds];
  for (const member of room.members.values()) {
    if (member.adActive) adHolders.push(member.peerId);
  }
  return {
    roomId, sequence: room.sequence, revision: room.revision,
    time: programmeTime(room), paused: room.programme?.paused ?? true, holding: room.holding,
    adHolders,
    ownerId: room.members.get(room.owner)?.socketId || null
  };
}

function sendProgramme(roomId, room, reliable = true) {
  room.sequence++;
  const recipients = io.to(partyChannel(roomId));
  (reliable ? recipients : recipients.volatile).emit('programme_state', programmeState(roomId, room));
}

function updateProgrammeRoom(roomId, room, adsChanged = false) {
  const candidates = [...room.members].filter(([, member]) => !member.expiry);
  // A lost signaling route does not mean the viewer's ad finished.
  const holding = room.pendingAds.size > 0 || [...room.members.values()].some(member => member.adActive);
  const eligible = candidates.filter(([, member]) => !member.adActive);
  const owner = eligible.some(([key]) => key === room.owner) ? room.owner : eligible[0]?.[0] ?? null;
  if (holding === room.holding && owner === room.owner) {
    if (adsChanged) sendProgramme(roomId, room);
    return;
  }
  if (holding !== room.holding && room.programme) {
    const now = Date.now();
    room.programme = { time: programmeTime(room, now), paused: room.programme.paused, updatedAt: now };
  }
  room.holding = holding;
  room.owner = owner;
  room.revision++;
  sendProgramme(roomId, room);
}

function validProgrammeTime(time) {
  return typeof time === 'number' && Number.isFinite(time) && time >= 0 && time <= 86400;
}

function sampleProgramme(roomId, room, participantKey, { time, paused, revision }) {
  if (room.holding || room.owner !== participantKey || !validProgrammeTime(time) || typeof paused !== 'boolean') return;
  if (revision !== undefined && revision !== room.revision) return;
  const now = Date.now();
  if (room.programme) {
    if (paused !== room.programme.paused || Math.abs(time - programmeTime(room, now)) > 1.5) return;
  }
  const first = !room.programme;
  room.programme = { time, paused, updatedAt: now };
  if (first) sendProgramme(roomId, room);
}

const programmeHeartbeat = setInterval(() => {
  for (const [roomId, room] of rooms) {
    if (room.programme && !room.holding && room.members.size > 1) sendProgramme(roomId, room, false);
  }
}, 1000);
programmeHeartbeat.unref();

function removeMember(roomId, participantKey, socketId, signalingExpired = false) {
  const room = rooms.get(roomId);
  const member = room?.members.get(participantKey);
  if (member?.socketId !== socketId) return;
  clearTimeout(member.expiry);
  room.members.delete(participantKey);
  const departure = { userId: member.peerId, totalMembers: room.members.size };
  if (signalingExpired) departure.signalingExpired = true;
  io.to(partyChannel(roomId)).emit('user_left', departure);
  if (room.members.size === 0) {
    clearTimeout(room.pendingAdsTimer);
    rooms.delete(roomId);
  } else updateProgrammeRoom(roomId, room, member.adActive);
}

function leaveRoom(socket, participantKey) {
  const roomId = socket.data.roomId;
  if (!roomId) return;
  socket.leave(partyChannel(roomId));
  delete socket.data.roomId;
  removeMember(roomId, participantKey, socket.id);
}

function memberSocketIds(room) {
  return room ? [...room.members.values()].map(member => member.socketId) : [];
}

function validRoomId(roomId) {
  return typeof roomId === 'string' && /^[A-Za-z0-9_-]{1,32}$/.test(roomId);
}

io.on('connection', socket => {
  const { participantToken, instanceId } = socket.handshake.auth || {};
  const hasIdentity = typeof participantToken === 'string' &&
    /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/.test(participantToken) &&
    typeof instanceId === 'string' && /^[A-Za-z0-9_-]{8,64}$/.test(instanceId);
  const participantKey = hasIdentity ? `participant:${participantToken}` : `socket:${socket.id}`;
  if (socket.recovered && socket.data.roomId) {
    const member = rooms.get(socket.data.roomId)?.members.get(participantKey);
    if (member?.socketId === socket.id) {
      clearTimeout(member.expiry);
      member.expiry = null;
      updateProgrammeRoom(socket.data.roomId, rooms.get(socket.data.roomId));
    } else {
      socket.leave(partyChannel(socket.data.roomId));
      delete socket.data.roomId;
    }
  }
  let joinAttempt = 0;

  socket.on('join_room', async (request, callback) => {
    const respond = typeof callback === 'function' ? callback : () => {};
    const roomId = typeof request === 'string' ? request : request?.roomId;
    if (!validRoomId(roomId)) return respond({ error: 'Invalid room id.' });
    const attempt = ++joinAttempt;
    const saved = rooms.has(roomId) ? null : await readPlayback(roomId);
    if (!socket.connected || attempt !== joinAttempt) return respond({ error: 'Join superseded.' });

    let room = rooms.get(roomId);
    const previous = room?.members.get(participantKey);
    if (previous?.retiredInstances.has(instanceId)) {
      return respond({ code: 'PARTICIPANT_REPLACED', error: 'This party is already open in another tab.' });
    }
    if (room && !previous && room.members.size >= MAX_MEMBERS) {
      return respond({ error: 'Room is full! Maximum 5 members allowed.' });
    }
    if (socket.data.roomId !== roomId) leaveRoom(socket, participantKey);
    const stablePeer = hasIdentity && socket.handshake.auth.peerProtocol === 1;
    // Distinct per room and page, reproducible after a restart without exposing the installation token.
    const peerId = stablePeer ? 'peer-' + createHash('sha256')
      .update(JSON.stringify([roomId, participantToken, instanceId])).digest('base64url') : socket.id;
    if (!room) {
      const resume = stablePeer && request?.resumeProgramme;
      const clock = resume && validProgrammeTime(resume.time) && typeof resume.paused === 'boolean'
        ? { time: resume.time, paused: resume.paused, updatedAt: Date.now() } : null;
      const pendingAds = new Set((Array.isArray(resume?.adHolders) ? resume.adHolders : [])
        .slice(0, MAX_MEMBERS).filter(id => typeof id === 'string' && /^peer-[A-Za-z0-9_-]{43}$/.test(id)));
      room = {
        members: new Map(), playback: saved, programme: clock,
        owner: null, holding: false, revision: 0, sequence: 0, pendingAds, pendingAdsTimer: null
      };
      rooms.set(roomId, room);
      if (pendingAds.size) {
        room.pendingAdsTimer = setTimeout(() => {
          pendingAds.clear();
          updateProgrammeRoom(roomId, room, true);
        }, RECOVERY_MS);
        room.pendingAdsTimer.unref();
      }
    }

    const alreadyJoined = previous?.socketId === socket.id;
    const replacedId = previous && !alreadyJoined ? previous.socketId : null;
    clearTimeout(previous?.expiry);
    const retiredInstances = previous?.retiredInstances || new Set();
    if (replacedId && previous.instanceId !== instanceId) {
      retiredInstances.add(previous.instanceId);
      if (retiredInstances.size > 32) retiredInstances.delete(retiredInstances.values().next().value);
    }
    const adActive = request?.adActive ?? (alreadyJoined ? undefined : socket.handshake.auth?.adActive);
    const pendingAd = room.pendingAds.delete(peerId);
    if (!room.pendingAds.size) clearTimeout(room.pendingAdsTimer);
    room.members.set(participantKey, {
      socketId: socket.id, peerId, instanceId, retiredInstances, expiry: null,
      adActive: typeof adActive === 'boolean' ? adActive : previous?.adActive ?? false
    });
    socket.join(partyChannel(roomId));
    socket.data.roomId = roomId;
    const existingUsers = [...room.members.values()].map(member => member.peerId).filter(id => id !== peerId);
    const totalMembers = room.members.size;
    updateProgrammeRoom(roomId, room, pendingAd || Boolean(previous?.adActive) !== room.members.get(participantKey).adActive);
    if (replacedId) {
      const replaced = io.sockets.sockets.get(replacedId);
      if (replaced) {
        replaced.leave(partyChannel(roomId));
        delete replaced.data.roomId;
        replaced.emit('party_replaced', { roomId });
        replaced.disconnect();
      }
    }
    respond({
      success: true, roomId, totalMembers, existingUsers, resumed: alreadyJoined,
      ...(stablePeer ? { selfId: peerId } : {}),
      recoveredState: room.playback,
      playbackProtocol: PLAYBACK_PROTOCOL,
      programme: programmeState(roomId, room),
      turn: getTurnCredentials(socket)
    });
    // A room with just its host also needs a packet offset to resume its session.
    socket.emit('room_ready', roomId);
    const recipients = socket.to(partyChannel(roomId));
    if (replacedId && previous.peerId !== peerId) {
      recipients.emit('user_left', { userId: previous.peerId, replacementId: peerId, totalMembers, reconnecting: true });
    }
    if (!alreadyJoined && previous?.peerId !== peerId) {
      recipients.emit('user_joined', { userId: peerId, totalMembers, reconnecting: Boolean(replacedId) });
    }
    if (replacedId && room.owner === participantKey) sendProgramme(roomId, room);
  });

  socket.on('get_turn_credentials', callback => {
    if (typeof callback === 'function') callback(socket.data.roomId ? getTurnCredentials(socket) : null);
  });

  socket.on('lookup_room', (roomId, callback) => {
    if (typeof callback !== 'function') return;
    if (!validRoomId(roomId)) return callback({ error: 'Invalid room id.' });
    const room = rooms.get(roomId);
    const hostId = memberSocketIds(room).find(id => io.sockets.sockets.has(id));
    if (!hostId) return callback({ error: 'Room host is offline. Try again when they reconnect.' });
    finishLookup(socket.id, { error: 'Lookup superseded.' });
    const timeout = setTimeout(() => {
      finishLookup(socket.id, { error: 'Could not find the host video URL.' });
    }, 5_000);
    pendingLookups.set(socket.id, { callback, timeout, hostId });
    io.to(hostId).emit('chat_message', {
      isSystemCommand: true, command: 'REQUEST_URL', requesterId: socket.id, userId: socket.id
    });
  });

  socket.on('webrtc_signal', payload => {
    const room = rooms.get(socket.data.roomId);
    const userId = payload?.targetUserId;
    const sender = room?.members.get(participantKey);
    const target = room && [...room.members.values()].find(member => member.peerId === userId);
    if (sender?.socketId !== socket.id || !target || target.expiry || target === sender || !payload?.signal) return;
    io.to(target.socketId).emit('webrtc_signal', { callerId: sender.peerId, signal: payload.signal, generation: payload.generation });
  });

  socket.on('programme_ad', active => {
    if (typeof active !== 'boolean') return;
    const roomId = socket.data.roomId;
    const room = rooms.get(roomId);
    const member = room?.members.get(participantKey);
    if (member?.socketId !== socket.id || member.adActive === active) return;
    member.adActive = active;
    updateProgrammeRoom(roomId, room, true);
  });

  socket.on('programme_sample', data => {
    const roomId = socket.data.roomId;
    const room = rooms.get(roomId);
    if (!room || !data || !Number.isSafeInteger(data.revision)) return;
    sampleProgramme(roomId, room, participantKey, data);
  });

  for (const event of ['video_play', 'video_pause', 'video_seek']) {
    socket.on(event, data => {
      const roomId = socket.data.roomId;
      const room = rooms.get(roomId);
      if (!room || !data || data.heartbeat || !validProgrammeTime(data.time) || room.holding) return;
      const paused = event === 'video_pause' || (event === 'video_seek' && data.paused === true);
      room.owner = participantKey;
      room.programme = { time: data.time, paused, updatedAt: Date.now() };
      room.revision++;
      sendProgramme(roomId, room);
      socket.to(partyChannel(roomId)).emit(event, data);
      savePlayback(roomId, paused ? 'paused' : 'playing', Number(data.time));
    });
  }

  socket.on('video_sync', data => {
    if (socket.data.roomId && data) socket.to(partyChannel(socket.data.roomId)).volatile.emit('video_sync', data);
  });

  socket.on('chat_message', data => {
    if (!data || typeof data !== 'object') return;
    if (data.isSystemCommand && data.command === 'URL_RESPONSE') {
      if (pendingLookups.get(data.targetId)?.hostId === socket.id && typeof data.url === 'string') {
        finishLookup(data.targetId, { url: data.url });
      }
      if (memberSocketIds(rooms.get(socket.data.roomId)).includes(data.targetId)) {
        io.to(data.targetId).emit('chat_message', { ...data, userId: socket.id });
      }
      return;
    }
    if (!socket.data.roomId) return;
    let recipients = socket.to(partyChannel(socket.data.roomId));
    if (data.isSystemCommand && data.command === 'VIDEO_SYNC') {
      const room = rooms.get(socket.data.roomId);
      if (room) sampleProgramme(socket.data.roomId, room, participantKey, data);
      recipients = recipients.volatile;
    }
    const sender = rooms.get(socket.data.roomId)?.members.get(participantKey);
    if (sender?.socketId === socket.id) recipients.emit('chat_message', { ...data, userId: sender.peerId });
  });

  socket.on('disconnect', reason => {
    finishLookup(socket.id);
    const roomId = socket.data.roomId;
    const member = rooms.get(roomId)?.members.get(participantKey);
    if (member?.socketId !== socket.id) return;
    if (!recoverableReasons.has(reason)) {
      removeMember(roomId, participantKey, socket.id);
      return;
    }
    member.expiry = setTimeout(() => removeMember(roomId, participantKey, socket.id, true), RECOVERY_MS);
    member.expiry.unref();
    updateProgrammeRoom(roomId, rooms.get(roomId));
  });
});

const PORT = Number(process.env.PORT ?? 3000);
server.listen(PORT, () => console.log(`Server listening on port ${server.address().port}`));

process.once('SIGTERM', () => {
  io.close(() => redis?.disconnect());
});
