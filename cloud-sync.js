/**
 * Registration & Raffle
 * Hybrid Dual-Cloud Sync Engine: Supabase Cloud DB (Realtime + Atomic CAS + 3-Way Merge)
 * + Local/Render API Fallback + localStorage
 * Isolated Room: eventsprc_reg_raffle (in public.party_sync)
 */
(function (root) {
  'use strict';

  const STATE_KEY = 'regraffle_v1';
  const META_KEY = 'regraffle_sync_meta_v1';
  const BASE_KEY = 'regraffle_sync_base_v1';

  const SUPABASE_URL = 'https://jirwgxqswmgzdwjuqnkl.supabase.co';
  const SUPABASE_KEY = 'sb_publishable_VpiUA5atIrkhbrrq1lY8cg_nxrfXJmx';
  const SUPABASE_ROOM = 'eventsprc_reg_raffle';
  const API_SYNC_ENDPOINT = '/api/sync';

  const DEBOUNCE_MS = 350;
  const POLL_TICK_MS = 10000;
  const REALTIME_HEALTH_POLL_MS = 30000;
  const RECONNECT_DELAY_MS = 3000;
  const MAX_CAS_ATTEMPTS = 5;
  const BASE_RETRY_MS = 2000;
  const MAX_RETRY_MS = 30000;

  function clone(val) {
    if (val === undefined) return undefined;
    return JSON.parse(JSON.stringify(val));
  }

  function deepEqual(a, b) {
    if (a === b) return true;
    if (a === undefined || b === undefined) return false;
    return JSON.stringify(a) === JSON.stringify(b);
  }

  function normalizeTs(iso) {
    if (typeof iso === 'number') return Number.isFinite(iso) ? iso : 0;
    if (!iso || typeof iso !== 'string') return 0;
    const ms = Date.parse(iso);
    return Number.isFinite(ms) ? ms : 0;
  }

  function sameServerTime(a, b) {
    if (!a || !b) return false;
    if (a === b) return true;
    const ta = normalizeTs(a);
    const tb = normalizeTs(b);
    return ta > 0 && ta === tb;
  }

  function mergeField(bVal, lVal, rVal, hasBase) {
    if (hasBase) {
      const localChanged = !deepEqual(lVal, bVal);
      const remoteChanged = !deepEqual(rVal, bVal);
      if (localChanged && !remoteChanged) return lVal !== undefined ? clone(lVal) : undefined;
      if (remoteChanged && !localChanged) return rVal !== undefined ? clone(rVal) : undefined;
      if (localChanged && remoteChanged) return lVal !== undefined ? clone(lVal) : clone(rVal);
      return rVal !== undefined ? clone(rVal) : clone(lVal);
    }
    return lVal !== undefined ? clone(lVal) : clone(rVal);
  }

  function preItemMerger(_bItem, lItem, rItem) {
    if (lItem && lItem.checked && (!rItem || !rItem.checked)) return clone(lItem);
    if (rItem && rItem.checked && (!lItem || !lItem.checked)) return clone(rItem);
    if (rItem && rItem.checked && lItem && lItem.checked) {
      if (rItem.regId && !lItem.regId) return clone(rItem);
      return clone(lItem);
    }
    return clone(lItem || rItem);
  }

  function accountItemMerger(_bItem, lItem, rItem) {
    if (rItem && rItem.hash && (!lItem || !lItem.hash)) return clone(rItem);
    if (lItem && lItem.hash && (!rItem || !rItem.hash)) return clone(lItem);
    return clone(lItem || rItem);
  }

  function mergeById(baseArr, localArr, remoteArr, itemMerger, hasBase) {
    const bList = Array.isArray(baseArr) ? baseArr : [];
    const lList = Array.isArray(localArr) ? localArr : [];
    const rList = Array.isArray(remoteArr) ? remoteArr : [];

    const baseMap = new Map();
    const localMap = new Map();
    const remoteMap = new Map();

    bList.forEach(item => { if (item && item.id) baseMap.set(item.id, item); });
    lList.forEach(item => { if (item && item.id) localMap.set(item.id, item); });
    rList.forEach(item => { if (item && item.id) remoteMap.set(item.id, item); });

    const merged = [];
    const seen = new Set();

    if (hasBase) {
      rList.forEach(rItem => {
        if (!rItem || !rItem.id || seen.has(rItem.id)) return;
        seen.add(rItem.id);
        const id = rItem.id;
        const lItem = localMap.get(id);
        const bItem = baseMap.get(id);

        if (lItem) {
          if (!bItem) {
            merged.push(itemMerger ? itemMerger(null, lItem, rItem) : clone(lItem));
          } else {
            const lChanged = !deepEqual(lItem, bItem);
            const rChanged = !deepEqual(rItem, bItem);
            if (lChanged && !rChanged) merged.push(clone(lItem));
            else if (rChanged && !lChanged) merged.push(clone(rItem));
            else if (lChanged && rChanged) {
              merged.push(itemMerger ? itemMerger(bItem, lItem, rItem) : clone(lItem));
            } else {
              merged.push(clone(rItem));
            }
          }
        } else if (!bItem) {
          merged.push(clone(rItem));
        }
      });

      lList.forEach(lItem => {
        if (!lItem || !lItem.id || seen.has(lItem.id) || remoteMap.has(lItem.id)) return;
        seen.add(lItem.id);
        if (!baseMap.has(lItem.id)) {
          merged.push(clone(lItem));
        }
      });
    } else {
      rList.forEach(rItem => {
        if (!rItem || !rItem.id || seen.has(rItem.id)) return;
        seen.add(rItem.id);
        const lItem = localMap.get(rItem.id);
        if (lItem) {
          merged.push(itemMerger ? itemMerger(null, lItem, rItem) : clone(rItem));
        } else {
          merged.push(clone(rItem));
        }
      });

      lList.forEach(lItem => {
        if (!lItem || !lItem.id || seen.has(lItem.id)) return;
        seen.add(lItem.id);
        merged.push(clone(lItem));
      });
    }

    return merged;
  }

  function mergeStates(base, local, remote) {
    const l = local && typeof local === 'object' ? local : {};
    const r = remote && typeof remote === 'object' ? remote : {};
    const hasBase = !!(base && typeof base === 'object');
    const b = hasBase ? base : {};

    const baseReset = Number(b._resetAt || 0);
    const localReset = Number(l._resetAt || 0);
    const remoteReset = Number(r._resetAt || 0);

    const bEvent = (b.event && typeof b.event === 'object') ? b.event : {};
    const lEvent = (l.event && typeof l.event === 'object') ? l.event : {};
    const rEvent = (r.event && typeof r.event === 'object') ? r.event : {};

    const mergedEvent = {
      type: mergeField(bEvent.type, lEvent.type, rEvent.type, hasBase) || 'Christmas Party',
      other: mergeField(bEvent.other, lEvent.other, rEvent.other, hasBase) || '',
      theme: mergeField(bEvent.theme, lEvent.theme, rEvent.theme, hasBase) || '',
      date: mergeField(bEvent.date, lEvent.date, rEvent.date, hasBase) || '',
      time: mergeField(bEvent.time, lEvent.time, rEvent.time, hasBase) || '',
      teams: mergeField(bEvent.teams, lEvent.teams, rEvent.teams, hasBase) || ['Team A', 'Team B']
    };

    const mergedStatus = mergeField(b.status, l.status, r.status, hasBase) || 'registration';

    let regs, pre, sets, wins;
    if (localReset > remoteReset && localReset > baseReset) {
      regs = clone(Array.isArray(l.regs) ? l.regs : []);
      pre = clone(Array.isArray(l.pre) ? l.pre : []);
      sets = clone(Array.isArray(l.sets) ? l.sets : []);
      wins = clone(Array.isArray(l.wins) ? l.wins : []);
    } else if (remoteReset > localReset && remoteReset > baseReset) {
      regs = clone(Array.isArray(r.regs) ? r.regs : []);
      pre = clone(Array.isArray(r.pre) ? r.pre : []);
      sets = clone(Array.isArray(r.sets) ? r.sets : []);
      wins = clone(Array.isArray(r.wins) ? r.wins : []);
    } else {
      regs = mergeById(b.regs, l.regs, r.regs, null, hasBase);
      pre = mergeById(b.pre, l.pre, r.pre, preItemMerger, hasBase);
      sets = mergeById(b.sets, l.sets, r.sets, null, hasBase);
      wins = mergeById(b.wins, l.wins, r.wins, null, hasBase);
    }

    let accounts = mergeById(b.accounts, l.accounts, r.accounts, accountItemMerger, hasBase);

    // Post-merge invariant 1: deduplicate regs by lowercase nickname
    const dedupRegs = [];
    const seenNicks = new Map();
    const idRemap = new Map();

    regs.forEach(reg => {
      if (!reg || !reg.id) return;
      const key = String(reg.nick || '').trim().toLowerCase();
      if (!key) {
        dedupRegs.push(reg);
        return;
      }
      const existing = seenNicks.get(key);
      if (existing) {
        idRemap.set(reg.id, existing.id);
      } else {
        seenNicks.set(key, reg);
        dedupRegs.push(reg);
      }
    });

    const regById = new Map();
    const regByNickTeam = new Map();
    dedupRegs.forEach(reg => {
      regById.set(reg.id, reg);
      const nk = String(reg.nick || '').trim().toLowerCase();
      if (nk) regByNickTeam.set(`${nk}\0${reg.team || ''}`, reg);
    });

    // Post-merge invariant 2: remap any winner regId references
    wins.forEach(w => {
      if (w && w.regId && idRemap.has(w.regId)) {
        w.regId = idRemap.get(w.regId);
      }
    });

    // Post-merge invariant 3: reconcile pre-registration check-in links with regs
    pre.forEach(p => {
      if (!p) return;
      if (p.regId && idRemap.has(p.regId)) {
        p.regId = idRemap.get(p.regId);
      }
      let matchedReg = p.regId ? regById.get(p.regId) : null;
      if (!matchedReg) {
        const nk = String(p.nick || '').trim().toLowerCase();
        if (nk) matchedReg = regByNickTeam.get(`${nk}\0${p.team || ''}`) || null;
      }
      if (matchedReg) {
        p.checked = true;
        p.regId = matchedReg.id;
      } else if (p.checked) {
        p.checked = false;
        delete p.regId;
      } else if (p.regId) {
        delete p.regId;
      }
    });

    // Post-merge invariant 4: deduplicate accounts by lowercase username
    const acctByUser = new Map();
    accounts.forEach(acc => {
      if (!acc || !acc.user) return;
      const key = String(acc.user).trim().toLowerCase();
      const prev = acctByUser.get(key);
      if (!prev) {
        acctByUser.set(key, acc);
      } else if (!prev.hash && acc.hash) {
        acctByUser.set(key, acc);
      }
    });
    const dedupAccounts = Array.from(acctByUser.values());
    if (!dedupAccounts.length) {
      dedupAccounts.push({ id: 'admin', user: 'admin', role: 'Admin', salt: '', hash: '' });
    }

    const result = {
      event: mergedEvent,
      status: mergedStatus,
      regs: dedupRegs,
      pre,
      sets,
      wins,
      accounts: dedupAccounts
    };

    const maxReset = Math.max(baseReset, localReset, remoteReset);
    if (maxReset > 0) result._resetAt = maxReset;
    return result;
  }

  function createSyncEngine(deps) {
    const storage = deps.storage;
    const supabaseClient = deps.supabaseClient || null;
    const fetchImpl = deps.fetchImpl;
    const onStatus = deps.onStatus || (() => {});
    const onApplyCloud = deps.onApplyCloud || (() => {});
    const isDocumentHidden = deps.isDocumentHidden || (() => false);
    const scheduleTimer = deps.setTimeout || setTimeout;
    const clearScheduledTimer = deps.clearTimeout || clearTimeout;
    const nowFn = deps.now || (() => Date.now());
    const clientId = deps.clientId || (`rr_${Math.random().toString(36).slice(2, 10)}`);

    let apiSyncAvailable = deps.apiSyncAvailable !== undefined ? !!deps.apiSyncAvailable : true;
    let syncRunning = false;
    let pendingPush = false;
    let pendingPull = false;
    let pendingForcePull = false;
    let pendingSilentPull = true;
    let localEditSeq = 0;
    let pushTimer = null;
    let retryTimer = null;
    let retryDelayMs = BASE_RETRY_MS;
    let lastAppliedJson = '';
    let lastServerUpdatedAt = '';
    let lastServerRev = 0;
    let realtimeConnected = false;

    function loadMeta() {
      try {
        const raw = storage.getItem(META_KEY);
        if (raw) {
          const parsed = JSON.parse(raw);
          if (parsed && typeof parsed === 'object') return parsed;
        }
      } catch (_) {}
      return { lastUpdated: '', serverUpdatedAt: '', rev: 0, dirty: false };
    }

    function saveMeta(meta) {
      try {
        storage.setItem(META_KEY, JSON.stringify(meta));
      } catch (_) {}
    }

    function loadLocalState() {
      try {
        const raw = storage.getItem(STATE_KEY);
        if (raw) {
          const parsed = JSON.parse(raw);
          if (parsed && typeof parsed === 'object') return parsed;
        }
      } catch (_) {}
      return null;
    }

    function saveLocalState(state) {
      try {
        const json = JSON.stringify(state);
        storage.setItem(STATE_KEY, json);
        lastAppliedJson = json;
        return json;
      } catch (_) {
        return '';
      }
    }

    function loadBaseState() {
      try {
        const raw = storage.getItem(BASE_KEY);
        if (raw) {
          const parsed = JSON.parse(raw);
          if (parsed && typeof parsed === 'object') return parsed;
        }
      } catch (_) {}
      return null;
    }

    function saveBaseState(state) {
      try {
        storage.setItem(BASE_KEY, JSON.stringify(state));
      } catch (_) {}
    }

    // Hydrate cached server metadata from localStorage on boot
    (function hydrateMeta() {
      const m = loadMeta();
      if (m.serverUpdatedAt) lastServerUpdatedAt = m.serverUpdatedAt;
      if (m.rev) lastServerRev = Number(m.rev) || 0;
      const curRaw = storage.getItem(STATE_KEY);
      if (curRaw) lastAppliedJson = curRaw;
    })();

    function clearRetryTimer() {
      if (retryTimer) {
        clearScheduledTimer(retryTimer);
        retryTimer = null;
      }
    }

    function resetRetryBackoff() {
      retryDelayMs = BASE_RETRY_MS;
      clearRetryTimer();
    }

    function scheduleRetry() {
      clearRetryTimer();
      const delay = retryDelayMs;
      retryDelayMs = Math.min(MAX_RETRY_MS, retryDelayMs * 2);
      retryTimer = scheduleTimer(() => {
        retryTimer = null;
        const meta = loadMeta();
        if (meta.dirty) {
          pendingPush = true;
          drainQueue();
        } else {
          requestPull(true, false);
        }
      }, delay);
    }

    async function fetchRemoteRow(metaOnly) {
      const cols = metaOnly ? 'updated_at' : 'data,updated_at';
      if (supabaseClient) {
        try {
          const { data: rows, error } = await supabaseClient
            .from('party_sync')
            .select(cols)
            .eq('room', SUPABASE_ROOM)
            .limit(1);
          if (!error) {
            return { ok: true, row: rows && rows.length ? rows[0] : null };
          }
        } catch (_) {}
      }

      if (!fetchImpl) return { ok: false, row: null };
      try {
        const url = `${SUPABASE_URL}/rest/v1/party_sync?select=${cols}&room=eq.${encodeURIComponent(SUPABASE_ROOM)}&limit=1`;
        const res = await fetchImpl(url, {
          method: 'GET',
          headers: {
            apikey: SUPABASE_KEY,
            Authorization: `Bearer ${SUPABASE_KEY}`
          },
          cache: 'no-store'
        });
        if (!res.ok) return { ok: false, row: null };
        const rows = await res.json();
        return { ok: true, row: Array.isArray(rows) && rows.length ? rows[0] : null };
      } catch (_) {
        return { ok: false, row: null };
      }
    }

    async function writeRemoteRowCAS(prevUpdatedAt, nextPayload, nextIso) {
      if (supabaseClient) {
        try {
          if (prevUpdatedAt) {
            const { data: rows, error } = await supabaseClient
              .from('party_sync')
              .update({ data: nextPayload, updated_at: nextIso })
              .eq('room', SUPABASE_ROOM)
              .eq('updated_at', prevUpdatedAt)
              .select('updated_at');
            if (!error) {
              if (Array.isArray(rows) && rows.length > 0) {
                return { ok: true, conflict: false, updated_at: rows[0].updated_at || nextIso };
              }
              return { ok: false, conflict: true };
            }
          } else {
            const { data: rows, error } = await supabaseClient
              .from('party_sync')
              .insert({ room: SUPABASE_ROOM, data: nextPayload, updated_at: nextIso })
              .select('updated_at');
            if (!error) {
              return {
                ok: true,
                conflict: false,
                updated_at: (Array.isArray(rows) && rows[0] && rows[0].updated_at) || nextIso
              };
            }
            if (error.code === '23505') {
              return { ok: false, conflict: true };
            }
          }
        } catch (_) {}
      }

      if (!fetchImpl) return { ok: false, conflict: false };
      try {
        if (prevUpdatedAt) {
          const url = `${SUPABASE_URL}/rest/v1/party_sync?room=eq.${encodeURIComponent(SUPABASE_ROOM)}&updated_at=eq.${encodeURIComponent(prevUpdatedAt)}`;
          const res = await fetchImpl(url, {
            method: 'PATCH',
            headers: {
              apikey: SUPABASE_KEY,
              Authorization: `Bearer ${SUPABASE_KEY}`,
              'Content-Type': 'application/json',
              Prefer: 'return=representation'
            },
            body: JSON.stringify({ data: nextPayload, updated_at: nextIso })
          });
          if (!res.ok) return { ok: false, conflict: false };
          const rows = await res.json();
          if (Array.isArray(rows) && rows.length > 0) {
            return { ok: true, conflict: false, updated_at: rows[0].updated_at || nextIso };
          }
          return { ok: false, conflict: true };
        } else {
          const url = `${SUPABASE_URL}/rest/v1/party_sync`;
          const res = await fetchImpl(url, {
            method: 'POST',
            headers: {
              apikey: SUPABASE_KEY,
              Authorization: `Bearer ${SUPABASE_KEY}`,
              'Content-Type': 'application/json',
              Prefer: 'return=representation'
            },
            body: JSON.stringify({ room: SUPABASE_ROOM, data: nextPayload, updated_at: nextIso })
          });
          if (res.status === 409) return { ok: false, conflict: true };
          if (!res.ok) return { ok: false, conflict: false };
          const rows = await res.json();
          return {
            ok: true,
            conflict: false,
            updated_at: (Array.isArray(rows) && rows[0] && rows[0].updated_at) || nextIso
          };
        }
      } catch (_) {
        return { ok: false, conflict: false };
      }
    }

    async function pushApiFallback(payload) {
      if (!apiSyncAvailable || !fetchImpl) return false;
      try {
        const res = await fetchImpl(API_SYNC_ENDPOINT, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload)
        });
        if (res.status === 404 || res.status === 405) {
          apiSyncAvailable = false;
          return false;
        }
        return res.ok;
      } catch (_) {
        return false;
      }
    }

    async function pullApiFallback(meta, localState, baseState) {
      if (!apiSyncAvailable || !fetchImpl) return { ok: false };
      try {
        const res = await fetchImpl(API_SYNC_ENDPOINT, { cache: 'no-store' });
        if (res.status === 404 || res.status === 405) {
          apiSyncAvailable = false;
          return { ok: false };
        }
        if (!res.ok) return { ok: false };
        const json = await res.json();
        const incoming = json && json.data ? json.data : json;
        if (!incoming || !incoming.state || typeof incoming.state !== 'object') {
          return { ok: true };
        }
        const remoteState = incoming.state;
        if (meta.dirty && localState) {
          const merged = mergeStates(baseState, localState, remoteState);
          saveBaseState(remoteState);
          const mergedJson = saveLocalState(merged);
          onApplyCloud({ state: merged, lastUpdated: incoming.lastUpdated || new Date(nowFn()).toISOString() });
          lastAppliedJson = mergedJson;
        } else {
          saveBaseState(remoteState);
          const curRaw = storage.getItem(STATE_KEY) || '';
          const nextJson = JSON.stringify(remoteState);
          saveMeta({
            lastUpdated: incoming.lastUpdated || '',
            serverUpdatedAt: lastServerUpdatedAt,
            rev: lastServerRev,
            dirty: false
          });
          if (nextJson !== curRaw) {
            saveLocalState(remoteState);
            onApplyCloud(incoming);
          }
        }
        return { ok: true };
      } catch (_) {
        return { ok: false };
      }
    }

    async function doPush() {
      const startSeq = localEditSeq;
      const localState = loadLocalState();
      if (!localState) {
        const meta = loadMeta();
        if (meta.dirty) {
          saveMeta({ ...meta, dirty: false });
        }
        return true;
      }

      onStatus('syncing', 'Saving to Cloud...');
      const baseState = loadBaseState();
      let supaOk = false;
      let hitMaxConflict = false;

      for (let attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt++) {
        const remoteRes = await fetchRemoteRow(false);
        if (!remoteRes.ok) {
          break;
        }

        const remoteRow = remoteRes.row;
        const prevUpdatedAt = (remoteRow && remoteRow.updated_at) || '';
        const remoteData = remoteRow && remoteRow.data;
        const remoteState = remoteData && remoteData.state && typeof remoteData.state === 'object'
          ? remoteData.state
          : null;
        const remoteRev = Number((remoteData && remoteData.rev) || 0);

        let mergedState;
        if (remoteState && (!baseState || !sameServerTime(prevUpdatedAt, lastServerUpdatedAt) || !deepEqual(remoteState, baseState))) {
          mergedState = mergeStates(baseState, localState, remoteState);
        } else {
          mergedState = clone(localState);
        }

        const nextIso = new Date(Math.max(nowFn(), normalizeTs(prevUpdatedAt) + 1)).toISOString();
        const nextRev = Math.max(remoteRev, lastServerRev) + 1;
        const nextPayload = {
          state: mergedState,
          lastUpdated: nextIso,
          rev: nextRev,
          clientId
        };

        const writeRes = await writeRemoteRowCAS(prevUpdatedAt, nextPayload, nextIso);
        if (writeRes.conflict) {
          hitMaxConflict = attempt === MAX_CAS_ATTEMPTS - 1;
          continue;
        }
        if (!writeRes.ok) {
          break;
        }

        supaOk = true;
        lastServerUpdatedAt = writeRes.updated_at || nextIso;
        lastServerRev = nextRev;
        saveBaseState(mergedState);

        if (localEditSeq === startSeq) {
          const changedLocally = !deepEqual(mergedState, localState);
          saveLocalState(mergedState);
          saveMeta({
            lastUpdated: nextIso,
            serverUpdatedAt: lastServerUpdatedAt,
            rev: nextRev,
            dirty: false
          });
          if (changedLocally) {
            onApplyCloud(nextPayload);
          }
        } else {
          // A newer local edit happened mid-flight; keep dirty=true and queue another push
          const prevMeta = loadMeta();
          saveMeta({
            ...prevMeta,
            serverUpdatedAt: lastServerUpdatedAt,
            rev: nextRev,
            dirty: true
          });
          pendingPush = true;
        }

        resetRetryBackoff();
        await pushApiFallback(nextPayload);
        onStatus('online', 'Cloud Live');
        return true;
      }

      if (hitMaxConflict) {
        onStatus('syncing', 'Retrying Sync...');
        clearRetryTimer();
        retryTimer = scheduleTimer(() => {
          retryTimer = null;
          pendingPush = true;
          drainQueue();
        }, 300);
        return false;
      }

      const apiPayload = {
        state: localState,
        lastUpdated: new Date(nowFn()).toISOString(),
        rev: lastServerRev + 1,
        clientId
      };
      const apiOk = await pushApiFallback(apiPayload);
      if (apiOk) {
        onStatus('online', 'Server Synced');
      } else {
        onStatus('offline', 'Pending Sync');
      }
      scheduleRetry();
      return supaOk || apiOk;
    }

    async function doPull(silent, forceFull) {
      if (!silent) onStatus('syncing', 'Syncing...');

      const meta = loadMeta();
      const localState = loadLocalState();
      const baseState = loadBaseState();

      if (!forceFull && !meta.dirty && lastServerUpdatedAt) {
        const metaRes = await fetchRemoteRow(true);
        if (metaRes.ok) {
          if (metaRes.row && sameServerTime(metaRes.row.updated_at, lastServerUpdatedAt)) {
            resetRetryBackoff();
            onStatus('online', 'Cloud Live');
            return true;
          }
        } else {
          const apiRes = await pullApiFallback(meta, localState, baseState);
          if (apiRes.ok) {
            onStatus('online', 'Server Synced');
            return true;
          }
          onStatus('offline', meta.dirty ? 'Pending Sync' : 'Offline / Local');
          return false;
        }
      }

      const remoteRes = await fetchRemoteRow(false);
      if (!remoteRes.ok) {
        const apiRes = await pullApiFallback(meta, localState, baseState);
        if (apiRes.ok) {
          onStatus('online', 'Server Synced');
          return true;
        }
        onStatus('offline', meta.dirty ? 'Pending Sync' : 'Offline / Local');
        return false;
      }

      resetRetryBackoff();
      const row = remoteRes.row;
      if (row && row.data && row.data.state && typeof row.data.state === 'object') {
        const remoteState = row.data.state;
        const remoteUpdatedAt = row.updated_at || row.data.lastUpdated || '';
        const remoteRev = Number(row.data.rev || 0);

        if (!meta.dirty) {
          lastServerUpdatedAt = remoteUpdatedAt;
          lastServerRev = remoteRev;
          saveBaseState(remoteState);
          saveMeta({
            lastUpdated: row.data.lastUpdated || remoteUpdatedAt,
            serverUpdatedAt: remoteUpdatedAt,
            rev: remoteRev,
            dirty: false
          });
          const curRaw = storage.getItem(STATE_KEY) || '';
          const nextJson = JSON.stringify(remoteState);
          if (nextJson !== curRaw) {
            saveLocalState(remoteState);
            onApplyCloud(row.data);
          }
        } else if (localState) {
          const merged = mergeStates(baseState, localState, remoteState);
          lastServerUpdatedAt = remoteUpdatedAt;
          lastServerRev = remoteRev;
          saveBaseState(remoteState);
          saveLocalState(merged);
          onApplyCloud({ state: merged, lastUpdated: row.data.lastUpdated || remoteUpdatedAt });
          pendingPush = true;
        }
      } else if (meta.dirty) {
        pendingPush = true;
      }

      onStatus('online', 'Cloud Live');
      return true;
    }

    async function drainQueue() {
      if (syncRunning) return false;
      syncRunning = true;
      let lastResult = true;
      try {
        while (pendingPush || pendingPull) {
          const meta = loadMeta();
          if (pendingPush || meta.dirty) {
            pendingPush = false;
            lastResult = await doPush();
            if (!lastResult) {
              // Network or CAS retry scheduled; break loop to wait for retry timer
              pendingPull = false;
              break;
            }
          } else if (pendingPull) {
            const silent = pendingSilentPull;
            const force = pendingForcePull;
            pendingPull = false;
            pendingForcePull = false;
            pendingSilentPull = true;
            lastResult = await doPull(silent, force);
          }
        }
      } finally {
        syncRunning = false;
      }
      return lastResult;
    }

    function schedulePush() {
      localEditSeq++;
      const nowIso = new Date(nowFn()).toISOString();
      const prevMeta = loadMeta();
      saveMeta({
        ...prevMeta,
        lastUpdated: nowIso,
        dirty: true
      });
      try {
        const raw = storage.getItem(STATE_KEY);
        if (raw) lastAppliedJson = raw;
      } catch (_) {}

      if (pushTimer) clearScheduledTimer(pushTimer);
      pushTimer = scheduleTimer(() => {
        pushTimer = null;
        pendingPush = true;
        drainQueue();
      }, DEBOUNCE_MS);
    }

    function pushNow() {
      localEditSeq++;
      const nowIso = new Date(nowFn()).toISOString();
      const prevMeta = loadMeta();
      saveMeta({
        ...prevMeta,
        lastUpdated: nowIso,
        dirty: true
      });
      if (pushTimer) {
        clearScheduledTimer(pushTimer);
        pushTimer = null;
      }
      pendingPush = true;
      return drainQueue();
    }

    function requestPull(silent = true, forceFull = false) {
      pendingPull = true;
      if (forceFull) pendingForcePull = true;
      if (!silent) pendingSilentPull = false;
      return drainQueue();
    }

    function handleRealtimeChange(change) {
      const nextRow = change && change.new;
      if (nextRow && nextRow.data && nextRow.data.clientId === clientId && sameServerTime(nextRow.updated_at, lastServerUpdatedAt)) {
        return;
      }
      requestPull(true, true);
    }

    function setRealtimeConnected(val) {
      realtimeConnected = !!val;
    }

    function isRealtimeConnected() {
      return realtimeConnected;
    }

    function isDirty() {
      return !!loadMeta().dirty;
    }

    function handleStorageEvent(ev) {
      if (!ev || ev.key !== STATE_KEY || !ev.newValue) return;
      if (ev.newValue === lastAppliedJson) return;
      try {
        const parsed = JSON.parse(ev.newValue);
        if (parsed && typeof parsed === 'object') {
          lastAppliedJson = ev.newValue;
          onApplyCloud({ state: parsed, lastUpdated: new Date(nowFn()).toISOString() });
        }
      } catch (_) {}
    }

    function startup() {
      if (isDirty()) {
        pendingPush = true;
        return drainQueue();
      }
      return requestPull(true, true);
    }

    function pollTick(tickCount) {
      if (isDocumentHidden()) return;
      if (isDirty()) {
        pendingPush = true;
        drainQueue();
        return;
      }
      const intervalTicks = realtimeConnected
        ? Math.max(1, Math.round(REALTIME_HEALTH_POLL_MS / POLL_TICK_MS))
        : 1;
      if (tickCount % intervalTicks === 0) {
        requestPull(true, false);
      }
    }

    return {
      clientId,
      schedulePush,
      pushNow,
      requestPull,
      drainQueue,
      handleRealtimeChange,
      setRealtimeConnected,
      isRealtimeConnected,
      isDirty,
      handleStorageEvent,
      startup,
      pollTick,
      _debug: () => ({
        syncRunning,
        pendingPush,
        pendingPull,
        lastServerUpdatedAt,
        lastServerRev,
        apiSyncAvailable,
        realtimeConnected
      })
    };
  }

  // Export for Node.js tests without affecting browser globals
  if (typeof module !== 'undefined' && module.exports) {
    module.exports = {
      STATE_KEY,
      META_KEY,
      BASE_KEY,
      normalizeTs,
      sameServerTime,
      mergeStates,
      createSyncEngine
    };
  }

  // Browser bootstrap
  if (typeof window === 'undefined' || typeof document === 'undefined') {
    return;
  }

  let supabaseClient = null;
  let realtimeChannel = null;
  let reconnectTimer = null;

  function initSupabase() {
    try {
      if (window.supabase && window.supabase.createClient) {
        supabaseClient = window.supabase.createClient(SUPABASE_URL, SUPABASE_KEY);
      }
    } catch (e) {
      console.warn('[RegRaffle] Supabase init warning:', e);
    }
  }

  function setCloudStatus(state, text) {
    const headerBadge = document.getElementById('syncBadge');
    if (headerBadge) {
      headerBadge.dataset.state = state;
      const dot = state === 'online' ? '🟢' : state === 'syncing' ? '🔄' : '🟠';
      headerBadge.textContent = `${dot} ${text}`;
      if (state === 'online') {
        headerBadge.style.background = '#ecfdf5';
        headerBadge.style.color = '#065f46';
        headerBadge.style.borderColor = '#10b981';
      } else if (state === 'syncing') {
        headerBadge.style.background = '#eff6ff';
        headerBadge.style.color = '#1e40af';
        headerBadge.style.borderColor = '#60a5fa';
      } else {
        headerBadge.style.background = '#fef2f2';
        headerBadge.style.color = '#991b1b';
        headerBadge.style.borderColor = '#f87171';
      }
    }

    let floatBadge = document.getElementById('rrCloudBadge');
    if (!floatBadge && document.body) {
      floatBadge = document.createElement('div');
      floatBadge.id = 'rrCloudBadge';
      floatBadge.style.cssText = 'position:fixed;bottom:12px;right:12px;padding:5px 12px;font-size:11.5px;font-weight:700;border-radius:99px;z-index:9999;transition:all 0.25s ease;box-shadow:0 3px 10px rgba(0,0,0,0.18);font-family:system-ui,-apple-system,sans-serif;cursor:pointer;';
      floatBadge.title = 'Click to sync with Cloud Database now';
      floatBadge.addEventListener('click', () => {
        if (window.rrCloudSync) window.rrCloudSync.pull(false);
      });
      document.body.appendChild(floatBadge);
    }
    if (!floatBadge) return;

    if (state === 'online') {
      floatBadge.style.background = '#ecfdf5';
      floatBadge.style.color = '#065f46';
      floatBadge.style.border = '1px solid #10b981';
      floatBadge.textContent = '🟢 ' + (text || 'Cloud Live');
    } else if (state === 'syncing') {
      floatBadge.style.background = '#eff6ff';
      floatBadge.style.color = '#1e40af';
      floatBadge.style.border = '1px solid #60a5fa';
      floatBadge.textContent = '🔄 ' + (text || 'Syncing...');
    } else {
      floatBadge.style.background = '#fef2f2';
      floatBadge.style.color = '#991b1b';
      floatBadge.style.border = '1px solid #f87171';
      floatBadge.textContent = '🟠 ' + (text || 'Offline / Local');
    }
  }

  initSupabase();

  const isWorkersHost = typeof location !== 'undefined' && location.hostname && location.hostname.endsWith('.workers.dev');
  const engine = createSyncEngine({
    storage: window.localStorage,
    supabaseClient,
    fetchImpl: typeof fetch === 'function' ? fetch.bind(window) : null,
    apiSyncAvailable: !isWorkersHost,
    onStatus: setCloudStatus,
    onApplyCloud: (payload) => {
      if (typeof window.rrApplyCloud === 'function') {
        window.rrApplyCloud(payload);
      }
    },
    isDocumentHidden: () => document.hidden
  });

  function scheduleRealtimeReconnect() {
    if (reconnectTimer) return;
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      setupRealtimeListener();
    }, RECONNECT_DELAY_MS);
  }

  function setupRealtimeListener() {
    if (!supabaseClient || !supabaseClient.channel) return;
    try {
      if (realtimeChannel && supabaseClient.removeChannel) {
        try { supabaseClient.removeChannel(realtimeChannel); } catch (_) {}
      }
      realtimeChannel = supabaseClient
        .channel(`eventsprc_reg_raffle_realtime_${Date.now()}`)
        .on('postgres_changes', {
          event: '*',
          schema: 'public',
          table: 'party_sync',
          filter: `room=eq.${SUPABASE_ROOM}`
        }, (payload) => {
          engine.handleRealtimeChange(payload);
        })
        .subscribe((status) => {
          const isUp = status === 'SUBSCRIBED';
          engine.setRealtimeConnected(isUp);
          if (status === 'CHANNEL_ERROR' || status === 'TIMED_OUT' || status === 'CLOSED') {
            scheduleRealtimeReconnect();
          }
        });
    } catch (e) {
      console.warn('[RegRaffle] Realtime subscribe warning:', e);
      engine.setRealtimeConnected(false);
      scheduleRealtimeReconnect();
    }
  }

  window.rrCloudSync = {
    push: () => engine.schedulePush(),
    pushNow: () => engine.pushNow(),
    pull: (silent = false) => engine.requestPull(silent, true)
  };

  setupRealtimeListener();
  engine.startup();

  let pollTicks = 0;
  setInterval(() => {
    pollTicks++;
    engine.pollTick(pollTicks);
  }, POLL_TICK_MS);

  document.addEventListener('visibilitychange', () => {
    if (!document.hidden) {
      if (!engine.isRealtimeConnected()) setupRealtimeListener();
      if (engine.isDirty()) engine.pushNow();
      else engine.requestPull(true, false);
    }
  });

  window.addEventListener('focus', () => {
    if (!engine.isRealtimeConnected()) setupRealtimeListener();
    if (engine.isDirty()) engine.pushNow();
    else engine.requestPull(true, false);
  });

  window.addEventListener('online', () => {
    setupRealtimeListener();
    if (engine.isDirty()) engine.pushNow();
    else engine.requestPull(true, true);
  });

  window.addEventListener('storage', (ev) => {
    engine.handleStorageEvent(ev);
  });
})(typeof globalThis !== 'undefined' ? globalThis : this);
