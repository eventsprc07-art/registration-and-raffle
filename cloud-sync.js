/**
 * Registration & Raffle
 * Hybrid Dual-Cloud Sync Engine: Supabase Cloud DB (Realtime) + Local/Render API Fallback + localStorage
 * Isolated Room: eventsprc_reg_raffle (in public.party_sync)
 */
(function () {
  'use strict';

  const STATE_KEY = 'regraffle_v1';
  const META_KEY = 'regraffle_sync_meta_v1';

  const SUPABASE_URL = 'https://jirwgxqswmgzdwjuqnkl.supabase.co';
  const SUPABASE_KEY = 'sb_publishable_VpiUA5atIrkhbrrq1lY8cg_nxrfXJmx';
  const SUPABASE_ROOM = 'eventsprc_reg_raffle';
  const API_SYNC_ENDPOINT = '/api/sync';
  const SYNC_INTERVAL_MS = 60000;
  const DEBOUNCE_MS = 500;

  let supabaseClient = null;
  let isSyncing = false;
  let pushTimer = null;
  let lastAppliedJson = '';
  let lastServerUpdatedAt = '';

  function initSupabase() {
    try {
      if (window.supabase && window.supabase.createClient) {
        supabaseClient = window.supabase.createClient(SUPABASE_URL, SUPABASE_KEY);
      }
    } catch (e) {
      console.warn('[RegRaffle] Supabase init warning:', e);
    }
  }

  function setupRealtimeListener() {
    if (!supabaseClient || !supabaseClient.channel) return;
    try {
      supabaseClient
        .channel('eventsprc_reg_raffle_realtime')
        .on('postgres_changes', {
          event: '*',
          schema: 'public',
          table: 'party_sync',
          filter: `room=eq.${SUPABASE_ROOM}`
        }, () => {
          pullFromClouds(true, true);
        })
        .subscribe();
    } catch (e) {
      console.warn('[RegRaffle] Realtime subscribe warning:', e);
    }
  }

  function getLocalTimestamp() {
    try {
      const m = JSON.parse(localStorage.getItem(META_KEY) || '{}');
      return m.lastUpdated || '';
    } catch (_) {
      return '';
    }
  }

  function setLocalTimestamp(iso) {
    try {
      localStorage.setItem(META_KEY, JSON.stringify({ lastUpdated: iso }));
    } catch (_) {}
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
      floatBadge.addEventListener('click', () => pullFromClouds(false, true));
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

  function buildPayload(nowIso) {
    let state = null;
    try {
      const raw = localStorage.getItem(STATE_KEY);
      if (raw) {
        state = JSON.parse(raw);
        lastAppliedJson = raw;
      }
    } catch (_) {}
    return {
      state: state && typeof state === 'object' ? state : {},
      lastUpdated: nowIso || new Date().toISOString()
    };
  }

  function schedulePush() {
    const nowIso = new Date().toISOString();
    setLocalTimestamp(nowIso);
    try {
      const raw = localStorage.getItem(STATE_KEY);
      if (raw) lastAppliedJson = raw;
    } catch (_) {}
    if (pushTimer) clearTimeout(pushTimer);
    pushTimer = setTimeout(() => pushToClouds(nowIso), DEBOUNCE_MS);
  }

  async function pushToClouds(explicitIso) {
    if (isSyncing) return false;
    isSyncing = true;
    setCloudStatus('syncing', 'Saving to Cloud...');
    const nowIso = explicitIso || new Date().toISOString();
    setLocalTimestamp(nowIso);
    const payload = buildPayload(nowIso);

    let supaOk = false;
    let apiOk = false;

    if (supabaseClient) {
      try {
        const { error } = await supabaseClient.from('party_sync').upsert({
          room: SUPABASE_ROOM,
          data: payload,
          updated_at: nowIso
        });
        if (!error) {
          supaOk = true;
          lastServerUpdatedAt = nowIso;
        }
        else console.warn('[RegRaffle] Supabase push error:', error);
      } catch (e) {
        console.warn('[RegRaffle] Supabase push exception:', e);
      }
    }

    try {
      const res = await fetch(API_SYNC_ENDPOINT, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });
      if (res.ok) apiOk = true;
    } catch (_) {}

    if (supaOk || apiOk) {
      setCloudStatus('online', supaOk ? 'Cloud Live' : 'Server Synced');
    } else {
      setCloudStatus('offline', 'Saved Locally');
    }
    isSyncing = false;
    return supaOk || apiOk;
  }

  async function pullFromClouds(silent = true, forceFull = false) {
    if (isSyncing) return false;
    isSyncing = true;
    if (!silent) setCloudStatus('syncing', 'Syncing...');

    const localIso = getLocalTimestamp();
    const localTime = Date.parse(localIso || 0) || 0;
    const currentLocalRaw = localStorage.getItem(STATE_KEY);
    const hasLocalSaved = currentLocalRaw !== null;

    let latestPayload = null;
    let latestTime = hasLocalSaved ? localTime : 0;
    let connected = false;

    if (supabaseClient) {
      try {
        if (!forceFull && lastServerUpdatedAt) {
          const { data: metaRows, error: metaErr } = await supabaseClient
            .from('party_sync')
            .select('updated_at')
            .eq('room', SUPABASE_ROOM)
            .limit(1);
          if (!metaErr && metaRows && metaRows.length && metaRows[0].updated_at === lastServerUpdatedAt) {
            setCloudStatus('online', 'Cloud Live');
            isSyncing = false;
            return true;
          }
        }

        const { data: rows, error } = await supabaseClient
          .from('party_sync')
          .select('data, updated_at')
          .eq('room', SUPABASE_ROOM)
          .limit(1);

        if (!error) {
          connected = true;
          if (rows && rows.length) {
            if (rows[0].updated_at) lastServerUpdatedAt = rows[0].updated_at;
            if (rows[0].data) {
              const incoming = rows[0].data;
              const incTime = Date.parse(rows[0].updated_at || incoming.lastUpdated || 0) || 0;
              if (incoming.state && typeof incoming.state === 'object' && (!hasLocalSaved || incTime > latestTime)) {
                latestTime = incTime;
                latestPayload = incoming;
              }
            }
          }
        }
      } catch (e) {
        console.warn('[RegRaffle] Supabase pull warning:', e);
      }
    }

    try {
      const res = await fetch(API_SYNC_ENDPOINT, { cache: 'no-store' });
      if (res.ok) {
        connected = true;
        const json = await res.json();
        const incoming = json && json.data ? json.data : json;
        if (incoming && incoming.state && typeof incoming.state === 'object') {
          const incTime = Date.parse(incoming.lastUpdated || 0) || 0;
          if (!hasLocalSaved || incTime > latestTime) {
            latestTime = incTime;
            latestPayload = incoming;
          }
        }
      }
    } catch (_) {}

    if (latestPayload && latestPayload.state && typeof latestPayload.state === 'object') {
      const nextJson = JSON.stringify(latestPayload.state);
      const currentJson = currentLocalRaw || lastAppliedJson || '';
      if (latestPayload.lastUpdated) {
        setLocalTimestamp(latestPayload.lastUpdated);
      }
      if (nextJson !== currentJson) {
        localStorage.setItem(STATE_KEY, nextJson);
        lastAppliedJson = nextJson;
        if (typeof window.rrApplyCloud === 'function') {
          window.rrApplyCloud(latestPayload);
        }
      }
    }

    setCloudStatus(connected ? 'online' : 'offline', connected ? 'Cloud Live' : 'Offline / Local');
    isSyncing = false;
    return connected;
  }

  window.rrCloudSync = {
    push: schedulePush,
    pushNow: pushToClouds,
    pull: (silent = false) => pullFromClouds(silent, true)
  };

  initSupabase();
  setupRealtimeListener();
  setTimeout(() => pullFromClouds(true, true), 400);
  setInterval(() => {
    if (!document.hidden) pullFromClouds(true, false);
  }, SYNC_INTERVAL_MS);
  document.addEventListener('visibilitychange', () => {
    if (!document.hidden) pullFromClouds(true, false);
  });
})();
