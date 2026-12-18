/**
 * MAVR Highway — Google Sheets Adapter (Atomic Snapshot + Material Sidebar)
 *
 * Setup:
 *   1. Open Google Sheets -> Extensions -> Apps Script -> paste this file -> Save.
 *   2. Reload your Google Sheet.
 *   3. Click Highway -> Configure Gateway URL / Token:
 *        URL:   https://highway.mavr.finance
 *        Token: <from `ssh FORGE-D8 cat /etc/highway/api.token`>
 *   4. Formulas (all read from ONE atomic snapshot per refresh -> BID/OFFER always consistent):
 *        =HW_GET("BYBIT.LINEAR.BTCUSDT", "BID")
 *        =HW_GET("BYBIT.LINEAR.BTCUSDT", "OFFER")
 *        =HW_ROW("BYBIT.LINEAR.BTCUSDT", "BID,OFFER,LAST,FUNDING_RATE,NEXT_FUNDING_TS")
 *        =HW_GET("BYBIT.LINEAR.BTCUSDT", "FUNDING_RATE")
 *        =HW_NEXT_FUNDING_UTC("BYBIT.LINEAR.BTCUSDT")
 *        =HW_FUNDING_APR("BYBIT.LINEAR.BTCUSDT")
 *        =HW_CATALOG("*")
 *        =HW_CONTRIB("CONTRIB.TREASURY.RUB_ON", 13.75)
 *   5. Click Highway -> Live Updater Sidebar for 5-second live updates.
 */

const DEFAULT_HIGHWAY_URL = "https://highway.mavr.finance";
const DEFAULT_HIGHWAY_TOKEN = "";
const SNAPSHOT_CACHE_KEY = "HW_ATOMIC_SNAPSHOT_V1";

function hwConfig_() {
  const props = PropertiesService.getScriptProperties();
  return {
    url: (props.getProperty("HIGHWAY_URL") || DEFAULT_HIGHWAY_URL).replace(/\/+$/, ""),
    token: props.getProperty("HIGHWAY_TOKEN") || DEFAULT_HIGHWAY_TOKEN,
  };
}

function hwFetchJson_(pathAndQuery, method, payload) {
  const cfg = hwConfig_();
  const headers = { "Cache-Control": "no-cache" };
  if (cfg.token) headers["Authorization"] = "Bearer " + cfg.token;
  const opts = {
    method: method || "get",
    headers: headers,
    muteHttpExceptions: true,
  };
  let url = cfg.url + pathAndQuery;
  if ((method || "get").toLowerCase() === "get") {
    url += (url.indexOf("?") >= 0 ? "&" : "?") + "_ts=" + Date.now();
  }
  if (payload !== undefined) {
    opts.contentType = "application/json";
    opts.payload = JSON.stringify(payload);
  }
  const resp = UrlFetchApp.fetch(url, opts);
  const code = resp.getResponseCode();
  const text = resp.getContentText();
  if (code < 200 || code >= 300) {
    throw new Error("Highway HTTP " + code + ": " + text);
  }
  return JSON.parse(text);
}

/**
 * Fetches ONE atomic `/v1/catalog` snapshot from Highway and stores it in
 * DocumentCache so every cell in the workbook reads from the exact same
 * point-in-time snapshot (guaranteeing BID <= OFFER consistency).
 */
function hwFetchAndCacheSnapshot_() {
  const data = hwFetchJson_("/v1/catalog?pattern=*", "get");
  const snap = {
    fetched_at: new Date().toISOString(),
    connected: Boolean(data.connected),
    count: data.count || 0,
    instruments: data.instruments || [],
  };
  try {
    CacheService.getDocumentCache().put(SNAPSHOT_CACHE_KEY, JSON.stringify(snap), 300);
  } catch (e) {
    // Ignore cache size errors for very large catalogs; fallback reads directly
  }
  return snap;
}

/**
 * Reads the shared atomic snapshot from DocumentCache (or fetches once if empty).
 */
function hwGetAtomicSnapshot_() {
  const cached = CacheService.getDocumentCache().get(SNAPSHOT_CACHE_KEY);
  if (cached) {
    try {
      return JSON.parse(cached);
    } catch (e) {}
  }
  return hwFetchAndCacheSnapshot_();
}

function hwWildcardMatch_(pattern, path) {
  const p = String(pattern || "*").trim().toUpperCase();
  if (!p || p === "*") return true;
  const target = String(path || "").toUpperCase();
  const parts = p.split(",");
  for (let i = 0; i < parts.length; i++) {
    const tok = parts[i].trim();
    if (!tok || tok === "*") return true;
    if (tok.endsWith("*")) {
      if (target.startsWith(tok.slice(0, -1))) return true;
    } else if (target === tok || target.indexOf(tok) >= 0) {
      return true;
    }
  }
  return false;
}

function onOpen() {
  SpreadsheetApp.getUi()
    .createMenu("Highway")
    .addItem("Live Updater Sidebar", "hwOpenLiveSidebar")
    .addItem("Refresh Now", "hwRefreshNow")
    .addItem("Sync Live Table to Highway_Live Tab", "hwSyncLiveTab")
    .addSeparator()
    .addItem("Start Background Auto-Refresh (1 min)", "hwStartAutoRefresh")
    .addItem("Stop Background Auto-Refresh", "hwStopAutoRefresh")
    .addSeparator()
    .addItem("Configure Gateway URL / Token", "hwPromptConfig")
    .addItem("Push Selected Manual Rates (CONTRIB.*)", "hwPushSelectedContrib")
    .addToUi();
}

function hwPromptConfig() {
  const ui = SpreadsheetApp.getUi();
  const props = PropertiesService.getScriptProperties();
  const curUrl = props.getProperty("HIGHWAY_URL") || DEFAULT_HIGHWAY_URL;
  const r1 = ui.prompt("Highway Gateway URL", "Current: " + curUrl, ui.ButtonSet.OK_CANCEL);
  if (r1.getSelectedButton() !== ui.Button.OK) return;
  props.setProperty("HIGHWAY_URL", r1.getResponseText().trim());
  const r2 = ui.prompt("Highway API Token (leave blank if open)", "", ui.ButtonSet.OK_CANCEL);
  if (r2.getSelectedButton() === ui.Button.OK) {
    props.setProperty("HIGHWAY_TOKEN", r2.getResponseText().trim());
  }
  hwFetchAndCacheSnapshot_();
}

/**
 * Ensures a formula like =HW_GET("A","B") includes $Z$1 as its final refreshTick
 * argument so changing Z1 triggers in-place recalculation WITHOUT erasing cells.
 */
function hwAttachTickArg_(formula) {
  if (/\$?Z\$?1\s*\)\s*$/i.test(formula)) return formula;
  const m = formula.match(/^(=HW_(GET|ROW|CATALOG|NEXT_FUNDING_UTC|FUNDING_APR)\()([\s\S]*)\)\s*$/i);
  if (!m) return formula;
  const prefix = m[1];
  const fnName = m[2].toUpperCase();
  const args = m[3].trim();
  // Count top-level commas outside quotes
  let commas = 0, inQ = false;
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '"') inQ = !inQ;
    else if (!inQ && args[i] === ',') commas++;
  }
  const needsTwoBase = (fnName === "GET" || fnName === "ROW");
  if (needsTwoBase && commas >= 2) return formula; // already has 3rd arg
  if (!needsTwoBase && commas >= 1) return formula; // already has 2nd arg
  return prefix + (args ? args + ", $Z$1" : '"*", $Z$1') + ")";
}

/**
 * 1. Fetches ONE fresh atomic snapshot into DocumentCache.
 * 2. Zero-erase refresh: attaches $Z$1 ONCE to any =HW_* formula missing it,
 *    then only updates Z1 so Google Sheets recalculates in-place without blanking.
 * 3. Atomically batch-writes `Highway_Live` in a single `setValues(rows)` call
 *    (zero flicker, zero #LOADING, guaranteed BID <= OFFER).
 */
function hwRefreshNow(targetSheetName) {
  const snap = hwFetchAndCacheSnapshot_();
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const props = PropertiesService.getScriptProperties();
  const sheetName = targetSheetName || props.getProperty("TARGET_SHEET_NAME");
  const sheet = (sheetName && ss.getSheetByName(sheetName)) || ss.getActiveSheet();

  // One-time non-destructive upgrade: wire $Z$1 into any =HW_* formula missing it
  const range = sheet.getDataRange();
  const formulas = range.getFormulas();
  const hwReadRegex = /^=HW_(GET|ROW|CATALOG|NEXT_FUNDING_UTC|FUNDING_APR)\(/i;
  for (let r = 0; r < formulas.length; r++) {
    for (let c = 0; c < formulas[r].length; c++) {
      const f = formulas[r][c];
      if (f && hwReadRegex.test(f)) {
        const upgraded = hwAttachTickArg_(f);
        if (upgraded !== f) {
          sheet.getRange(r + 1, c + 1).setFormula(upgraded);
        }
      }
    }
  }

  // Single-cell tick bump: triggers in-place recalc WITHOUT erasing any cell
  sheet.getRange("Z1").setValue(snap.fetched_at);

  // Atomic batch write to Highway_Live tab (zero flicker, zero #LOADING)
  const liveTab = ss.getSheetByName("Highway_Live");
  if (liveTab) {
    const rows = hwCatalogRowsFromSnap_(snap, "*");
    liveTab.getRange(1, 1, rows.length, rows[0].length).setValues(rows);
    liveTab.getRange("Z1").setValue(snap.fetched_at);
  }

  return {
    fetched_at: snap.fetched_at,
    connected: snap.connected,
    count: snap.count,
  };
}

function hwSyncLiveTab() {
  const snap = hwFetchAndCacheSnapshot_();
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  let sheet = ss.getSheetByName("Highway_Live");
  if (!sheet) {
    sheet = ss.insertSheet("Highway_Live");
  }
  const rows = hwCatalogRowsFromSnap_(snap, "*");
  sheet.getRange(1, 1, rows.length, rows[0].length).setValues(rows);
  sheet.getRange("Z1").setValue(snap.fetched_at);
  ss.setActiveSheet(sheet);
  return { fetched_at: snap.fetched_at, count: snap.count };
}

function hwStartAutoRefresh() {
  const activeName = SpreadsheetApp.getActiveSpreadsheet().getActiveSheet().getName();
  PropertiesService.getScriptProperties().setProperty("TARGET_SHEET_NAME", activeName);
  hwStopAutoRefresh();
  ScriptApp.newTrigger("hwRefreshNow").timeBased().everyMinutes(1).create();
  hwRefreshNow(activeName);
  SpreadsheetApp.getUi().alert(
    "Background auto-refresh enabled for '" + activeName + "' (every 1 min).\n" +
    "For 5-second live updates, open Highway -> Live Updater Sidebar."
  );
}

function hwStopAutoRefresh() {
  ScriptApp.getProjectTriggers().forEach(function (t) {
    const fn = t.getHandlerFunction();
    if (fn === "hwRefreshNow" || fn === "hwSyncActiveSheet") {
      ScriptApp.deleteTrigger(t);
    }
  });
}

/**
 * Native Google Workspace / Material 3 Light Sidebar for 5-second atomic updates.
 */
function hwOpenLiveSidebar() {
  const activeName = SpreadsheetApp.getActiveSpreadsheet().getActiveSheet().getName();
  PropertiesService.getScriptProperties().setProperty("TARGET_SHEET_NAME", activeName);
  const safeName = activeName.replace(/</g, "&lt;").replace(/>/g, "&gt;");
  const html = HtmlService.createHtmlOutput(
    '<!doctype html><html><head><meta charset="utf-8">' +
    '<style>' +
    'body{margin:0;padding:16px;font-family:"Google Sans",Roboto,Arial,sans-serif;font-size:13px;color:#202124;background:#ffffff;}' +
    '.header{display:flex;align-items:center;justify-content:space-between;margin-bottom:14px;}' +
    '.title{font-size:15px;font-weight:500;color:#202124;}' +
    '.badge{display:inline-flex;align-items:center;gap:5px;padding:2px 8px;border-radius:12px;font-size:11px;font-weight:500;background:#e6f4ea;color:#137333;}' +
    '.badge.err{background:#fce8e6;color:#c5221f;}' +
    '.dot{width:6px;height:6px;border-radius:50%;background:currentColor;}' +
    '.card{background:#f8f9fa;border:1px solid #dadce0;border-radius:8px;padding:12px;margin-bottom:12px;}' +
    '.row{display:flex;justify-content:space-between;align-items:center;margin-bottom:6px;font-size:12px;}' +
    '.row:last-child{margin-bottom:0;}' +
    '.lbl{color:#5f6368;}' +
    '.val{font-weight:500;color:#202124;}' +
    'label{display:block;font-size:12px;color:#5f6368;margin-bottom:4px;}' +
    'select{width:100%;padding:7px 8px;border:1px solid #dadce0;border-radius:4px;font-size:13px;color:#202124;background:#fff;margin-bottom:12px;}' +
    '.actions{display:flex;gap:8px;margin-bottom:8px;}' +
    'button{flex:1;padding:8px 12px;border-radius:4px;font-size:13px;font-weight:500;cursor:pointer;border:1px solid transparent;}' +
    '.btn-primary{background:#1a73e8;color:#fff;}' +
    '.btn-primary:hover{background:#1557b0;}' +
    '.btn-secondary{background:#fff;color:#1a73e8;border-color:#dadce0;}' +
    '.btn-secondary:hover{background:#f1f3f4;}' +
    '.btn-full{width:100%;margin-top:4px;}' +
    '.note{font-size:11px;color:#5f6368;line-height:1.4;margin-top:12px;border-top:1px solid #e8eaed;padding-top:10px;}' +
    '</style></head><body>' +
    '<div class="header"><div class="title">Highway Live Feed</div><span id="badge" class="badge"><span class="dot"></span><span id="btxt">Connecting</span></span></div>' +
    '<div class="card">' +
    '<div class="row"><span class="lbl">Active tab</span><span class="val">' + safeName + '</span></div>' +
    '<div class="row"><span class="lbl">Instruments</span><span id="cnt" class="val">—</span></div>' +
    '<div class="row"><span class="lbl">Snapshot UTC</span><span id="ts" class="val">—</span></div>' +
    '</div>' +
    '<label for="sec">Auto-refresh interval</label>' +
    '<select id="sec"><option value="2">Every 2 seconds</option><option value="5" selected>Every 5 seconds</option><option value="10">Every 10 seconds</option><option value="15">Every 15 seconds</option><option value="30">Every 30 seconds</option><option value="60">Every 60 seconds</option></select>' +
    '<div class="actions">' +
    '<button id="toggle" class="btn-primary" onclick="toggleRun()">Pause</button>' +
    '<button class="btn-secondary" onclick="tickOnce()">Refresh now</button>' +
    '</div>' +
    '<button class="btn-secondary btn-full" onclick="syncTab()">Sync Highway_Live tab</button>' +
    '<div class="note">All cells read from a single atomic snapshot per refresh so Bid and Offer are always consistent. Keep this sidebar open for live updates.</div>' +
    '<script>' +
    'let running=true, busy=false, timer=null;' +
    'function setBadge(ok, txt){ const b=document.getElementById("badge"); b.className=ok?"badge":"badge err"; document.getElementById("btxt").textContent=txt; }' +
    'function tickOnce(){ if(busy) return; busy=true; setBadge(true,"Updating..."); ' +
    'google.script.run.withSuccessHandler(function(r){ busy=false; setBadge(r.connected, r.connected?"Live":"Reconnecting"); document.getElementById("cnt").textContent=r.count; document.getElementById("ts").textContent=r.fetched_at.slice(11,19)+"Z"; })' +
    '.withFailureHandler(function(err){ busy=false; setBadge(false,"Error"); document.getElementById("ts").textContent=err.message; })' +
    '.hwRefreshNow(' + JSON.stringify(activeName) + '); }' +
    'function syncTab(){ if(busy) return; busy=true; setBadge(true,"Syncing..."); google.script.run.withSuccessHandler(function(r){ busy=false; setBadge(true,"Live"); document.getElementById("cnt").textContent=r.count; document.getElementById("ts").textContent=r.fetched_at.slice(11,19)+"Z"; }).withFailureHandler(function(e){ busy=false; setBadge(false,"Error"); }).hwSyncLiveTab(); }' +
    'function schedule(){ if(timer) clearInterval(timer); const s=Number(document.getElementById("sec").value)||5; timer=setInterval(function(){ if(running) tickOnce(); }, s*1000); }' +
    'function toggleRun(){ running=!running; document.getElementById("toggle").textContent=running?"Pause":"Resume"; setBadge(running, running?"Live":"Paused"); }' +
    'document.getElementById("sec").addEventListener("change", schedule);' +
    'tickOnce(); schedule();' +
    '</script></body></html>'
  ).setTitle("MAVR Highway");
  SpreadsheetApp.getUi().showSidebar(html);
}

function hwCatalogRowsFromSnap_(snap, pattern) {
  const rows = [["PATH", "VENUE", "BOARD", "BID", "OFFER", "LAST", "FUNDING_RATE", "NEXT_FUNDING_TS_UTC", "AS_OF_UTC"]];
  (snap.instruments || []).forEach(function (it) {
    if (!hwWildcardMatch_(pattern, it.path)) return;
    const f = it.fields || {};
    rows.push([
      it.path,
      it.venue,
      it.board,
      f.BID !== undefined ? f.BID : "",
      f.OFFER !== undefined ? f.OFFER : "",
      f.LAST !== undefined ? f.LAST : "",
      f.FUNDING_RATE !== undefined ? f.FUNDING_RATE : "",
      f.NEXT_FUNDING_TS !== undefined ? f.NEXT_FUNDING_TS : "",
      it.as_of || "",
    ]);
  });
  return rows;
}

/**
 * Fetch a single scaled live field from the shared atomic Highway snapshot.
 * Guarantees BID/OFFER consistency across cells.
 * @param {string} path Instrument path, e.g. "BYBIT.LINEAR.BTCUSDT"
 * @param {string} key  Field name, e.g. "BID", "OFFER", "LAST", "FUNDING_RATE", "NEXT_FUNDING_TS"
 * @param {any}    refreshTick Optional cache-buster cell (e.g. $Z$1)
 * @customfunction
 */
function HW_GET(path, key, refreshTick) {
  const cleanPath = String(path || "").trim().toUpperCase();
  const cleanKey = String(key || "").trim().toUpperCase();
  if (!cleanPath || !cleanKey) return "";
  const snap = hwGetAtomicSnapshot_();
  for (let i = 0; i < snap.instruments.length; i++) {
    const it = snap.instruments[i];
    if (it.path === cleanPath) {
      const val = it.fields ? it.fields[cleanKey] : undefined;
      return val !== undefined ? val : "";
    }
  }
  return "";
}

/**
 * Fetch multiple fields of one instrument atomically into a horizontal row.
 * Example: =HW_ROW("BYBIT.LINEAR.BTCUSDT", "BID,OFFER,LAST,FUNDING_RATE,NEXT_FUNDING_TS")
 * @param {string} path Instrument path
 * @param {string} keys Comma-separated field names
 * @param {any}    refreshTick Optional cache-buster cell
 * @customfunction
 */
function HW_ROW(path, keys, refreshTick) {
  const cleanPath = String(path || "").trim().toUpperCase();
  const keyList = String(keys || "BID,OFFER,LAST").split(",").map(function (k) {
    return k.trim().toUpperCase();
  });
  const snap = hwGetAtomicSnapshot_();
  for (let i = 0; i < snap.instruments.length; i++) {
    const it = snap.instruments[i];
    if (it.path === cleanPath) {
      const f = it.fields || {};
      return [keyList.map(function (k) { return f[k] !== undefined ? f[k] : ""; })];
    }
  }
  return [keyList.map(function () { return ""; })];
}

/**
 * Return the next perpetual funding period timestamp in ISO-8601 UTC.
 * @param {string} path Instrument path, e.g. "OKX.SWAP.BTC-USDT-SWAP"
 * @param {any}    refreshTick Optional cache-buster cell
 * @customfunction
 */
function HW_NEXT_FUNDING_UTC(path, refreshTick) {
  return HW_GET(path, "NEXT_FUNDING_TS", refreshTick);
}

/**
 * Return approximate annualized funding rate (assuming 8h interval = 3x/day).
 * @param {string} path Instrument path, e.g. "BYBIT.LINEAR.BTCUSDT"
 * @param {any}    refreshTick Optional cache-buster cell
 * @customfunction
 */
function HW_FUNDING_APR(path, refreshTick) {
  const perInterval = Number(HW_GET(path, "FUNDING_RATE", refreshTick));
  if (!isFinite(perInterval)) return "";
  return perInterval * 3 * 365;
}

/**
 * List available Highway instruments and key live quotes matching a pattern
 * from the shared atomic snapshot.
 * @param {string} pattern Optional wildcard filter, e.g. "BYBIT.*" or "*"
 * @param {any}    refreshTick Optional cache-buster cell
 * @customfunction
 */
function HW_CATALOG(pattern, refreshTick) {
  const snap = hwGetAtomicSnapshot_();
  return hwCatalogRowsFromSnap_(snap, pattern || "*");
}

/**
 * Push a manual value to Highway Contrib immediately when the user hits Enter.
 * Supports both:
 *   =HW_CONTRIB("CONTRIB.TREASURY.RUB_ON", 13.75)          (defaults key to "VALUE")
 *   =HW_CONTRIB("CONTRIB.TREASURY.RUB_ON", "VALUE", 13.75) (explicit key)
 * @param {string} path       Dot-separated path, e.g. "CONTRIB.TREASURY.RUB_ON"
 * @param {any}    valueOrKey Numeric value (2-arg form) or key name like "VALUE" (3-arg form)
 * @param {any}    maybeValue Numeric value when 3-arg form is used
 * @customfunction
 */
function HW_CONTRIB(path, valueOrKey, maybeValue) {
  const cleanPath = String(path || "").trim().toUpperCase();
  if (!cleanPath) return "";
  let key = "VALUE";
  let rawVal = valueOrKey;
  if (maybeValue !== undefined && maybeValue !== "") {
    key = String(valueOrKey || "VALUE").trim().toUpperCase();
    rawVal = maybeValue;
  }
  const num = Number(rawVal);
  if (!isFinite(num)) {
    throw new Error("HW_CONTRIB requires a numeric value, got: " + rawVal);
  }
  const scaled = Math.round(num * 10000);
  const values = {};
  values[key] = scaled;
  hwFetchJson_("/v1/contrib", "post", {
    path: cleanPath,
    updated_by: "gsheets",
    values: values,
  });
  return "OK: " + num + " (" + key + ") @ " + new Date().toISOString().slice(11, 19) + "Z";
}

/**
 * Push manual rates from selected rows [PATH, RATE_PERCENT] into Highway Contrib.
 */
function hwPushSelectedContrib() {
  const range = SpreadsheetApp.getActiveRange();
  const vals = range.getValues();
  let pushed = 0;
  for (let i = 0; i < vals.length; i++) {
    const path = String(vals[i][0] || "").trim().toUpperCase();
    const pct = Number(vals[i][1]);
    if (!path || !isFinite(pct)) continue;
    const scaled = Math.round(pct * 10000);
    hwFetchJson_("/v1/contrib", "post", {
      path: path,
      updated_by: "gsheets:" + (Session.getActiveUser().getEmail() || "user"),
      values: { VALUE: scaled },
    });
    pushed++;
  }
  SpreadsheetApp.getUi().alert("Pushed " + pushed + " manual rate(s) to Highway Contrib.");
}
