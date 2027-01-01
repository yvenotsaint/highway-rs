/**
 * MAVR Highway — Google Sheets Adapter (Scoped Atomic Snapshot + Material Sidebar)
 *
 * Setup:
 *   1. Open Google Sheets -> Extensions -> Apps Script -> paste this file -> Save.
 *   2. Reload your Google Sheet.
 *   3. Click Highway -> Configure Gateway URL / Token:
 *        URL:   https://highway.example.com (address of your gateway)
 *        Token: <access token from whoever runs your gateway>
 *   4. Formulas:
 *        =HW_GET("BYBIT.LINEAR.BTCUSDT", "BID")
 *        =HW_GET("BYBIT.LINEAR.BTCUSDT", "OFFER")
 *        =HW_ROW("BYBIT.LINEAR.BTCUSDT", "BID,OFFER,LAST,FUNDING_RATE,NEXT_FUNDING_TS")
 *        =HW_NEXT_FUNDING_UTC("BYBIT.LINEAR.BTCUSDT")
 *        =HW_FUNDING_APR("BYBIT.LINEAR.BTCUSDT")
 *        =HW_CATALOG("BYBIT.*")                          (on-demand, never auto-refreshed)
 *        =HW_CONTRIB("CONTRIB.TREASURY.RUB_ON", 13.75)   (sends immediately on Enter)
 *   5. Click Highway -> Live Updater Sidebar (15s default).
 */

const DEFAULT_HIGHWAY_TOKEN = "";
const SNAPSHOT_CACHE_KEY = "HW_SCOPED_SNAPSHOT_V1";

function hwConfig_() {
  const props = PropertiesService.getScriptProperties();
  return {
    url: (props.getProperty("HIGHWAY_URL") || "").replace(/\/+$/, ""),
    token: props.getProperty("HIGHWAY_TOKEN") || DEFAULT_HIGHWAY_TOKEN,
  };
}

function hwFetchJson_(pathAndQuery, method, payload) {
  const cfg = hwConfig_();
  if (!cfg.url) throw new Error("No gateway address. Set it in Highway -> Configure Gateway URL / Token");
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
 * Fetches ONE atomic snapshot for ONLY the requested comma-separated paths
 * (scales to 10,000+ instruments in Highway without pulling the full catalog)
 * and stores it in DocumentCache so BID/OFFER across cells stay consistent.
 */
function hwFetchScopedSnapshot_(paths) {
  const unique = Array.from(new Set(paths.filter(Boolean)));
  const pattern = unique.length > 0 ? unique.join(",") : "*";
  const data = hwFetchJson_("/v1/catalog?pattern=" + encodeURIComponent(pattern), "get");
  const byPath = {};
  (data.instruments || []).forEach(function (it) {
    byPath[it.path] = it;
  });
  const snap = {
    fetched_at: new Date().toISOString(),
    connected: Boolean(data.connected),
    count: Object.keys(byPath).length,
    byPath: byPath,
  };
  try {
    CacheService.getDocumentCache().put(SNAPSHOT_CACHE_KEY, JSON.stringify(snap), 300);
  } catch (e) {}
  return snap;
}

function hwGetCachedInstrument_(cleanPath) {
  const cached = CacheService.getDocumentCache().get(SNAPSHOT_CACHE_KEY);
  if (cached) {
    try {
      const snap = JSON.parse(cached);
      if (snap.byPath && snap.byPath[cleanPath]) {
        return snap.byPath[cleanPath];
      }
    } catch (e) {}
  }
  // Fallback for first-time formula entry before a refresh cycle
  const d = hwFetchJson_("/v1/lvc?path=" + encodeURIComponent(cleanPath), "get");
  const segs = String(d.path || cleanPath).split(".");
  return {
    path: d.path,
    venue: segs[0] || "",
    board: segs[1] || "",
    decimals: d.decimals,
    stale: d.stale,
    fields: d.fields || {},
    as_of: d.as_of,
  };
}

function onOpen() {
  SpreadsheetApp.getUi()
    .createMenu("Highway")
    .addItem("Live Updater Sidebar", "hwOpenLiveSidebar")
    .addItem("Refresh Now", "hwRefreshNow")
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
  const curUrl = props.getProperty("HIGHWAY_URL") || "not set";
  const r1 = ui.prompt("Highway Gateway URL", "Current: " + curUrl, ui.ButtonSet.OK_CANCEL);
  if (r1.getSelectedButton() !== ui.Button.OK) return;
  props.setProperty("HIGHWAY_URL", r1.getResponseText().trim());
  const r2 = ui.prompt("Highway API Token (leave blank if open)", "", ui.ButtonSet.OK_CANCEL);
  if (r2.getSelectedButton() === ui.Button.OK) {
    props.setProperty("HIGHWAY_TOKEN", r2.getResponseText().trim());
  }
}

/**
 * Ensures =HW_GET / =HW_ROW / =HW_NEXT_FUNDING_UTC / =HW_FUNDING_APR
 * (explicitly NOT =HW_CATALOG) includes $Z$1 as its refreshTick arg.
 */
function hwAttachTickArg_(formula) {
  if (/\$?Z\$?1\s*\)\s*$/i.test(formula)) return formula;
  const m = formula.match(/^(=HW_(GET|ROW|NEXT_FUNDING_UTC|FUNDING_APR)\()([\s\S]*)\)\s*$/i);
  if (!m) return formula;
  const prefix = m[1];
  const fnName = m[2].toUpperCase();
  const args = m[3].trim();
  let commas = 0, inQ = false;
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '"') inQ = !inQ;
    else if (!inQ && args[i] === ',') commas++;
  }
  const needsTwoBase = (fnName === "GET" || fnName === "ROW");
  if (needsTwoBase && commas >= 2) return formula;
  if (!needsTwoBase && commas >= 1) return formula;
  return prefix + args + ", $Z$1)";
}

/**
 * Extracts quoted or cell-referenced instrument paths from live quote formulas
 * on the active sheet (skips HW_CATALOG and HW_CONTRIB).
 */
function hwExtractSheetPaths_(sheet, formulas) {
  const paths = [];
  const hwLiveRegex = /^=HW_(GET|ROW|NEXT_FUNDING_UTC|FUNDING_APR)\(\s*([^,)]+)/i;
  for (let r = 0; r < formulas.length; r++) {
    for (let c = 0; c < formulas[r].length; c++) {
      const f = formulas[r][c];
      if (!f) continue;
      const m = f.match(hwLiveRegex);
      if (!m) continue;
      const firstArg = m[2].trim();
      if (firstArg.startsWith('"') && firstArg.endsWith('"')) {
        paths.push(firstArg.slice(1, -1).trim().toUpperCase());
      } else {
        try {
          const val = String(sheet.getRange(firstArg).getValue() || "").trim().toUpperCase();
          if (val) paths.push(val);
        } catch (e) {}
      }
    }
  }
  return paths;
}

/**
 * Refreshes ONLY the instruments referenced by live quote formulas on the
 * target sheet (never refreshes HW_CATALOG), using ONE atomic snapshot so
 * BID and OFFER stay consistent.
 */
function hwRefreshNow(targetSheetName) {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const props = PropertiesService.getScriptProperties();
  const sheetName = targetSheetName || props.getProperty("TARGET_SHEET_NAME");
  const sheet = (sheetName && ss.getSheetByName(sheetName)) || ss.getActiveSheet();

  const range = sheet.getDataRange();
  const formulas = range.getFormulas();
  const paths = hwExtractSheetPaths_(sheet, formulas);

  // Fetch ONE atomic snapshot scoped strictly to the sheet's paths
  const snap = hwFetchScopedSnapshot_(paths);

  // One-time non-destructive wire of $Z$1 on live quote formulas (not HW_CATALOG)
  const hwLiveRegex = /^=HW_(GET|ROW|NEXT_FUNDING_UTC|FUNDING_APR)\(/i;
  for (let r = 0; r < formulas.length; r++) {
    for (let c = 0; c < formulas[r].length; c++) {
      const f = formulas[r][c];
      if (f && hwLiveRegex.test(f)) {
        const upgraded = hwAttachTickArg_(f);
        if (upgraded !== f) {
          sheet.getRange(r + 1, c + 1).setFormula(upgraded);
        }
      }
    }
  }

  // Single-cell tick update triggers recalculation from DocumentCache
  sheet.getRange("Z1").setValue(snap.fetched_at);

  return {
    fetched_at: snap.fetched_at,
    connected: snap.connected,
    count: snap.count,
  };
}

function hwStartAutoRefresh() {
  const activeName = SpreadsheetApp.getActiveSpreadsheet().getActiveSheet().getName();
  PropertiesService.getScriptProperties().setProperty("TARGET_SHEET_NAME", activeName);
  hwStopAutoRefresh();
  ScriptApp.newTrigger("hwRefreshNow").timeBased().everyMinutes(1).create();
  hwRefreshNow(activeName);
  SpreadsheetApp.getUi().alert("Background auto-refresh enabled for '" + activeName + "' (every 1 min).");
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
 * Native Google Workspace / Material 3 Light Sidebar (15s default).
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
    '.note{font-size:11px;color:#5f6368;line-height:1.4;margin-top:12px;border-top:1px solid #e8eaed;padding-top:10px;}' +
    '</style></head><body>' +
    '<div class="header"><div class="title">Highway Live Feed</div><span id="badge" class="badge"><span class="dot"></span><span id="btxt">Connecting</span></span></div>' +
    '<div class="card">' +
    '<div class="row"><span class="lbl">Active tab</span><span class="val">' + safeName + '</span></div>' +
    '<div class="row"><span class="lbl">Tracked instruments</span><span id="cnt" class="val">—</span></div>' +
    '<div class="row"><span class="lbl">Snapshot UTC</span><span id="ts" class="val">—</span></div>' +
    '</div>' +
    '<label for="sec">Auto-refresh interval</label>' +
    '<select id="sec"><option value="15" selected>Every 15 seconds</option><option value="30">Every 30 seconds</option><option value="60">Every 60 seconds</option></select>' +
    '<div class="actions">' +
    '<button id="toggle" class="btn-primary" onclick="toggleRun()">Pause</button>' +
    '<button class="btn-secondary" onclick="tickOnce()">Refresh now</button>' +
    '</div>' +
    '<div class="note">Fetches one atomic snapshot for only the instruments referenced on this tab (never refreshes <code>=HW_CATALOG</code>), keeping Bid and Offer consistent.</div>' +
    '<script>' +
    'let running=true, busy=false, timer=null;' +
    'function setBadge(ok, txt){ const b=document.getElementById("badge"); b.className=ok?"badge":"badge err"; document.getElementById("btxt").textContent=txt; }' +
    'function tickOnce(){ if(busy) return; busy=true; ' +
    'google.script.run.withSuccessHandler(function(r){ busy=false; setBadge(r.connected, r.connected?"Live":"Reconnecting"); document.getElementById("cnt").textContent=r.count; document.getElementById("ts").textContent=r.fetched_at.slice(11,19)+"Z"; })' +
    '.withFailureHandler(function(err){ busy=false; setBadge(false,"Error"); document.getElementById("ts").textContent=err.message; })' +
    '.hwRefreshNow(' + JSON.stringify(activeName) + '); }' +
    'function schedule(){ if(timer) clearInterval(timer); const s=Number(document.getElementById("sec").value)||15; timer=setInterval(function(){ if(running) tickOnce(); }, s*1000); }' +
    'function toggleRun(){ running=!running; document.getElementById("toggle").textContent=running?"Pause":"Resume"; setBadge(running, running?"Live":"Paused"); }' +
    'document.getElementById("sec").addEventListener("change", schedule);' +
    'tickOnce(); schedule();' +
    '</script></body></html>'
  ).setTitle("MAVR Highway");
  SpreadsheetApp.getUi().showSidebar(html);
}

function hwReadField_(it, cleanKey) {
  if (!it) return "";
  const f = it.fields || {};
  switch (cleanKey) {
    case "AS_OF_UTC":
    case "AS_OF":
      return it.as_of !== undefined ? it.as_of : "";
    case "NEXT_FUNDING_TS_UTC":
    case "NEXT_FUNDING_TS":
      return f.NEXT_FUNDING_TS !== undefined ? f.NEXT_FUNDING_TS : "";
    case "FUNDING":
      return f.FUNDING_RATE !== undefined ? f.FUNDING_RATE : "";
    case "VENUE":
      return it.venue !== undefined ? it.venue : "";
    case "BOARD":
      return it.board !== undefined ? it.board : "";
    case "STALE":
      return it.stale !== undefined ? it.stale : "";
    case "DECIMALS":
      return it.decimals !== undefined ? it.decimals : "";
    default:
      return f[cleanKey] !== undefined ? f[cleanKey] : "";
  }
}

/**
 * Fetch a single scaled live field from the shared atomic Highway snapshot.
 * @param {string} path Instrument path, e.g. "BYBIT.LINEAR.BTCUSDT"
 * @param {string} key  Field name, e.g. "BID", "OFFER", "LAST", "FUNDING_RATE", "NEXT_FUNDING_TS", "AS_OF_UTC"
 * @param {any}    refreshTick Optional cache-buster cell ($Z$1, auto-wired on refresh)
 * @customfunction
 */
function HW_GET(path, key, refreshTick) {
  const cleanPath = String(path || "").trim().toUpperCase();
  const cleanKey = String(key || "").trim().toUpperCase();
  if (!cleanPath || !cleanKey) return "";
  const it = hwGetCachedInstrument_(cleanPath);
  return hwReadField_(it, cleanKey);
}

/**
 * Fetch multiple fields of one instrument atomically into a horizontal row.
 * Example: =HW_ROW("BYBIT.LINEAR.BTCUSDT", "BID,OFFER,LAST,FUNDING_RATE,NEXT_FUNDING_TS,AS_OF_UTC")
 * @param {string} path Instrument path
 * @param {string} keys Comma-separated field names
 * @param {any}    refreshTick Optional cache-buster cell ($Z$1)
 * @customfunction
 */
function HW_ROW(path, keys, refreshTick) {
  const cleanPath = String(path || "").trim().toUpperCase();
  const keyList = String(keys || "BID,OFFER,LAST").split(",").map(function (k) {
    return k.trim().toUpperCase();
  });
  const it = hwGetCachedInstrument_(cleanPath);
  return [keyList.map(function (k) { return hwReadField_(it, k); })];
}

/**
 * Return the next perpetual funding period timestamp in ISO-8601 UTC.
 * @param {string} path Instrument path, e.g. "OKX.SWAP.BTC-USDT-SWAP"
 * @param {any}    refreshTick Optional cache-buster cell ($Z$1)
 * @customfunction
 */
function HW_NEXT_FUNDING_UTC(path, refreshTick) {
  return HW_GET(path, "NEXT_FUNDING_TS", refreshTick);
}

/**
 * Return approximate annualized funding rate (assuming 8h interval = 3x/day).
 * @param {string} path Instrument path, e.g. "BYBIT.LINEAR.BTCUSDT"
 * @param {any}    refreshTick Optional cache-buster cell ($Z$1)
 * @customfunction
 */
function HW_FUNDING_APR(path, refreshTick) {
  const perInterval = Number(HW_GET(path, "FUNDING_RATE", refreshTick));
  if (!isFinite(perInterval)) return "";
  return perInterval * 3 * 365;
}

/**
 * On-demand catalog browser (never auto-refreshed by the timer).
 * @param {string} pattern Optional wildcard filter, e.g. "BYBIT.*" or "*"
 * @customfunction
 */
function HW_CATALOG(pattern) {
  const pat = pattern || "*";
  const d = hwFetchJson_("/v1/catalog?pattern=" + encodeURIComponent(pat), "get");
  const rows = [["PATH", "VENUE", "BOARD", "BID", "OFFER", "LAST", "FUNDING_RATE", "NEXT_FUNDING_TS_UTC", "AS_OF_UTC"]];
  (d.instruments || []).forEach(function (it) {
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
