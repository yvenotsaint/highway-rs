/**
 * MAVR Highway — Google Sheets Adapter (Apps Script)
 *
 * Setup:
 *   1. Open Google Sheets -> Extensions -> Apps Script -> paste this file -> Save.
 *   2. Reload your Google Sheet.
 *   3. Click Highway -> Configure Gateway URL / Token:
 *        URL:   https://highway.mavr.finance
 *        Token: <from `ssh FORGE-D8 cat /etc/highway/api.token`>
 *   4. Use formulas in any cell:
 *        =HW_GET("BYBIT.LINEAR.BTCUSDT", "BID")
 *        =HW_GET("BYBIT.LINEAR.BTCUSDT", "FUNDING_RATE")
 *        =HW_NEXT_FUNDING_UTC("BYBIT.LINEAR.BTCUSDT")
 *        =HW_FUNDING_APR("BYBIT.LINEAR.BTCUSDT")
 *        =HW_CATALOG("BYBIT.*")
 *        =HW_CONTRIB("CONTRIB.TREASURY.RUB_ON", 13.75)
 *   5. For live ticking every 5 seconds inside Google Sheets:
 *        Click Highway -> Open Live Auto-Updater Sidebar (5s)
 */

const DEFAULT_HIGHWAY_URL = "https://highway.mavr.finance";
const DEFAULT_HIGHWAY_TOKEN = "";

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
    // Bust Google UrlFetchApp HTTP caching on every request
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

function onOpen() {
  SpreadsheetApp.getUi()
    .createMenu("Highway")
    .addItem("Open Live Auto-Updater Sidebar (5s)", "hwOpenLiveSidebar")
    .addItem("Refresh All Formulas Now", "hwRefreshNow")
    .addItem("Sync Live Table to Highway_Live Tab", "hwSyncLiveTab")
    .addSeparator()
    .addItem("Start Background Auto-Refresh (every 1 min)", "hwStartAutoRefresh")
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
}

/**
 * Forces Google Sheets to recalculate ALL `=HW_GET`, `=HW_CATALOG`,
 * `=HW_NEXT_FUNDING_UTC`, and `=HW_FUNDING_APR` formulas across the target sheet
 * (even if they don't reference $Z$1), and refreshes `Highway_Live` if present.
 */
function hwRefreshNow(targetSheetName) {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const props = PropertiesService.getScriptProperties();
  const sheetName = targetSheetName || props.getProperty("TARGET_SHEET_NAME");
  const sheet = (sheetName && ss.getSheetByName(sheetName)) || ss.getActiveSheet();

  // 1. Force recalculation of all read-only =HW_* formulas on the target sheet
  const range = sheet.getDataRange();
  const formulas = range.getFormulas();
  let hasHwFormula = false;
  const parked = formulas.map(function (row) {
    return row.map(function (f) {
      if (f && /^=HW_(GET|CATALOG|NEXT_FUNDING_UTC|FUNDING_APR)\(/i.test(f)) {
        hasHwFormula = true;
        return f.replace(/^=/, "§");
      }
      return null;
    });
  });

  if (hasHwFormula) {
    for (let r = 0; r < formulas.length; r++) {
      for (let c = 0; c < formulas[r].length; c++) {
        if (parked[r][c] !== null) {
          sheet.getRange(r + 1, c + 1).setValue(parked[r][c]);
        }
      }
    }
    SpreadsheetApp.flush();
    for (let r = 0; r < formulas.length; r++) {
      for (let c = 0; c < formulas[r].length; c++) {
        if (parked[r][c] !== null) {
          sheet.getRange(r + 1, c + 1).setFormula(formulas[r][c]);
        }
      }
    }
  }

  // 2. Also update Z1 timestamp & Highway_Live tab if it exists
  const ts = new Date().toISOString();
  sheet.getRange("Z1").setValue(ts);
  const liveTab = ss.getSheetByName("Highway_Live");
  if (liveTab) {
    const rows = HW_CATALOG("*");
    liveTab.getRange(1, 1, rows.length, rows[0].length).setValues(rows);
    liveTab.getRange("Z1").setValue(ts);
  }
  return ts;
}

/**
 * Creates/updates a dedicated `Highway_Live` tab with all live quotes (no #LOADING flicker).
 */
function hwSyncLiveTab() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  let sheet = ss.getSheetByName("Highway_Live");
  if (!sheet) {
    sheet = ss.insertSheet("Highway_Live");
  }
  const rows = HW_CATALOG("*");
  sheet.getRange(1, 1, rows.length, rows[0].length).setValues(rows);
  sheet.getRange("Z1").setValue(new Date().toISOString());
  ss.setActiveSheet(sheet);
}

function hwStartAutoRefresh() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const activeName = ss.getActiveSheet().getName();
  PropertiesService.getScriptProperties().setProperty("TARGET_SHEET_NAME", activeName);
  hwStopAutoRefresh();
  ScriptApp.newTrigger("hwRefreshNow").timeBased().everyMinutes(1).create();
  hwRefreshNow(activeName);
  SpreadsheetApp.getUi().alert(
    "Background auto-refresh started for tab '" + activeName + "' (every 1 min).\n" +
    "For 5-second live updates, click Highway -> Open Live Auto-Updater Sidebar (5s)."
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
 * Opens an in-Sheet Live Auto-Updater Sidebar that refreshes your active sheet
 * every 5 seconds while open (bypassing Google's 1-minute trigger floor).
 */
function hwOpenLiveSidebar() {
  const activeName = SpreadsheetApp.getActiveSpreadsheet().getActiveSheet().getName();
  PropertiesService.getScriptProperties().setProperty("TARGET_SHEET_NAME", activeName);
  const html = HtmlService.createHtmlOutput(
    '<!doctype html><html><body style="font:12px/1.5 ui-monospace,monospace;background:#0b0f14;color:#e5e7eb;padding:12px;">' +
    '<div style="color:#f59e0b;font-weight:bold;margin-bottom:8px;">MAVR HIGHWAY LIVE UPDATER</div>' +
    '<div style="margin-bottom:8px;">Target tab: <strong>' + activeName + '</strong></div>' +
    '<div style="margin-bottom:8px;">Interval (sec): <input id="sec" type="number" value="5" min="3" max="60" style="width:55px;background:#1f2937;color:#fff;border:1px solid #374151;padding:2px 4px;"/></div>' +
    '<div style="display:flex;gap:6px;margin-bottom:10px;">' +
    '<button id="toggle" onclick="toggleRun()" style="background:#d97706;color:#fff;border:none;padding:5px 10px;cursor:pointer;">Pause</button>' +
    '<button onclick="tickOnce()" style="background:#1f2937;color:#fff;border:1px solid #374151;padding:5px 10px;cursor:pointer;">Refresh Now</button>' +
    '</div>' +
    '<div id="st" style="color:#9ca3af;">Starting...</div>' +
    '<script>' +
    'let running=true, busy=false, timer=null;' +
    'function tickOnce(){ if(busy) return; busy=true; document.getElementById("st").textContent="Refreshing..."; ' +
    'google.script.run.withSuccessHandler(function(ts){ busy=false; document.getElementById("st").textContent="Updated UTC: "+ts; })' +
    '.withFailureHandler(function(err){ busy=false; document.getElementById("st").textContent="Error: "+err.message; })' +
    '.hwRefreshNow(' + JSON.stringify(activeName) + '); }' +
    'function schedule(){ if(timer) clearInterval(timer); const s=Math.max(3, Number(document.getElementById("sec").value)||5); timer=setInterval(function(){ if(running) tickOnce(); }, s*1000); }' +
    'function toggleRun(){ running=!running; document.getElementById("toggle").textContent=running?"Pause":"Resume"; }' +
    'document.getElementById("sec").addEventListener("change", schedule);' +
    'tickOnce(); schedule();' +
    '</script></body></html>'
  ).setTitle("Highway Live Updater");
  SpreadsheetApp.getUi().showSidebar(html);
}

/**
 * Fetch a single scaled live field from Highway LVC.
 * @param {string} path Instrument path, e.g. "BYBIT.LINEAR.BTCUSDT"
 * @param {string} key  Field name, e.g. "BID", "OFFER", "LAST", "FUNDING_RATE", "NEXT_FUNDING_TS"
 * @param {any}    refreshTick Optional cache-buster cell (e.g. $Z$1)
 * @customfunction
 */
function HW_GET(path, key, refreshTick) {
  if (!path || !key) return "";
  const q = "/v1/lvc?path=" + encodeURIComponent(path) + "&key=" + encodeURIComponent(key);
  const d = hwFetchJson_(q, "get");
  return d.value;
}

/**
 * Return the next perpetual funding period timestamp in ISO-8601 UTC.
 * @param {string} path Instrument path, e.g. "OKX.SWAP.BTC-USDT-SWAP"
 * @param {any}    refreshTick Optional cache-buster cell (e.g. $Z$1)
 * @customfunction
 */
function HW_NEXT_FUNDING_UTC(path, refreshTick) {
  return HW_GET(path, "NEXT_FUNDING_TS", refreshTick);
}

/**
 * Return approximate annualized funding rate (assuming 8h interval = 3x/day).
 * @param {string} path Instrument path, e.g. "BYBIT.LINEAR.BTCUSDT"
 * @param {any}    refreshTick Optional cache-buster cell (e.g. $Z$1)
 * @customfunction
 */
function HW_FUNDING_APR(path, refreshTick) {
  const perInterval = Number(HW_GET(path, "FUNDING_RATE", refreshTick));
  if (!isFinite(perInterval)) return "";
  return perInterval * 3 * 365;
}

/**
 * List available Highway instruments and key live quotes matching a pattern.
 * @param {string} pattern Optional wildcard filter, e.g. "BYBIT.*" or "*"
 * @param {any}    refreshTick Optional cache-buster cell (e.g. $Z$1)
 * @customfunction
 */
function HW_CATALOG(pattern, refreshTick) {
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
