/**
 * MAVR Highway — Google Sheets Adapter (Apps Script)
 *
 * Setup:
 *   1. Open Google Sheets -> Extensions -> Apps Script -> paste this file.
 *   2. Set HIGHWAY_URL (your HTTPS hw-http-gateway URL) and HIGHWAY_TOKEN below
 *      (or via Script Properties: HIGHWAY_URL, HIGHWAY_TOKEN).
 *   3. Reload the Sheet -> use the "Highway" menu or formulas:
 *        =HW_GET("BYBIT.LINEAR.BTCUSDT", "BID")
 *        =HW_GET("BYBIT.LINEAR.BTCUSDT", "FUNDING_RATE")
 *        =HW_NEXT_FUNDING_UTC("BYBIT.LINEAR.BTCUSDT")
 *        =HW_FUNDING_APR("BYBIT.LINEAR.BTCUSDT")
 *        =HW_CATALOG("BYBIT.*")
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
  const headers = {};
  if (cfg.token) headers["Authorization"] = "Bearer " + cfg.token;
  const opts = {
    method: method || "get",
    headers: headers,
    muteHttpExceptions: true,
  };
  if (payload !== undefined) {
    opts.contentType = "application/json";
    opts.payload = JSON.stringify(payload);
  }
  const resp = UrlFetchApp.fetch(cfg.url + pathAndQuery, opts);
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
    .addItem("Refresh Now", "hwRefreshNow")
    .addItem("Sync Live Catalog to Active Sheet", "hwSyncActiveSheet")
    .addSeparator()
    .addItem("Start Auto-Refresh (every 1 min)", "hwStartAutoRefresh")
    .addItem("Stop Auto-Refresh", "hwStopAutoRefresh")
    .addSeparator()
    .addItem("Configure Gateway URL / Token", "hwPromptConfig")
    .addItem("Push Selected Manual Rates (CONTRIB.*)", "hwPushSelectedContrib")
    .addToUi();
}

/**
 * Forces Google Sheets to recalculate any formula referencing cell Z1,
 * e.g. =HW_CATALOG("*", $Z$1) or =HW_GET("BYBIT.LINEAR.BTCUSDT", "BID", $Z$1).
 */
function hwRefreshNow() {
  const sheet = SpreadsheetApp.getActiveSpreadsheet().getActiveSheet();
  sheet.getRange("Z1").setValue(new Date().toISOString());
}

/**
 * Writes the live catalog directly into A1 of the active sheet (no #LOADING flicker).
 * Also called by the 1-minute auto-refresh trigger.
 */
function hwSyncActiveSheet() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const sheet = ss.getSheetByName("Highway_Live") || ss.getActiveSheet();
  const rows = HW_CATALOG("*");
  sheet.getRange(1, 1, rows.length, rows[0].length).setValues(rows);
  sheet.getRange("Z1").setValue(new Date().toISOString());
}

function hwStartAutoRefresh() {
  hwStopAutoRefresh();
  ScriptApp.newTrigger("hwSyncActiveSheet").timeBased().everyMinutes(1).create();
  hwSyncActiveSheet();
  SpreadsheetApp.getUi().alert("Auto-refresh started (updates every 1 minute).");
}

function hwStopAutoRefresh() {
  ScriptApp.getProjectTriggers().forEach(function (t) {
    if (t.getHandlerFunction() === "hwSyncActiveSheet" || t.getHandlerFunction() === "hwRefreshNow") {
      ScriptApp.deleteTrigger(t);
    }
  });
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
 * Fetch a single scaled live field from Highway LVC.
 * Pass optional `refreshTick` (e.g. $Z$1) to force recalculation on refresh.
 * @param {string} path Instrument path, e.g. "BYBIT.LINEAR.BTCUSDT"
 * @param {string} key  Field name, e.g. "BID", "OFFER", "LAST", "FUNDING_RATE", "NEXT_FUNDING_TS"
 * @param {any}    refreshTick Optional cell reference (e.g. $Z$1) bumped by Highway -> Refresh Now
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
 * @param {any}    refreshTick Optional cell reference (e.g. $Z$1)
 * @customfunction
 */
function HW_NEXT_FUNDING_UTC(path, refreshTick) {
  return HW_GET(path, "NEXT_FUNDING_TS", refreshTick);
}

/**
 * Return approximate annualized funding rate (assuming 8h interval = 3x/day).
 * @param {string} path Instrument path, e.g. "BYBIT.LINEAR.BTCUSDT"
 * @param {any}    refreshTick Optional cell reference (e.g. $Z$1)
 * @customfunction
 */
function HW_FUNDING_APR(path, refreshTick) {
  const perInterval = Number(HW_GET(path, "FUNDING_RATE", refreshTick));
  if (!isFinite(perInterval)) return "";
  return perInterval * 3 * 365;
}

/**
 * List available Highway instruments and key live quotes matching a pattern.
 * Pass optional `refreshTick` (e.g. $Z$1) to force recalculation on refresh.
 * @param {string} pattern Optional wildcard filter, e.g. "BYBIT.*" or "*"
 * @param {any}    refreshTick Optional cell reference (e.g. $Z$1)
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
 * Also triggers automatically whenever a referenced cell (e.g. B2) changes.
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
  // Highway ValueType::Rate uses fixed scale 4 (13.75 -> 137500)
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
 * Example row: | CONTRIB.TREASURY.RUB_ON | 13.75 |
 */
function hwPushSelectedContrib() {
  const range = SpreadsheetApp.getActiveRange();
  const vals = range.getValues();
  let pushed = 0;
  for (let i = 0; i < vals.length; i++) {
    const path = String(vals[i][0] || "").trim().toUpperCase();
    const pct = Number(vals[i][1]);
    if (!path || !isFinite(pct)) continue;
    // Highway ValueType::Rate uses fixed scale 4 (13.75% -> 137500)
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
