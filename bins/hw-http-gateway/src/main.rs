#![forbid(unsafe_code)]

//! `hw-http-gateway` — HTTP/JSON LVC, Catalog, Contrib proxy, and Built-in Live
//! Explorer UI for MAVR Highway (`hw-core`).
//!
//! Powers:
//!   - Google Sheets (`HighwaySheets.gs`: `=HW_GET`, `=HW_CATALOG`, `=HW_NEXT_FUNDING_UTC`, manual contrib)
//!   - Windows Desktop / Excel Context Explorer (`HighwayExplorer`)
//!   - `internal-funding-engine` (`HIGHWAY_RATE_URL` -> `GET /v1/lvc?path=...&key=...`)
//!   - Any browser (`GET /` serves the live Highway Explorer UI)

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use clap::Parser;
use hw_proto::{decode_server_msg, encode_login, encode_subscribe_classes, ProtoError, ServerMsg};
use hw_types::keys::{
    all_keys_mask, key_def, lookup_key, ValueType, KEY_ASK_IV, KEY_BID_IV, KEY_CONTRIB_VALUE,
    KEY_DECIMALS, KEY_DELTA, KEY_FUNDING_RATE, KEY_GAMMA, KEY_MARK_IV, KEY_NEXT_FUNDING_TS,
    KEY_THETA, KEY_VEGA, KEY_YIELD,
};
use hw_types::{flags, stream_class, KeyId};
use serde_json::{json, Value};

#[derive(Parser, Debug)]
#[command(name = "hw-http-gateway", about = "HTTP/JSON LVC, Catalog & Explorer gateway for hw-core")]
struct Cli {
    #[arg(long, default_value = "127.0.0.1:7400")]
    hw_addr: String,
    #[arg(long, default_value = "dev")]
    hw_token: String,
    #[arg(long, default_value = "0.0.0.0:7490")]
    http_bind: String,
    /// Optional contrib adapter TCP address for POST /v1/contrib proxy.
    #[arg(long, default_value = "127.0.0.1:7480")]
    contrib_addr: String,
    /// Optional bearer token required on HTTP requests (empty = open).
    #[arg(long, default_value = "")]
    api_token: String,
}

#[derive(Debug, Default, Clone)]
struct InstEntry {
    path: String,
    seq: u64,
    flags: u8,
    updated_ms: u64,
    values: BTreeMap<KeyId, i64>,
}

#[derive(Debug, Default)]
struct LvcCache {
    connected: bool,
    by_id: BTreeMap<u32, InstEntry>,
    path_to_id: BTreeMap<String, u32>,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Format Unix epoch seconds into RFC-3339 / ISO-8601 UTC (`YYYY-MM-DDTHH:MM:SSZ`)
/// using Howard Hinnant's civil-from-days algorithm (zero external chrono dep).
fn format_utc_secs(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let hh = rem / 3600;
    let mm = (rem % 3600) / 60;
    let ss = rem % 60;

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}Z")
}

fn format_utc_ms(ms: u64) -> String {
    format_utc_secs((ms / 1000) as i64)
}

fn scale_value(key_id: KeyId, raw: i64, decimals: u8) -> Value {
    match key_id {
        KEY_FUNDING_RATE | KEY_DELTA | KEY_GAMMA | KEY_VEGA | KEY_THETA | KEY_MARK_IV
        | KEY_BID_IV | KEY_ASK_IV => json!((raw as f64) / 1e8),
        KEY_CONTRIB_VALUE | KEY_YIELD => json!((raw as f64) / 1e4),
        KEY_NEXT_FUNDING_TS => {
            if raw > 0 {
                json!(format_utc_secs(raw / 1_000_000_000))
            } else {
                Value::Null
            }
        }
        _ => match key_def(key_id).map(|d| d.value_type) {
            Some(ValueType::Px) => {
                let factor = 10f64.powi(i32::from(decimals));
                json!((raw as f64) / factor)
            }
            Some(ValueType::Amt) => json!((raw as f64) / 100.0),
            Some(ValueType::Rate) => json!((raw as f64) / 1e4),
            _ => json!(raw),
        },
    }
}

fn wildcard_match(pattern: &str, text: &str) -> bool {
    let p = pattern.trim();
    if p.is_empty() || p == "*" {
        return true;
    }
    let p_up = p.to_ascii_uppercase();
    let t_up = text.to_ascii_uppercase();
    for part in p_up.split(',') {
        let pat = part.trim();
        if pat.is_empty() || pat == "*" {
            return true;
        }
        if let Some(prefix) = pat.strip_suffix('*') {
            if t_up.starts_with(prefix) {
                return true;
            }
        } else if t_up == pat || t_up.contains(pat) {
            return true;
        }
    }
    false
}

fn run_hw_subscriber(addr: String, token: String, cache: Arc<RwLock<LvcCache>>) {
    loop {
        match TcpStream::connect(&addr) {
            Ok(mut stream) => {
                let _ = stream.set_nodelay(true);
                let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
                let mut out = Vec::with_capacity(256);
                encode_login(&mut out, &token, "hw-http-gateway");
                encode_subscribe_classes(
                    &mut out,
                    1,
                    100,
                    all_keys_mask(),
                    stream_class::CLASS_KV,
                    "*",
                );
                if stream.write_all(&out).is_err() {
                    thread::sleep(Duration::from_secs(2));
                    continue;
                }
                if let Ok(mut g) = cache.write() {
                    g.connected = true;
                }
                let mut in_buf = Vec::with_capacity(16 * 1024);
                let mut tmp = [0u8; 8192];
                loop {
                    match stream.read(&mut tmp) {
                        Ok(0) => break,
                        Ok(n) => {
                            in_buf.extend_from_slice(&tmp[..n]);
                            loop {
                                match decode_server_msg(&in_buf) {
                                    Ok((consumed, msg)) => {
                                        in_buf.drain(..consumed);
                                        if let Ok(mut g) = cache.write() {
                                            apply_msg(&mut g, msg);
                                        }
                                    }
                                    Err(ProtoError::Incomplete) => break,
                                    Err(_) => {
                                        in_buf.clear();
                                        break;
                                    }
                                }
                            }
                        }
                        Err(e)
                            if e.kind() == std::io::ErrorKind::WouldBlock
                                || e.kind() == std::io::ErrorKind::TimedOut =>
                        {
                            continue;
                        }
                        Err(_) => break,
                    }
                }
            }
            Err(e) => {
                eprintln!("[hw-http-gateway] connect {addr} failed: {e}");
            }
        }
        if let Ok(mut g) = cache.write() {
            g.connected = false;
        }
        thread::sleep(Duration::from_secs(2));
    }
}

fn apply_msg(cache: &mut LvcCache, msg: ServerMsg) {
    match msg {
        ServerMsg::PathInfo { inst, path } => {
            let up = path.to_ascii_uppercase();
            cache.path_to_id.insert(up.clone(), inst);
            let entry = cache.by_id.entry(inst).or_default();
            entry.path = up;
        }
        ServerMsg::KvBatch {
            inst,
            seq,
            flags: fl,
            pairs,
        } => {
            let ts = now_ms();
            let entry = cache.by_id.entry(inst).or_default();
            entry.seq = seq;
            entry.flags = fl;
            entry.updated_ms = ts;
            for (k, v) in pairs {
                entry.values.insert(k, v);
            }
        }
        _ => {}
    }
}

fn url_decode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v as char);
                i += 3;
                continue;
            }
        } else if bytes[i] == b'+' {
            out.push(' ');
            i += 1;
            continue;
        }
        out.push(bytes[i] as char);
        i += 1;
    }
    out
}

fn parse_query(qs: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for pair in qs.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            map.insert(url_decode(k), url_decode(v));
        }
    }
    map
}

fn proxy_contrib(contrib_addr: &str, body: &str) -> (&'static str, String) {
    let Ok(mut stream) = TcpStream::connect(contrib_addr) else {
        return (
            "502 Bad Gateway",
            r#"{"error":"hw-adapter-contrib unreachable"}"#.into(),
        );
    };
    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
    let req = format!(
        "POST /v1/contrib HTTP/1.1\r\nHost: {contrib_addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    if stream.write_all(req.as_bytes()).is_err() {
        return ("502 Bad Gateway", r#"{"error":"contrib write failed"}"#.into());
    }
    let mut resp = String::new();
    let _ = stream.read_to_string(&mut resp);
    let resp_body = resp.split("\r\n\r\n").nth(1).unwrap_or("{}").to_string();
    if resp.starts_with("HTTP/1.1 200") {
        ("200 OK", resp_body)
    } else {
        ("400 Bad Request", resp_body)
    }
}

fn handle_http(
    req: &str,
    cache: &Arc<RwLock<LvcCache>>,
    contrib_addr: &str,
    api_token: &str,
) -> (&'static str, &'static str, String) {
    let first_line = req.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("/");
    let (path, qs) = target.split_once('?').unwrap_or((target, ""));

    if method == "OPTIONS" {
        return ("204 No Content", "text/plain", String::new());
    }

    if !api_token.is_empty() && path != "/health" && path != "/" {
        let auth_ok = req.lines().any(|l| {
            let low = l.to_ascii_lowercase();
            low.starts_with("authorization:") && l.contains(api_token)
        }) || parse_query(qs).get("token").map(|t| t == api_token).unwrap_or(false);
        if !auth_ok {
            return (
                "401 Unauthorized",
                "application/json",
                r#"{"error":"unauthorized"}"#.into(),
            );
        }
    }

    match (method, path) {
        ("GET", "/") => ("200 OK", "text/html; charset=utf-8", EXPLORER_HTML.into()),
        ("GET", "/health") => {
            let g = cache.read().unwrap();
            let body = json!({
                "status": if g.connected { "ok" } else { "reconnecting" },
                "connected": g.connected,
                "instruments": g.path_to_id.len(),
            })
            .to_string();
            ("200 OK", "application/json", body)
        }
        ("GET", "/v1/keys") => {
            let mut list = Vec::new();
            for id in 0u16..128 {
                if let Some(d) = key_def(id) {
                    list.push(json!({
                        "id": d.id,
                        "name": d.name,
                        "aliases": d.aliases,
                        "class": format!("{:?}", d.class),
                        "value_type": format!("{:?}", d.value_type),
                    }));
                }
            }
            ("200 OK", "application/json", json!({ "keys": list }).to_string())
        }
        ("GET", "/v1/catalog") => {
            let q = parse_query(qs);
            let pat = q.get("pattern").map(String::as_str).unwrap_or("*");
            let g = cache.read().unwrap();
            let mut sources: BTreeSet<String> = BTreeSet::new();
            let mut instruments = Vec::new();
            for (p, &id) in &g.path_to_id {
                if !wildcard_match(pat, p) {
                    continue;
                }
                let Some(entry) = g.by_id.get(&id) else {
                    continue;
                };
                let mut segs = p.splitn(3, '.');
                let venue = segs.next().unwrap_or("");
                let board = segs.next().unwrap_or("");
                let symbol = segs.next().unwrap_or("");
                sources.insert(format!("{venue}.{board}"));
                let decimals = entry.values.get(&KEY_DECIMALS).copied().unwrap_or(2) as u8;
                let stale = (entry.flags & flags::STALE) != 0;
                let mut fields = serde_json::Map::new();
                for (&kid, &raw) in &entry.values {
                    let kname = key_def(kid)
                        .map(|d| d.name.to_string())
                        .unwrap_or_else(|| format!("K{kid}"));
                    fields.insert(kname, scale_value(kid, raw, decimals));
                }
                instruments.push(json!({
                    "path": p,
                    "venue": venue,
                    "board": board,
                    "symbol": symbol,
                    "decimals": decimals,
                    "seq": entry.seq,
                    "stale": stale,
                    "as_of": format_utc_ms(entry.updated_ms),
                    "fields": fields,
                }));
            }
            let body = json!({
                "connected": g.connected,
                "sources": sources,
                "count": instruments.len(),
                "instruments": instruments,
            })
            .to_string();
            ("200 OK", "application/json", body)
        }
        ("GET", "/v1/lvc") => {
            let q = parse_query(qs);
            let Some(req_path) = q.get("path") else {
                return (
                    "400 Bad Request",
                    "application/json",
                    r#"{"error":"missing path query param"}"#.into(),
                );
            };
            let up = req_path.trim().to_ascii_uppercase();
            let g = cache.read().unwrap();
            let Some(&id) = g.path_to_id.get(&up) else {
                return (
                    "404 Not Found",
                    "application/json",
                    json!({"error": format!("path not found: {up}")}).to_string(),
                );
            };
            let Some(entry) = g.by_id.get(&id) else {
                return ("404 Not Found", "application/json", r#"{"error":"empty"}"#.into());
            };
            let decimals = entry.values.get(&KEY_DECIMALS).copied().unwrap_or(2) as u8;
            let stale = (entry.flags & flags::STALE) != 0;
            let as_of = format_utc_ms(entry.updated_ms);

            if let Some(key_name) = q.get("key") {
                let Some(kid) = lookup_key(key_name) else {
                    return (
                        "400 Bad Request",
                        "application/json",
                        json!({"error": format!("unknown key: {key_name}")}).to_string(),
                    );
                };
                let Some(&raw) = entry.values.get(&kid) else {
                    return (
                        "404 Not Found",
                        "application/json",
                        json!({"error": format!("key {key_name} not populated for {up}")}).to_string(),
                    );
                };
                let body = json!({
                    "path": up,
                    "key": key_name.to_ascii_uppercase(),
                    "value": scale_value(kid, raw, decimals),
                    "raw": raw,
                    "decimals": decimals,
                    "as_of": as_of,
                    "stale": stale,
                })
                .to_string();
                return ("200 OK", "application/json", body);
            }

            let filter_keys: Option<BTreeSet<KeyId>> = q.get("keys").map(|ks| {
                ks.split(',')
                    .filter_map(|k| lookup_key(k.trim()))
                    .collect()
            });
            let mut fields = serde_json::Map::new();
            for (&kid, &raw) in &entry.values {
                if let Some(ref f) = filter_keys {
                    if !f.contains(&kid) {
                        continue;
                    }
                }
                let kname = key_def(kid)
                    .map(|d| d.name.to_string())
                    .unwrap_or_else(|| format!("K{kid}"));
                fields.insert(kname, scale_value(kid, raw, decimals));
            }
            let body = json!({
                "path": up,
                "decimals": decimals,
                "as_of": as_of,
                "stale": stale,
                "fields": fields,
            })
            .to_string();
            ("200 OK", "application/json", body)
        }
        ("POST", "/v1/contrib") => {
            let body = req.split("\r\n\r\n").nth(1).unwrap_or("");
            let (st, resp) = proxy_contrib(contrib_addr, body);
            if st == "200 OK" {
                if let Ok(rec) = serde_json::from_str::<Value>(&resp) {
                    if let (Some(p), Some(pairs)) = (
                        rec.get("path").and_then(|v| v.as_str()),
                        rec.get("pairs").and_then(|v| v.as_array()),
                    ) {
                        let up = p.trim().to_ascii_uppercase();
                        if let Ok(mut g) = cache.write() {
                            let id = if let Some(&existing) = g.path_to_id.get(&up) {
                                existing
                            } else {
                                let next = g.by_id.keys().next_back().copied().unwrap_or(100_000) + 1;
                                let id = next.max(100_000);
                                g.path_to_id.insert(up.clone(), id);
                                id
                            };
                            let entry = g.by_id.entry(id).or_default();
                            entry.path = up;
                            entry.updated_ms = now_ms();
                            entry.flags = 0;
                            for pair in pairs {
                                if let Some(arr) = pair.as_array() {
                                    if let (Some(k), Some(v)) = (
                                        arr.first().and_then(|x| x.as_u64()),
                                        arr.get(1).and_then(|x| x.as_i64()),
                                    ) {
                                        entry.values.insert(k as KeyId, v);
                                    }
                                }
                            }
                        }
                    }
                }
            }
            (st, "application/json", resp)
        }
        _ => ("404 Not Found", "application/json", r#"{"error":"not found"}"#.into()),
    }
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let cache = Arc::new(RwLock::new(LvcCache::default()));
    let sub_cache = Arc::clone(&cache);
    let hw_addr = cli.hw_addr.clone();
    let hw_token = cli.hw_token.clone();
    thread::spawn(move || run_hw_subscriber(hw_addr, hw_token, sub_cache));

    let listener =
        TcpListener::bind(&cli.http_bind).with_context(|| format!("bind HTTP {}", cli.http_bind))?;
    eprintln!(
        "[hw-http-gateway] listening on http://{} (hw-core={})",
        cli.http_bind, cli.hw_addr
    );
    for stream in listener.incoming().flatten() {
        let cache = Arc::clone(&cache);
        let contrib_addr = cli.contrib_addr.clone();
        let api_token = cli.api_token.clone();
        thread::spawn(move || {
            let mut s = stream;
            let _ = s.set_read_timeout(Some(Duration::from_secs(3)));
            let mut buf = [0u8; 32 * 1024];
            if let Ok(n) = s.read(&mut buf) {
                let req = String::from_utf8_lossy(&buf[..n]);
                let (status, ctype, body) = handle_http(&req, &cache, &contrib_addr, &api_token);
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Methods: GET, POST, OPTIONS\r\nAccess-Control-Allow-Headers: Authorization, Content-Type\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(resp.as_bytes());
            }
        });
    }
    Ok(())
}

const EXPLORER_HTML: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<title>MAVR Highway Explorer</title>
<style>
  body { margin:0; font:12px/1.4 ui-monospace, SFMono-Regular, Menlo, monospace; background:#0b0f14; color:#e5e7eb; display:flex; flex-direction:column; height:100vh; }
  header { padding:8px 14px; background:#111827; border-bottom:1px solid #1f2937; display:flex; gap:12px; align-items:center; justify-content:space-between; }
  main { flex:1; display:grid; grid-template-columns:280px 1fr; min-height:0; }
  aside { border-right:1px solid #1f2937; overflow:auto; padding:8px; }
  section { overflow:auto; padding:12px; }
  input, button { background:#1f2937; color:#f9fafb; border:1px solid #374151; padding:4px 8px; font:inherit; }
  button { cursor:pointer; }
  button:hover { border-color:#f59e0b; color:#fbbf24; }
  .item { padding:5px 8px; cursor:pointer; border-bottom:1px solid #1f2937; }
  .item:hover, .item.sel { background:#1e293b; color:#fbbf24; }
  table { width:100%; border-collapse:collapse; margin-top:8px; }
  th, td { text-align:left; padding:5px 8px; border-bottom:1px solid #1f2937; }
  th { color:#9ca3af; font-size:11px; text-transform:uppercase; }
  .pill { display:inline-block; padding:1px 6px; border:1px solid #374151; margin-right:4px; font-size:11px; }
</style>
</head>
<body>
<header>
  <div><strong style="color:#f59e0b">MAVR HIGHWAY EXPLORER</strong> <span id="status" class="pill">connecting...</span></div>
  <div><input id="q" placeholder="Filter (BYBIT, OKX, BTC, CONTRIB)..." style="width:260px" /></div>
</header>
<main>
  <aside id="list"></aside>
  <section id="detail"><div style="color:#9ca3af">Select an instrument on the left to inspect live scaled fields and copy Excel / Google Sheets formulas.</div></section>
</main>
<script>
let catalog = [], selected = null;
async function refresh() {
  const r = await fetch('/v1/catalog');
  const d = await r.json();
  document.getElementById('status').textContent = (d.connected ? 'LIVE' : 'RECONNECTING') + ' · ' + d.count + ' instruments';
  catalog = d.instruments || [];
  renderList();
  if (selected) renderDetail(catalog.find(x => x.path === selected));
}
function renderList() {
  const f = document.getElementById('q').value.trim().toUpperCase();
  const el = document.getElementById('list');
  el.innerHTML = '';
  for (const it of catalog) {
    if (f && !it.path.includes(f)) continue;
    const div = document.createElement('div');
    div.className = 'item' + (it.path === selected ? ' sel' : '');
    div.textContent = it.path;
    div.onclick = () => { selected = it.path; renderList(); renderDetail(it); };
    el.appendChild(div);
  }
}
function copyText(t) { navigator.clipboard.writeText(t); }
function renderDetail(it) {
  if (!it) return;
  const rows = Object.entries(it.fields).map(([k, v]) => {
    const excelF = `=hwGet("${it.path}", "${k}")`;
    const gsF = `=HW_GET("${it.path}", "${k}")`;
    return `<tr><td><strong>${k}</strong></td><td>${v}</td><td><button onclick='copyText(${JSON.stringify(excelF)})'>Copy Excel</button> <button onclick='copyText(${JSON.stringify(gsF)})'>Copy GSheets</button></td></tr>`;
  }).join('');
  document.getElementById('detail').innerHTML = `
    <h3 style="margin:0 0 6px;color:#fbbf24">${it.path}</h3>
    <div style="color:#9ca3af;margin-bottom:8px">Venue: ${it.venue} · Board: ${it.board} · Decimals: ${it.decimals} · As Of UTC: ${it.as_of} · Stale: ${it.stale}</div>
    <table><thead><tr><th>Field</th><th>Scaled Value</th><th>Formulas</th></tr></thead><tbody>${rows}</tbody></table>`;
}
document.getElementById('q').addEventListener('input', renderList);
refresh();
setInterval(refresh, 1500);
</script>
</body>
</html>
"#;
