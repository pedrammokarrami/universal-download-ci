// petros-download resolver: runs on the aipetros.xyz server, bound to
// 127.0.0.1:8391 behind nginx at /petros-download/api/.
// GET /resolve?url=...  -> runs yt-dlp and answers { url, filename }:
//                          a progressive stream through the /media proxy, or a
//                          /merged job when only separate video and audio exist
//                          (yt-dlp downloads and merges them on the server).
// GET /media?url=...    -> streams that direct URL through this server with
//                          Range support (googlevideo URLs are tied to the
//                          server's IP, so the browser cannot fetch them).
// GET /status?id=...    -> progress of a /merged job: state, pct, size, error.
// GET /merged?id=...    -> serves the merged file with Range support once the
//                          job is ready (waits for it if it is still running).
// GET /resolve?url=...  also understands file-host download pages
//                          (filekeeper.net): the page is read, its token is
//                          posted back as the page's own button does, and the
//                          302 it answers points at the real file.
const http = require("http");
const https = require("https");
const http2 = require("http2");
const zlib = require("zlib");
const fs = require("fs");
const os = require("os");
const path = require("path");
const crypto = require("crypto");
const { execFile, spawn } = require("child_process");

const PORT = Number(process.env.PORT || 8391);
const YTDLP = process.env.YTDLP || "/usr/local/bin/yt-dlp";
const FFMPEG =
  process.env.FFMPEG ||
  ["/usr/local/bin/ffmpeg", "/usr/bin/ffmpeg"].find((p) => fs.existsSync(p)) ||
  "";
// The streams handed out by `yt-dlp -J` are signed for the server's own IP and
// expire, and fetching them by hand answers 403, so the server lets yt-dlp
// itself download and merge the two streams. YouTube's HLS (m3u8) formats and
// 1080p+ streams answer 403 from this server's IP often enough that the job
// tries a cascade: direct-https 720p first, then lower heights, then anything.
const FORMATS = [
  "bv*[height<=720][protocol=https][vcodec^=avc1]+ba[protocol=https]/bv*[height<=720][protocol=https]+ba[protocol=https]/b[height<=720][protocol=https]",
  "bv*[height<=720]+ba/b[height<=720]/b",
  "bv*[height<=480][protocol=https]+ba[protocol=https]/b[height<=480][protocol=https]",
  "bv*[height<=360][protocol=https]+ba[protocol=https]/b[height<=360][protocol=https]",
  "b[protocol=https]/b",
];
const JOB_TTL_MS = 3 * 3600 * 1000;

const jobs = new Map();

function send(res, code, body) {
  res.writeHead(code, {
    "Content-Type": "application/json",
    "Access-Control-Allow-Origin": "*",
    "Cache-Control": "no-store",
  });
  res.end(JSON.stringify(body));
}

function contentFor(file, fallback) {
  const ext = path.extname(file).toLowerCase();
  return { ".mp4": "video/mp4", ".webm": "video/webm", ".mkv": "video/x-matroska", ".m4a": "audio/mp4", ".mp3": "audio/mpeg" }[ext] || fallback;
}

function jobDir(id) {
  return path.join(os.tmpdir(), `petros-${id}`);
}

function findOutput(dir) {
  let names = [];
  try {
    names = fs.readdirSync(dir);
  } catch {
    return "";
  }
  const finals = names.filter((name) => !/\.(part|ytdl|temp)$/i.test(name));
  return finals.length ? path.join(dir, finals[0]) : "";
}

function startJob(source, title) {
  for (const job of jobs.values()) {
    if (job.source === source && (job.state === "running" || job.state === "ready")) return job;
  }
  const id = crypto.randomBytes(8).toString("hex");
  const job = {
    id,
    source,
    title,
    state: "running",
    pct: 0,
    size: 0,
    file: "",
    error: "",
    createdAt: Date.now(),
    promise: null,
  };
  jobs.set(id, job);
  const dir = jobDir(id);
  fs.mkdirSync(dir, { recursive: true });
  const attempt = (format) =>
    new Promise((resolve) => {
      const args = [
        "--no-playlist",
        "--no-warnings",
        "--newline",
        "--retries",
        "5",
        "--socket-timeout",
        "30",
        "-f",
        format,
        "--merge-output-format",
        "mkv",
        "-o",
        path.join(dir, "video.%(ext)s"),
      ];
      if (FFMPEG) args.push("--ffmpeg-location", FFMPEG);
      args.push(source);
      const child = spawn(YTDLP, args);
      let errors = "";
      const progress = (chunk) => {
        const lines = String(chunk).split(/\r?\n/);
        for (const line of lines) {
          const match = /\[download\]\s+(\d+(?:\.\d+)?)%/.exec(line);
          if (match) job.pct = Math.min(100, Math.floor(Number(match[1])));
          if (/\[Merger\]|\[VideoRemuxer\]/.test(line)) job.pct = 100;
          if (/^ERROR:/.test(line.trim())) errors = line.trim();
        }
      };
      child.stdout.on("data", progress);
      child.stderr.on("data", (chunk) => {
        errors += chunk;
        progress(chunk);
      });
      child.on("error", (error) => resolve({ code: -1, error: `yt-dlp: ${error.message}` }));
      child.on("close", (code) => {
        const lines = String(errors).trim().split(/\r?\n/).filter(Boolean);
        resolve({ code, error: lines.pop() || `yt-dlp exit ${code}` });
      });
    });
  job.promise = (async () => {
    let error = "";
    for (const format of FORMATS) {
      job.pct = 0;
      const result = await attempt(format);
      const file = result.code === 0 ? findOutput(dir) : "";
      if (file) {
        job.file = file;
        job.size = fs.statSync(file).size;
        job.pct = 100;
        job.state = "ready";
        return job;
      }
      error = result.error;
      for (const name of fs.readdirSync(dir)) fs.rmSync(path.join(dir, name), { recursive: true, force: true });
    }
    job.state = "error";
    job.error = error || "yt-dlp could not download this video";
    return job;
  })();
  job.promise.finally(() => {
    if (job.state === "error") fs.rmSync(dir, { recursive: true, force: true });
  });
  return job;
}

function serveFile(req, res, file, type) {
  const size = fs.statSync(file).size;
  const headers = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Expose-Headers": "content-length,content-range,accept-ranges,content-type,content-disposition",
    "Content-Type": type,
    "Accept-Ranges": "bytes",
  };
  const range = req.headers.range;
  if (range) {
    const match = /bytes=(\d*)-(\d*)/.exec(range);
    let start = match && match[1] ? parseInt(match[1], 10) : 0;
    let end = match && match[2] ? parseInt(match[2], 10) : size - 1;
    if (Number.isNaN(start)) start = 0;
    if (Number.isNaN(end) || end >= size) end = size - 1;
    if (start > end || start >= size) {
      res.writeHead(416, { ...headers, "Content-Range": `bytes */${size}` });
      return res.end();
    }
    res.writeHead(206, {
      ...headers,
      "Content-Range": `bytes ${start}-${end}/${size}`,
      "Content-Length": end - start + 1,
    });
    return fs.createReadStream(file, { start, end }).pipe(res);
  }
  res.writeHead(200, { ...headers, "Content-Length": size });
  fs.createReadStream(file).pipe(res);
}

function proxyMedia(req, res, target) {
  let parsed;
  try {
    parsed = new URL(target);
  } catch {
    return send(res, 400, { error: "bad url" });
  }
  if (!/^https?:$/.test(parsed.protocol)) return send(res, 400, { error: "bad scheme" });
  const headers = { "User-Agent": "Mozilla/5.0 (petros-download)" };
  if (req.headers.range) headers.Range = req.headers.range;
  const client = parsed.protocol === "http:" ? http : https;
  const upstream = client.get(parsed, { headers }, (response) => {
    const status = response.statusCode || 200;
    if (status >= 400) {
      const chunks = [];
      let size = 0;
      response.on("data", (chunk) => {
        if (size >= 32768) return;
        chunks.push(chunk);
        size += chunk.length;
      });
      response.on("end", () => {
        const raw = Buffer.concat(chunks).toString("utf8");
        const text = raw
          .replace(/<script[\s\S]*?<\/script>/gi, " ")
          .replace(/<style[\s\S]*?<\/style>/gi, " ")
          .replace(/<[^>]+>/g, " ")
          .replace(/\s+/g, " ")
          .trim()
          .slice(0, 300);
        send(res, status, { error: `file host answered HTTP ${status}${text ? ": " + text : ""}` });
      });
      return;
    }
    const out = {
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Expose-Headers": "content-length,content-range,accept-ranges,content-type,content-disposition",
      "Content-Type": response.headers["content-type"] || "application/octet-stream",
      "Accept-Ranges": "bytes",
    };
    if (response.headers["content-length"]) out["Content-Length"] = response.headers["content-length"];
    if (response.headers["content-range"]) out["Content-Range"] = response.headers["content-range"];
    res.writeHead(status, out);
    response.pipe(res);
  });
  upstream.on("error", (error) => {
    if (!res.headersSent) send(res, 502, { error: String(error.message || error) });
    else res.end();
  });
}

setInterval(() => {
  const cutoff = Date.now() - JOB_TTL_MS;
  for (const [id, job] of jobs) {
    if (job.createdAt > cutoff || job.state === "running") continue;
    jobs.delete(id);
    fs.rmSync(jobDir(id), { recursive: true, force: true });
  }
}, 15 * 60 * 1000).unref();

// Download pages such as filekeeper.net serve no file at their own URL: the
// page runs a countdown, then posts a form back to itself
// (op=download2 with the data-dl-token it was handed) and that POST answers a
// 302 to the real file, on another host. This does the same two steps.
const BROWSER_UA =
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
// The headers a real browser navigation sends: a bare page fetch reads as a bot
// to several sites (Cloudflare answered HTTP 418 to one bare page fetch).
const NAV_HEADERS = {
  "User-Agent": BROWSER_UA,
  Accept: "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
  "Accept-Language": "fa-IR,fa;q=0.9,en-US;q=0.8,en;q=0.7",
  "Accept-Encoding": "gzip, deflate",
  "Upgrade-Insecure-Requests": "1",
  "Sec-Fetch-Dest": "document",
  "Sec-Fetch-Mode": "navigate",
  "Sec-Fetch-Site": "none",
  "Sec-Fetch-User": "?1",
};

function request(target, options = {}) {
  return new Promise((resolve, reject) => {
    let parsed;
    try {
      parsed = new URL(target);
    } catch {
      return reject(new Error("bad url"));
    }
    const client = parsed.protocol === "http:" ? http : https;
    const req = client.request(parsed, { method: options.method || "GET", headers: options.headers || {} }, (response) => {
      const chunks = [];
      response.on("data", (chunk) => chunks.push(chunk));
      response.on("end", () => {
        let body = Buffer.concat(chunks);
        // A body served compressed (gzip, deflate or brotli) is read back plain.
        const encoding = String(response.headers["content-encoding"] || "").toLowerCase();
        try {
          if (encoding === "gzip") body = zlib.gunzipSync(body);
          else if (encoding === "deflate") body = zlib.inflateSync(body);
          else if (encoding === "br") body = zlib.brotliDecompressSync(body);
        } catch {
          // A body that will not decompress is handed on as it arrived.
        }
        resolve({
          status: response.statusCode || 0,
          headers: response.headers,
          body: body.toString("utf8"),
        });
      });
    });
    req.on("error", reject);
    req.setTimeout(30000, () => req.destroy(new Error("page timeout")));
    if (options.body) req.write(options.body);
    req.end();
  });
}

function attrOf(tag, name) {
  const match = new RegExp(name + '="([^"]*)"').exec(tag);
  return match ? match[1] : "";
}

function fileNameFromPage(html, target) {
  const pattern = /([^\\/:*?"<>|]+\.(?:rar|zip|7z|tar|gz|bz2|xz|zst|iso|img|apk|exe|msi|deb|rpm|dmg|ipa|mp4|mkv|webm|pdf|bin))/i;
  const byId = /id="dl-filename"[^>]*>([\s\S]*?)</.exec(html);
  const sources = [
    byId ? byId[1] : "",
    (/\btitle="([^"]+)"/.exec(html) || [])[1] || "",
    (/<h1[^>]*>([\s\S]*?)<\/h1>/.exec(html) || [])[1] || "",
    (/<title>([^<]*)<\/title>/.exec(html) || [])[1] || "",
  ];
  for (const raw of sources) {
    const text = raw.replace(/<[^>]+>/g, " ").trim();
    const match = pattern.exec(text);
    if (match) return match[1].trim();
  }
  try {
    const fromQuery = new URL(target).searchParams.get("f");
    if (fromQuery) return fromQuery;
  } catch {}
  return "download";
}

async function resolveFilekeeper(target) {
  const pageUrl = new URL(target);
  let cookies = "";
  let fileName = "";
  for (let attempt = 0; attempt < 2; attempt++) {
    // The countdown is client-side only, so the token can be posted at once;
    // if the page wants a newer one, a fresh page after the wait is tried.
    if (attempt > 0) await new Promise((done) => setTimeout(done, 5500));
    const page = await request(target, {
      headers: { "User-Agent": BROWSER_UA, Accept: "text/html", ...(cookies ? { Cookie: cookies } : {}) },
    });
    if (page.status !== 200) throw new Error(`filekeeper answered HTTP ${page.status}`);
    const fresh = [].concat(page.headers["set-cookie"] || []).map((cookie) => String(cookie).split(";")[0]).join("; ");
    if (fresh) cookies = fresh;
    const html = page.body;
    if (!fileName) fileName = fileNameFromPage(html, target);
    const anchor = html.indexOf("data-dl-token");
    if (anchor < 0) {
      const notice = (/class="[^"]*(?:text-red|error)[^"]*"[^>]*>([^<]+)</i.exec(html) || [])[1];
      if (notice) throw new Error("filekeeper: " + notice.trim());
      continue;
    }
    const tag = html.slice(html.lastIndexOf("<", anchor), html.indexOf(">", anchor) + 1);
    const fields = new URLSearchParams({
      op: "download2",
      id: attrOf(tag, "data-code"),
      rand: attrOf(tag, "data-rand"),
      dl_token: attrOf(tag, "data-dl-token"),
      referer: attrOf(tag, "data-referer"),
      method_free: attrOf(tag, "data-method") || "Free download",
      down_direct: "1",
    }).toString();
    const post = await request(target, {
      method: "POST",
      headers: {
        "User-Agent": BROWSER_UA,
        "Content-Type": "application/x-www-form-urlencoded",
        "Content-Length": String(Buffer.byteLength(fields)),
        ...(cookies ? { Cookie: cookies } : {}),
        Referer: target,
        Origin: pageUrl.origin,
      },
      body: fields,
    });
    const location = post.headers.location;
    if (location) {
      const direct = new URL(location, target).toString();
      return fileResult(direct, fileName);
    }
  }
  throw new Error("filekeeper did not hand out a direct link");
}

// top2download.biz puts its file links behind a small page gate: a POST to
// admin-ajax.php hands back a token and a question ("which number is larger" or
// a sum), an answer with that token returns the download table, and the table's
// data-parts attribute holds the direct files (usually several RAR parts).
// The file host behind it refuses other countries with HTTP 503, so the answer
// is given to the page with both the proxy URL and the direct link: the page
// reads the direct link from the visitor's own address first.
function decodeHtmlEntities(value) {
  return String(value || "")
    .replace(/&quot;/gi, '"')
    .replace(/&#0*39;|&#x0*27;|&apos;/gi, "'")
    .replace(/&lt;/gi, "<")
    .replace(/&gt;/gi, ">")
    .replace(/&amp;/gi, "&");
}

function solveTop2Question(question) {
  const text = String(question || "")
    .replace(/[۰-۹]/g, (digit) => String("۰۱۲۳۴۵۶۷۸۹".indexOf(digit)))
    .replace(/[٠-٩]/g, (digit) => String("٠١٢٣٤٥٦٧٨٩".indexOf(digit)))
    .trim();
  const math = /^(\d+)\s*([+\-−×xX*÷/])\s*(\d+)\s*=\s*[؟?]?\s*$/.exec(text);
  if (math) {
    const a = Number(math[1]);
    const b = Number(math[3]);
    const op = math[2];
    if (op === "+") return String(a + b);
    if (op === "-" || op === "−") return a >= b ? String(a - b) : "";
    if (op === "×" || op === "x" || op === "X" || op === "*") return String(a * b);
    if (op === "÷" || op === "/") return b > 0 && a % b === 0 ? String(a / b) : "";
  }
  const pair = /(\d+)\s*(?:یا|or)\s*(\d+)/i.exec(text);
  if (pair) {
    const a = Number(pair[1]);
    const b = Number(pair[2]);
    const smaller = /کوچک|small|less|min/i.test(text);
    const larger = /بزرگ|large|max|more/i.test(text);
    if (smaller && !larger) return String(Math.min(a, b));
    if (larger) return String(Math.max(a, b));
  }
  return "";
}

function top2AjaxUrl(html, target) {
  const match = /["']ajaxurl["']\s*:\s*["']([^"']+)["']/.exec(html || "");
  const raw = match ? decodeHtmlEntities(match[1]).replace(/\\\//g, "/") : "";
  if (/^https?:\/\//i.test(raw)) return raw;
  try {
    return new URL("/wp-admin/admin-ajax.php", target).toString();
  } catch {
    return "";
  }
}

function top2PageGate(html, target) {
  const section = /<section\b[^>]*\bid=["']top2-downloads["'][^>]*>/i.exec(html || "");
  const tag = section ? section[0] : "";
  const post = attrOf(tag, "data-post") || (/["']post["']\s*:\s*["']?(\d+)/.exec(html || "") || [])[1] || "";
  const platform =
    attrOf(tag, "data-platform") || (/["']platform["']\s*:\s*["']([^"']+)["']/.exec(html || "") || [])[1] || "";
  return { post, platform };
}

// The gate refused both the bare server POST (HTTP 400 from what sits in front)
// and a browser-like POST (a WordPress answer that says "enable your browser
// cookies"), while the very same POST from a real fetch — from the very same
// server address — succeeds. The client itself is what differs, so the gate is
// called through a cascade of request shapes: HTTP/1.1 against HTTP/2, a
// compressed body against an uncompressed one, a fresh user agent, with the
// page's cookies and without. The first shape the gate accepts wins, and every
// refusal is named in the error so a new shape is visible at once.
function decodeBody(headers, buffer) {
  const encoding = String((headers && (headers["content-encoding"] || headers["Content-Encoding"])) || "").toLowerCase();
  try {
    if (encoding === "gzip") return zlib.gunzipSync(buffer);
    if (encoding === "deflate") return zlib.inflateSync(buffer);
    if (encoding === "br") return zlib.brotliDecompressSync(buffer);
  } catch {
    // A body that will not decompress is handed on as it arrived.
  }
  return buffer;
}

function h2Request(target, headers, body) {
  return new Promise((resolve, reject) => {
    let parsed;
    try {
      parsed = new URL(target);
    } catch {
      return reject(new Error("bad url"));
    }
    const session = http2.connect(parsed.origin);
    session.on("error", reject);
    const req = session.request({
      ":method": "POST",
      ":path": parsed.pathname + parsed.search,
      ...headers,
    });
    req.setTimeout(30000, () => {
      session.close();
      reject(new Error("gate timeout"));
    });
    const chunks = [];
    req.on("data", (chunk) => chunks.push(chunk));
    req.on("response", (responseHeaders) => {
      req.on("end", () => {
        session.close();
        resolve({
          status: Number(responseHeaders[":status"] || 0),
          headers: responseHeaders,
          body: decodeBody(responseHeaders, Buffer.concat(chunks)).toString("utf8"),
        });
      });
    });
    req.on("error", (error) => {
      session.close();
      reject(error);
    });
    if (body) req.write(body);
    req.end();
  });
}

function top2GateHeaders(variant, encoded, cookieHeader, target, origin) {
  const headers = {
    "User-Agent": variant.newUa ? BROWSER_UA : OLD_BROWSER_UA,
    Accept: "*/*",
    "Accept-Language": "fa-IR,fa;q=0.9,en-US;q=0.8,en;q=0.7",
    "Content-Type": "application/x-www-form-urlencoded;charset=UTF-8",
    "Content-Length": String(Buffer.byteLength(encoded)),
    ...(cookieHeader ? { Cookie: cookieHeader } : {}),
    Referer: target,
    ...(origin ? { Origin: origin } : {}),
  };
  if (variant.gzip) headers["Accept-Encoding"] = "gzip, deflate";
  if (!variant.h2) {
    // The site's own page fetch carries these; a POST to admin-ajax without
    // them is read as a bot and refused, so they ride along exactly as the
    // visitor's fetch would send them.
    headers["Sec-Fetch-Dest"] = "empty";
    headers["Sec-Fetch-Mode"] = "cors";
    headers["Sec-Fetch-Site"] = "same-origin";
  }
  return headers;
}

const OLD_BROWSER_UA =
  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36";

const TOP2_GATE_VARIANTS = [
  { label: "http1+gzip", h2: false, gzip: true, newUa: true, cookies: false },
  { label: "http2+gzip", h2: true, gzip: true, newUa: true, cookies: false },
  { label: "http1+gzip+cookies", h2: false, gzip: true, newUa: true, cookies: true },
  { label: "http2+gzip+cookies", h2: true, gzip: true, newUa: true, cookies: true },
  { label: "plain", h2: false, gzip: false, newUa: false, cookies: false },
];

// A gate that accepted one shape may have set its own session cookie in the
// answer, so the shape's cookies ride on the next gate call (the question
// answer) as well, beside whatever the page handed over.
let top2GateCookie = "";

function top2MergeCookie(extra) {
  if (!extra) return top2GateCookie;
  if (!top2GateCookie) return extra;
  return `${top2GateCookie}; ${extra}`;
}

function top2RememberCookie(response) {
  const fresh = [].concat(response.headers["set-cookie"] || []).map((cookie) => String(cookie).split(";")[0]).filter(Boolean);
  if (fresh.length) top2GateCookie = top2MergeCookie(fresh.join("; "));
}

async function top2GateRequest(ajaxUrl, post, platform, cookies, values, target) {
  const body = new URLSearchParams();
  body.set("action", "top2_download_gate");
  body.set("post", post);
  if (platform) body.set("platform", platform);
  for (const [key, value] of Object.entries(values || {})) body.set(key, String(value == null ? "" : value));
  const encoded = body.toString();
  let origin = "";
  try {
    origin = new URL(target).origin;
  } catch {}
  const refusals = [];
  for (const variant of TOP2_GATE_VARIANTS) {
    const cookieHeader = top2MergeCookie(variant.cookies ? cookies || "" : "");
    const headers = top2GateHeaders(variant, encoded, cookieHeader, target, origin);
    let response;
    try {
      response = variant.h2
        ? await h2Request(ajaxUrl, headers, encoded)
        : await request(ajaxUrl, { method: "POST", headers, body: encoded });
    } catch (error) {
      refusals.push(`${variant.label}: ${String((error && error.message) || error)}`);
      continue;
    }
    if (response.status >= 400) {
      const snippet = String(response.body || "")
        .replace(/<[^>]+>/g, " ")
        .replace(/\s+/g, " ")
        .trim()
        .slice(0, 160);
      refusals.push(`${variant.label}: HTTP ${response.status}${snippet ? " — " + snippet : ""}`);
      continue;
    }
    let parsed;
    try {
      parsed = JSON.parse(response.body || "");
    } catch {
      refusals.push(`${variant.label}: unreadable answer`);
      continue;
    }
    if (!parsed || !parsed.success) {
      const detail = parsed && parsed.data;
      const reason = detail && typeof detail === "object" ? detail.message || detail.error : detail;
      refusals.push(`${variant.label}: ${reason || "refused the request"}`);
      continue;
    }
    top2RememberCookie(response);
    return parsed.data || {};
  }
  throw new Error("top2download gate refused every request shape — " + refusals.join(" | "));
}

function top2LinksFromHtml(html) {
  const tags = (html || "").match(/<button\b[^>]*\bserver-download\b[^>]*>/gi) || [];
  const links = [];
  const seen = new Set();
  const add = (value) => {
    const url = decodeHtmlEntities(value).trim();
    if (/^https?:\/\//i.test(url) && !seen.has(url)) {
      seen.add(url);
      links.push(url);
    }
  };
  for (const tag of tags) {
    const parts = attrOf(tag, "data-parts");
    if (!parts) continue;
    try {
      const list = JSON.parse(decodeHtmlEntities(parts));
      if (Array.isArray(list)) for (const item of list) add(item);
    } catch {}
  }
  if (!links.length) {
    for (const tag of tags) {
      const single = attrOf(tag, "data-download-url");
      if (single && !/\.txt(\?|$)/i.test(decodeHtmlEntities(single))) add(single);
    }
  }
  if (!links.length) {
    for (const tag of tags) add(attrOf(tag, "data-download-url"));
  }
  return links;
}

async function resolveTop2Download(target) {
  let pageUrl = target;
  let page = null;
  for (let hop = 0; hop < 4; hop += 1) {
    // The page read rides with the headers a real navigation sends: the site's
    // bot filter (Cloudflare) answered HTTP 418 to a bare page fetch.
    page = await request(pageUrl, {
      headers: {
        ...NAV_HEADERS,
        ...(hop ? { "Sec-Fetch-Site": "same-origin" } : {}),
      },
    });
    if ([301, 302, 303, 307, 308].includes(page.status) && page.headers.location) {
      const next = locationFrom(page.headers.location, pageUrl);
      if (!next) break;
      pageUrl = next;
      continue;
    }
    break;
  }
  if (!page) throw new Error("top2download: the page did not answer");
  if (page.status >= 400) throw new Error(`page answered HTTP ${page.status}`);
  const html = page.body || "";
  const cookies = cookieHeaderFrom(page);
  const ajaxUrl = top2AjaxUrl(html, pageUrl);
  const gate = top2PageGate(html, pageUrl);
  if (!ajaxUrl || !gate.post) return resolveDownloadPage(pageUrl, false);
  let data = await top2GateRequest(ajaxUrl, gate.post, gate.platform, cookies, {}, pageUrl);
  let rows = data.html || "";
  if (!rows) {
    const mode = String(data.mode || "local").toLowerCase();
    if (mode !== "local") {
      throw new Error("this page asks for a browser security check (Turnstile) — open it once and paste a direct link");
    }
    const answer = solveTop2Question(data.question || "");
    if (!answer) {
      throw new Error("the page asked a security question that could not be read: " + String(data.question || "").slice(0, 90));
    }
    data = await top2GateRequest(
      ajaxUrl,
      gate.post,
      gate.platform,
      cookies,
      { token: data.token || "", answer, turnstile: "" },
      pageUrl,
    );
    rows = data.html || "";
  }
  if (!rows) throw new Error("top2download gate returned no download rows");
  const links = top2LinksFromHtml(rows);
  if (!links.length) throw new Error("no direct file link found on this page");
  const parts = links.map((direct) => ({
    url: mediaUrlFor(direct),
    direct,
    filename: nameFromDirect(direct, fileNameFromPage(rows, target)),
  }));
  if (parts.length === 1) return fileResult(parts[0].direct, parts[0].filename);
  return {
    url: parts[0].url,
    direct: parts[0].direct,
    filename: parts[0].filename,
    parts,
    region: "IR",
  };
}

// ------------------------------------------------------------- pspkg.com
// pspkg.com is a PlayStation PKG/FPKG catalog (PS5, PS4, PS3, themes, tools,
// save data). Its detail pages hand the file over through file hosts the
// resolver already knows (a PS4 theme, for example, links vikingfile.com), so
// those are read and resolved like any other page. The game files themselves
// sit behind a Cloudflare Turnstile check the engine does not solve: a game or
// download page answers with the download page named and the way in, never an
// attempt to get around the check.
const PSPKG_NOT_A_FILE =
  /(^|\.)(facebook\.com|instagram\.com|twitter\.com|x\.com|t\.me|telegram\.me|telegram\.dog|youtube\.com|discord\.gg|googletagmanager\.com|cloudflare\.com|challenges\.cloudflare\.com|pkg-zone\.com)$/i;

function pspkgTitle(html) {
  const raw = decodeEntities(((/<title[^>]*>([\s\S]*?)<\/title>/i.exec(html || "") || [])[1] || "").trim());
  return raw.replace(/\s*[-–|]\s*(Download.*|PSPKG)\s*$/i, "").trim();
}

async function resolvePspkg(target) {
  let pageUrl = target;
  let page = null;
  for (let hop = 0; hop < 3; hop += 1) {
    page = await request(pageUrl, { headers: { ...NAV_HEADERS } });
    if ([301, 302, 303, 307, 308].includes(page.status) && page.headers.location) {
      const next = locationFrom(page.headers.location, pageUrl);
      if (!next) break;
      pageUrl = next;
      continue;
    }
    break;
  }
  if (!page) throw new Error("pspkg: the page did not answer");
  if (page.status >= 400) throw new Error(`pspkg answered HTTP ${page.status}`);
  const html = page.body || "";
  const title = pspkgTitle(html);
  // The detail pages' own download buttons that point at a real file host.
  const links = [];
  const seen = new Set();
  for (const anchor of searchAnchors(html)) {
    let href = String(anchor.href || "").replace(/&amp;/g, "&").trim();
    if (href.startsWith("//")) href = "https:" + href;
    if (!/^https?:\/\//i.test(href)) continue;
    let host = "";
    try {
      host = new URL(href).hostname.toLowerCase().replace(/^www\./, "");
    } catch {
      continue;
    }
    if (/(^|\.)pspkg\.com$/i.test(host) || PSPKG_NOT_A_FILE.test(host)) continue;
    if (seen.has(href)) continue;
    seen.add(href);
    if (!isFmhyHost(host) && !FILE_EXT.test(href.split("?")[0])) continue;
    links.push(href);
    if (links.length >= 6) break;
  }
  if (!links.length) {
    const downloadPage = (/https?:\/\/(?:www\.)?pspkg\.com\/[^"'\s<>]*download-[^"'\s<>]*\.html/i.exec(html) || [])[0] || "";
    throw new Error(
      (title ? title + " — " : "") +
        "this pspkg page hides its files behind a browser security check (Cloudflare Turnstile) the engine does not solve — open " +
        (downloadPage || "the download page on pspkg.com") +
        " once in your browser, complete the check, and paste the direct file link(s) here",
    );
  }
  let lastError = null;
  for (const link of links.slice(0, 3)) {
    try {
      // The file-host page is resolved the same way a pasted link would be
      // (probe, learned rule, generic form) — no AI, no media fallback.
      const resolved = await resolveDownloadPage(link, false);
      if (resolved && resolved.url) return resolved;
    } catch (error) {
      lastError = error;
    }
  }
  // A file host that hands its file to a human check too (Cap, Turnstile) is
  // named with its own page: the visitor completes the check in a browser and
  // pastes the direct link that appears.
  throw new Error(
    (title ? title + " — " : "") +
      "pspkg hands this file to " +
      (() => {
        try {
          return new URL(links[0]).hostname.replace(/^www\./, "");
        } catch {
          return "its file host";
        }
      })() +
      ", which asks for a browser check the engine does not solve — open " +
      links[0] +
      " once in your browser, complete the check, and paste the direct file link here",
  );
}

// pspkg's own search: the game pages its catalog holds, named as hints.
// When the search comes up short the catalog's own listing pages are read and
// the game pages behind their cards are opened: some games are filed under a
// disguised name (GTA VI sits there as CODENAMEVI), and the page's own words
// ("Grand Theft Auto VI" in its description) give the match away. Every verified
// disguise match is remembered in catalog-hits.json, so the next identical
// request is answered from memory when the network is less kind.
const CATALOG_FILE = process.env.PETROS_CATALOG_FILE || path.join(__dirname, "catalog-hits.json");
const pspkgProbeStats = { listings: 0, cards: 0, verified: 0, challenged: 0, anchors: 0, bytes: 0 };

function catalogKey(words) {
  return words.slice().sort().join(" ");
}

function loadCatalog() {
  try {
    const parsed = JSON.parse(fs.readFileSync(CATALOG_FILE, "utf8"));
    return parsed && typeof parsed === "object" ? parsed : {};
  } catch {
    return {};
  }
}

function saveCatalogHit(key, hit) {
  if (!key || !hit || !hit.url) return;
  const db = loadCatalog();
  db[key] = { url: hit.url, title: hit.title || "", learnedAt: Date.now() };
  try {
    fs.writeFileSync(CATALOG_FILE, JSON.stringify(db, null, 2));
  } catch {
    // A read-only catalog file only costs the next request its instant answer.
  }
}

async function pspkgSiteSearch(query, words) {
  const out = [];
  const seen = new Set();
  const push = (href, title) => {
    href = String(href || "").replace(/&amp;/g, "&").trim();
    if (href.startsWith("//")) href = "https:" + href;
    if (href.startsWith("/")) href = "https://pspkg.com" + href;
    if (!/^https?:\/\/(?:www\.)?pspkg\.com\/[^"'?]*\.html$/i.test(href)) return;
    if (/\/download-/.test(href)) return;
    if (seen.has(href)) return;
    seen.add(href);
    out.push({ url: href, title: String(title || "").replace(/\s+/g, " ").slice(0, 120) });
  };
  try {
    const page = await request("https://pspkg.com/?search=" + encodeURIComponent(query), {
      headers: { ...NAV_HEADERS },
    });
    if (page && page.status < 400) {
      for (const anchor of searchAnchors(page.body || "")) {
        push(anchor.href, anchor.text);
        if (out.length >= 4) break;
      }
    } else if (page) {
      pspkgProbeStats.challenged += 1;
    }
  } catch {}
  if (out.length >= 2 || !Array.isArray(words) || !words.length) return out.slice(0, 4);
  // The disguise probe: the listing pages, then the game pages behind the cards
  // whose titles share a word with the request.
  const cards = [];
  const probeWords = words.slice();
  for (const path of ["/ps5/", "/ps4/", "/ps3/"]) {
    try {
      const page = await request("https://pspkg.com" + path, { headers: { ...NAV_HEADERS } });
      if (!page || page.status >= 400) continue;
      if (!pspkgProbeStats.bytes) {
        pspkgProbeStats.bytes = String(page.body || "").length;
        pspkgProbeStats.anchors = searchAnchors(page.body || "").length;
      }
      pspkgProbeStats.listings += 1;
      for (const anchor of searchAnchors(page.body || "")) {
        const href = String(anchor.href || "").replace(/&amp;/g, "&").trim();
        if (href.startsWith("/")) href = "https://pspkg.com" + href;
        if (!/^https?:\/\/(?:www\.)?pspkg\.com\/[^"'?]*\.html$/i.test(href)) continue;
        if (/\/download-/.test(href) || seen.has(href)) continue;
        const title = String(anchor.text || "").toLowerCase();
        if (!probeWords.some((word) => title.includes(word))) continue;
        if (cards.some((card) => card.url === href)) continue;
        cards.push({ url: href, title: String(anchor.text || "").replace(/\s+/g, " ").slice(0, 120) });
        if (cards.length >= 6) break;
      }
    } catch {}
    if (cards.length >= 6) break;
  }
  // A listing the browser reads but the server's shaped request does not: the
  // same listing is tried once with the plain headers a bare fetch used to pass.
  if (!cards.length) {
    try {
      const page = await request("https://pspkg.com/ps5/", {
        headers: { "User-Agent": BROWSER_UA, Accept: "text/html" },
      });
      if (page && page.status < 400) {
        pspkgProbeStats.listings += 1;
        for (const anchor of searchAnchors(page.body || "")) {
          const href = String(anchor.href || "").replace(/&amp;/g, "&").trim();
          if (href.startsWith("/")) href = "https://pspkg.com" + href;
          if (!/^https?:\/\/(?:www\.)?pspkg\.com\/[^"'?]*\.html$/i.test(href)) continue;
          if (/\/download-/.test(href) || seen.has(href)) continue;
          const title = String(anchor.text || "").toLowerCase();
          if (!probeWords.some((word) => title.includes(word))) continue;
          if (cards.some((card) => card.url === href)) continue;
          cards.push({ url: href, title: String(anchor.text || "").replace(/\s+/g, " ").slice(0, 120) });
          if (cards.length >= 6) break;
        }
      } else if (page) {
        pspkgProbeStats.challenged += 1;
      }
    } catch {}
  }
  pspkgProbeStats.cards = cards.length;
  for (const card of cards.slice(0, 3)) {
    try {
      const page = await request(card.url, { headers: { ...NAV_HEADERS } });
      if (!page || page.status >= 400) {
        pspkgProbeStats.challenged += 1;
        continue;
      }
      const text = String(page.body || "").toLowerCase();
      const matched = words.filter((word) => text.includes(word));
      // A page whose own words name the whole request is a verified match: the
      // disguised title gets the full score when the agent ranks the hints.
      if (matched.length === words.length) {
        const hit = { ...card, probe: true };
        out.push(hit);
        saveCatalogHit(catalogKey(words), hit);
        pspkgProbeStats.verified += 1;
      }
    } catch {}
  }
  return out.slice(0, 4);
}

// top2download's WordPress search: same, when the site answers this server.
async function top2SiteSearch(query) {
  if (!query) return [];
  try {
    const page = await request("https://top2download.biz/?s=" + encodeURIComponent(query), {
      headers: { ...NAV_HEADERS },
    });
    if (!page || page.status >= 400) return [];
    const out = [];
    for (const anchor of searchAnchors(page.body || "")) {
      let href = String(anchor.href || "").replace(/&amp;/g, "&").trim();
      if (href.startsWith("/")) href = "https://top2download.biz" + href;
      href = href.replace(/&amp;/g, "&").trim();
      if (!/^https?:\/\/(?:www\.)?top2download\.biz\/[^"'?]+\/$/i.test(href)) continue;
      if (/\/(game|series|ps-file|tag|category|author)\//i.test(href)) continue;
      if (out.some((row) => row.url === href)) continue;
      out.push({ url: href, title: String(anchor.text || "").replace(/\s+/g, " ").slice(0, 120) });
      if (out.length >= 4) break;
    }
    return out;
  } catch {
    return [];
  }
}

// File-hosting download pages: similar sites share the same pattern (a
// token/countdown page that posts a form or links the file from script), so
// the resolver tries three things in order and learns what worked:
//   1. a rule this host taught before (hosts.json)
//   2. a generic token-form attempt (XFileSharing-style op=download2)
//   3. AI from the Petros gateway (petros-ai-api), whose answer is stored as
//      that host's rule for the next time. AI only runs when 1 and 2 miss,
//      i.e. when a download would otherwise fail.
const AI_URL = process.env.PETROS_AI_URL || "https://aipetros.xyz/v1/chat/completions";
const AI_MODEL = process.env.PETROS_AI_MODEL || "petros-auto";
const HOSTS_FILE = process.env.PETROS_HOSTS_FILE || path.join(__dirname, "hosts.json");
// Every link on the fmhy.net wiki, built by deploy/build-fmhy-index.js and
// installed beside server.js: a source the deep research searches directly.
const FMHY_FILE = process.env.PETROS_FMHY_FILE || path.join(__dirname, "fmhy-links.json");

function mediaUrlFor(direct) {
  return "/petros-download/api/media?url=" + encodeURIComponent(direct);
}

// A resolved file answers with the proxied URL and the real one: the page tries
// the real URL first and keeps the proxy for hosts that block cross-origin reads
// (or bind the link to the server's address).
function fileResult(direct, filename, mirrors) {
  const result = { url: mediaUrlFor(direct), direct, filename };
  const extra = (Array.isArray(mirrors) ? mirrors : [])
    .filter((link) => typeof link === "string" && /^https?:\/\//i.test(link) && link !== direct)
    .slice(0, 8);
  if (extra.length) result.mirrors = extra;
  return result;
}

function loadHosts() {
  try {
    const parsed = JSON.parse(fs.readFileSync(HOSTS_FILE, "utf8"));
    return parsed && typeof parsed === "object" ? parsed : {};
  } catch {
    return {};
  }
}

function saveHost(host, rule) {
  const db = loadHosts();
  db[host] = { ...rule, learnedAt: Date.now() };
  try {
    fs.writeFileSync(HOSTS_FILE, JSON.stringify(db, null, 2));
  } catch {
    // A read-only hosts file never stops a download; the rule just is not kept.
  }
}

function deleteHost(host) {
  const db = loadHosts();
  if (!(host in db)) return;
  delete db[host];
  try {
    fs.writeFileSync(HOSTS_FILE, JSON.stringify(db, null, 2));
  } catch {}
}

function cookieHeaderFrom(response) {
  return [].concat(response.headers["set-cookie"] || []).map((value) => String(value).split(";")[0]).join("; ");
}

function locationFrom(location, base) {
  try {
    return new URL(location, base).toString();
  } catch {
    return "";
  }
}

function postForm(target, fields, cookies) {
  const body = fields.toString();
  const page = new URL(target);
  return request(target, {
    method: "POST",
    headers: {
      "User-Agent": BROWSER_UA,
      "Content-Type": "application/x-www-form-urlencoded",
      "Content-Length": String(Buffer.byteLength(body)),
      ...(cookies ? { Cookie: cookies } : {}),
      Referer: target,
      Origin: page.origin,
    },
    body,
  });
}

function directFromHtml(html, base) {
  const meta = /<meta[^>]+http-equiv=["']?refresh[^"']*["']?[^>]*content=["']\s*\d+\s*;\s*url=([^"']+)["']/i.exec(html || "");
  if (meta) return locationFrom(meta[1].trim(), base);
  const js = /(?:window\.)?location(?:\.href)?\s*=\s*["']([^"']+)["']/i.exec(html || "");
  if (js) return locationFrom(js[1], base);
  return "";
}

function resolvePost(post, base) {
  if (post.headers.location) return locationFrom(post.headers.location, base);
  return directFromHtml(post.body || "", base);
}

function findFormTokens(html) {
  const attrs = {};
  for (const name of ["dl-token", "token", "code", "id", "rand", "referer", "method"]) {
    const match = new RegExp(`data-${name}="([^"]*)"`).exec(html);
    if (match) attrs[name.replace("-", "")] = match[1];
  }
  const inputs = {};
  for (const tag of html.match(/<input\b[^>]*>/gi) || []) {
    const name = attrOf(tag, "name");
    if (!name) continue;
    const type = (attrOf(tag, "type") || "hidden").toLowerCase();
    if (type !== "hidden") continue;
    inputs[name] = attrOf(tag, "value");
  }
  return { attrs, inputs };
}

async function tryGenericForm(target, html, cookies) {
  const { attrs, inputs } = findFormTokens(html);
  const fields = new URLSearchParams();
  for (const [name, value] of Object.entries(inputs)) fields.set(name, value);
  if (!fields.has("op")) fields.set("op", "download2");
  if (!fields.has("down_direct")) fields.set("down_direct", "1");
  if (!fields.has("id")) {
    let fromQuery = "";
    try {
      fromQuery = new URL(target).searchParams.get("f") || "";
    } catch {}
    fields.set("id", attrs.code || attrs.id || fromQuery);
  }
  if (attrs.token && !fields.has("dl_token")) fields.set("dl_token", attrs.token);
  if (attrs.rand && !fields.has("rand")) fields.set("rand", attrs.rand);
  if (attrs.method && !fields.has("method_free")) fields.set("method_free", attrs.method);
  if (attrs.referer && !fields.has("referer")) fields.set("referer", attrs.referer);
  const post = await postForm(target, fields, cookies);
  return resolvePost(post, target);
}

function pageSummary(html, target) {
  const forms = [];
  for (const form of (html.match(/<form\b[\s\S]*?<\/form>/gi) || []).slice(0, 6)) {
    const tag = (/<form\b[^>]*>/i.exec(form) || [""])[0];
    const inputs = [];
    for (const input of (form.match(/<(?:input|button)\b[^>]*>/gi) || []).slice(0, 24)) {
      const name = attrOf(input, "name");
      if (!name) continue;
      inputs.push({ name, type: attrOf(input, "type") || "text", value: attrOf(input, "value").slice(0, 120) });
    }
    forms.push({ action: attrOf(tag, "action") || target, method: (attrOf(tag, "method") || "GET").toUpperCase(), inputs });
  }
  const attributes = [];
  for (const match of html.matchAll(/\b(data-[a-z0-9-]+)="([^"]{1,200})"/gi)) {
    if (/token|code|rand|key|hash|method|referer/i.test(match[1])) attributes.push(match[1] + "=" + match[2]);
    if (attributes.length >= 14) break;
  }
  const links = [];
  for (const match of html.matchAll(/(?:href|src|action)="([^"]{1,300})"/gi)) {
    if (/\.(rar|zip|7z|tar\.gz|tgz|iso|mp4|mkv|apk|exe|dmg|msi|deb|rpm|pdf|bin|img)(\?|$)/i.test(match[1]) || /download/i.test(match[1])) links.push(match[1]);
    if (links.length >= 10) break;
  }
  const metas = [];
  for (const match of html.matchAll(/<meta[^>]+http-equiv=["']?refresh[^>]*content=["']([^"']+)["']/gi)) metas.push(match[1]);
  const scriptTargets = new Set();
  for (const match of html.matchAll(/(?:fetch|open)\(\s*["']([^"']{1,200})["']/gi)) scriptTargets.add(match[1]);
  return {
    forms,
    attributes,
    links,
    metas: metas.slice(0, 4),
    scriptTargets: Array.from(scriptTargets).slice(0, 8),
  };
}

function parsePlanJson(text) {
  const cleaned = String(text || "").replace(/```(?:json)?/gi, "").trim();
  const start = cleaned.indexOf("{");
  const end = cleaned.lastIndexOf("}");
  if (start < 0 || end <= start) throw new Error("AI gave no JSON plan");
  let plan;
  try {
    plan = JSON.parse(cleaned.slice(start, end + 1));
  } catch {
    throw new Error("AI plan was not valid JSON");
  }
  if (!plan || typeof plan !== "object" || !plan.mode) throw new Error("AI plan has no mode");
  return plan;
}

async function askAiPlan(target, html) {
  const summary = pageSummary(html, target);
  const prompt = [
    "A file-hosting download page did not give up its file link. Read the page summary and work out the next request that reaches the real file.",
    "PAGE URL: " + target,
    "PAGE SUMMARY: " + JSON.stringify(summary).slice(0, 6000),
    'Answer with JSON only, one of:',
    '{"mode":"post","url":"<page url>","fields":{"op":"download2","id":{"attr":"data-code"},"dl_token":{"attr":"data-dl-token"}},"reason":"..."}',
    '{"mode":"get","url":"<full url with query>","reason":"..."}',
    '{"mode":"direct","url":"<a link that is on the page>","reason":"..."}',
    '{"mode":"none","reason":"..."}',
    'Write a field value as {"attr":"data-..."} when it comes from an attribute of the page, {"param":"f"} when it comes from the query of the page URL, otherwise as a literal string.',
    "These pages usually answer a 302 to the real file after a POST back to the same page carries the token it printed (op=download2, id, dl_token, down_direct=1), so prefer mode post when the page has a token attribute or a form.",
    "Never invent a link that is not on the page; a link to another HTML page is not the file.",
  ].join("\n");
  const body = JSON.stringify({
    model: AI_MODEL,
    temperature: 0,
    max_tokens: 600,
    messages: [
      { role: "system", content: "You find the direct file link of file-hosting download pages. Answer with one JSON object only." },
      { role: "user", content: prompt },
    ],
  });
  const response = await request(AI_URL, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: "Bearer petros-download" },
    body,
  });
  if (response.status >= 400) throw new Error("AI gateway HTTP " + response.status);
  let payload;
  try {
    payload = JSON.parse(response.body);
  } catch {
    throw new Error("AI gateway returned invalid JSON");
  }
  const choice = payload && payload.choices && payload.choices[0];
  const text = String((choice && choice.message && choice.message.content) || "");
  return parsePlanJson(text);
}

function fieldValue(spec, html, target) {
  if (typeof spec === "string") return spec;
  if (spec && typeof spec === "object") {
    if (spec.attr) {
      const match = new RegExp(spec.attr.replace(/[.*+?^${}()|[\]\\]/g, "\\$&") + '="([^"]*)"').exec(html);
      return match ? match[1] : "";
    }
    if (spec.param) {
      try {
        return new URL(target).searchParams.get(spec.param) || "";
      } catch {
        return "";
      }
    }
    if (spec.literal !== undefined) return String(spec.literal);
  }
  return "";
}

function learnFieldSpec(value, html, target) {
  const attrRe = /\b([a-z0-9:-]+)="([^"]*)"/gi;
  let match;
  while ((match = attrRe.exec(html))) {
    if (match[2] === value) return { attr: match[1] };
  }
  try {
    for (const [key, val] of new URL(target).searchParams) {
      if (key && val === value) return { param: key };
    }
  } catch {}
  return { literal: value };
}

function buildFields(specs, html, target) {
  const fields = new URLSearchParams();
  for (const [name, spec] of Object.entries(specs || {})) {
    const value = fieldValue(spec, html, target);
    if (value !== "") fields.set(name, value);
  }
  return fields;
}

async function sendPlan(plan, ctx) {
  const mode = String(plan.mode || "").toLowerCase();
  const postUrl = locationFrom(plan.url || ctx.target, ctx.target);
  const fields = buildFields(plan.fields, ctx.html, ctx.target);
  const response =
    mode === "get"
      ? await request(postUrl + (postUrl.includes("?") ? "&" : "?") + fields.toString(), {
          headers: { "User-Agent": BROWSER_UA, ...(ctx.cookies ? { Cookie: ctx.cookies } : {}), Referer: ctx.target },
        })
      : await postForm(postUrl, fields, ctx.cookies);
  return resolvePost(response, postUrl);
}

// One ranged request, without following redirects, so the caller can tell a
// redirect apart from the file itself.
function rangedHead(target) {
  return new Promise((resolve) => {
    let parsed;
    try {
      parsed = new URL(target);
    } catch {
      return resolve(null);
    }
    const client = parsed.protocol === "http:" ? http : https;
    const req = client.request(
      parsed,
      { method: "GET", headers: { "User-Agent": BROWSER_UA, Range: "bytes=0-0", Accept: "*/*" } },
      (response) => {
        resolve({
          status: response.statusCode || 0,
          type: String(response.headers["content-type"] || ""),
          length: response.headers["content-length"] ? String(response.headers["content-length"]) : "",
          range: response.headers["content-range"] ? String(response.headers["content-range"]) : "",
          location: response.headers.location ? String(response.headers.location) : "",
        });
        response.resume();
        req.destroy();
      },
    );
    req.on("error", () => resolve(null));
    req.setTimeout(15000, () => {
      req.destroy();
      resolve(null);
    });
    req.end();
  });
}

// A link only counts when a ranged request comes back with real file bytes.
// Redirects are followed first (SourceForge, GitHub releases, Dropbox and many
// hosts hand the file out after one or two hops), and the URL that finally
// answers with the bytes is what the downloader is given.
async function probeDirect(url) {
  let current = url;
  for (let hop = 0; hop < 6; hop += 1) {
    const head = await rangedHead(current);
    if (!head) return "";
    if ([301, 302, 303, 307, 308].includes(head.status) && head.location) {
      current = locationFrom(head.location, current);
      if (!current) return "";
      continue;
    }
    const isFile = head.status === 206 || (head.status === 200 && Boolean(head.length) && !/html/i.test(head.type));
    return isFile ? current : "";
  }
  return "";
}

// The same walk, reported hop by hop, for /probe: which status each URL
// answered and where it pointed.
async function probeChain(url) {
  const hops = [];
  let current = url;
  for (let hop = 0; hop < 6; hop += 1) {
    const head = await rangedHead(current);
    hops.push({
      url: current.slice(0, 160),
      status: head ? head.status : 0,
      type: head ? head.type.slice(0, 60) : "",
      length: head ? head.length : "",
      location: head ? head.location.slice(0, 160) : "",
    });
    if (!head) break;
    if ([301, 302, 303, 307, 308].includes(head.status) && head.location) {
      current = locationFrom(head.location, current);
      if (!current) break;
      continue;
    }
    break;
  }
  return hops;
}

function learnRule(ctx, plan) {
  const mode = String(plan.mode || "").toLowerCase();
  if (mode !== "post" && mode !== "get") return;
  const specs = {};
  for (const [name, spec] of Object.entries(plan.fields || {})) {
    if (typeof spec === "string") {
      specs[name] = spec ? learnFieldSpec(spec, ctx.html, ctx.target) : { literal: "" };
    } else if (spec && typeof spec === "object") {
      if (spec.attr || spec.param) specs[name] = spec;
      else if (spec.literal !== undefined) specs[name] = { literal: String(spec.literal) };
    }
  }
  saveHost(new URL(ctx.target).hostname.toLowerCase(), { mode, fields: specs });
}

// --------------------------------------------------------------- FMHY hosts
// The file hosts and cloud drives listed on FMHY (https://fmhy.net/file-tools/
// #file-hosts and #cloud-storage), with how the resolver reaches the file:
//   builtin — a dedicated resolver lives in this file (filekeeper)
//   rewrite — the share link turns into the direct file URL by URL rules
//   api     — the host's own JSON API or page markup hands out the file
//   direct  — the link already is the file, or one redirect away from it
//   page    — a token/countdown page: the generic form + the AI learner
//   client  — the file is decrypted in the browser, so no server can fetch it
const FMHY_HOSTS = [
  ["filekeeper.net", "builtin"],
  ["top2download.biz", "site"],
  ["pspkg.com", "site"],
  ["pixeldrain.com", "rewrite"],
  ["drive.google.com", "rewrite"],
  ["dropbox.com", "rewrite"],
  ["archive.org", "api"],
  ["mediafire.com", "api"],
  ["gofile.io", "api"],
  ["catbox.moe", "direct"],
  ["litterbox.catbox.moe", "direct"],
  ["temp.sh", "direct"],
  ["github.com", "direct"],
  ["sourceforge.net", "direct"],
  ["mega.nz", "client"],
  ["mega.io", "client"],
  ...[
    "1fichier.com", "mixdrop.ag", "mixdrop.co", "datanodes.to", "filester.me", "filester.sh",
    "filester.si", "filester.gg", "vikingfile.com", "send.now", "storage.to", "filez.stream",
    "mocha.my", "lite.mocha.my", "patrins.com", "luffyfiles.com", "dropdrive.org", "pillows.su",
    "transfer.it", "r7zxn.cc", "cryptfiles.cloud", "pone.rs", "marafile.cc", "linx.sny.sh",
    "hxfile.co", "down.mdiaload.com", "down.fast-down.com", "hostb.org", "filebin.net",
    "file.kiwi", "filekiwi.live", "file.fast", "upzur.com", "upload.bg", "zipyshare.com",
    "fex.net", "dropmefiles.com", "dropmefiles.com.ua", "mixloads.to", "transfr.me",
    "gigafile.nu", "filesyard.com", "uploadnow.io", "swisstransfer.com", "depositfiles.com",
    "theuser.cloud", "hexload.com", "temp.kotol.cloud", "grosfichiers.com", "fileport.io",
    "megaup.net", "udrop.com", "basepic.com", "nippydrop.com", "fireload.com", "savedly.net",
    "filego.at", "bestfile.io", "ufile.io", "send.internxt.com", "sendgb.com", "send.vis.ee",
    "dosyaupload.com", "transfer.pcloud.com", "send.tresorit.com", "patchy.moe", "ayaya.beauty",
    "mega4upload.net", "workupload.com", "jumbomail.me", "transfersize.com", "4d2.sh",
    "pasted.sh", "dropmb.com", "2share.su", "upload.disroot.org", "upload.adminforge.de",
    "filego.app", "filespayouts.com", "clicknupload.click", "fromsmash.com", "edisk.cz",
    "imagenetz.de", "origrid.io", "atm.rip", "file.cafe", "stashr.wtf", "filen.io",
    "icedrive.net", "pcloud.com", "koofr.eu", "jumpshare.com", "mrowl.com", "febbox.com",
    "blomp.com", "filelu.com", "infini-cloud.net", "voiddrive.org", "keybase.io",
    "disk.yandex.com", "proton.me", "tresorit.com",
  ].map((host) => [host, "page"]),
];

function siteFor(host) {
  const clean = String(host || "").toLowerCase().replace(/^www\./, "");
  let best = null;
  for (const [entry, how] of FMHY_HOSTS) {
    if (clean === entry || clean.endsWith("." + entry)) {
      if (!best || entry.length > best[0].length) best = [entry, how];
    }
  }
  return best ? { site: best[0], strategy: best[1] } : { site: clean, strategy: "page" };
}

// Share links whose direct file URL is a pure rewrite, no request needed.
function rewrittenDirect(target) {
  let url;
  try {
    url = new URL(target);
  } catch {
    return "";
  }
  const host = url.hostname.toLowerCase().replace(/^www\./, "");
  if (host === "pixeldrain.com") {
    const match = /^\/u\/([A-Za-z0-9]+)\/?$/.exec(url.pathname);
    if (match) return `https://pixeldrain.com/api/file/${match[1]}?download=1`;
  }
  if (host === "drive.google.com" || host === "docs.google.com") {
    const match = /\/d\/([A-Za-z0-9_-]{12,})/.exec(url.pathname);
    if (match) return `https://drive.usercontent.google.com/download?id=${match[1]}&export=download&confirm=t`;
  }
  if (/(^|\.)dropbox\.com$/.test(host)) {
    const next = new URL(url.pathname + url.search, "https://dl.dropboxusercontent.com");
    next.searchParams.set("dl", "1");
    return next.toString();
  }
  return "";
}

function nameFromDirect(direct, fallback) {
  try {
    const url = new URL(direct);
    const query = decodeURIComponent(url.search);
    const fromQuery = /filename="?([^&;"]+)"?/i.exec(query);
    const last = decodeURIComponent(url.pathname.split("/").filter(Boolean).pop() || "");
    for (const candidate of [fromQuery ? fromQuery[1] : "", last]) {
      if (candidate && /\.[a-z0-9]{2,8}$/i.test(candidate)) return candidate.trim();
    }
  } catch {}
  return fallback;
}

// The hosts whose file link comes from their own API or page markup.
async function resolveKnownHost(target) {
  let url;
  try {
    url = new URL(target);
  } catch {
    return null;
  }
  const host = url.hostname.toLowerCase().replace(/^www\./, "");
  if (host === "pixeldrain.com") {
    const match = /^\/u\/([A-Za-z0-9]+)\/?$/.exec(url.pathname);
    if (!match) return null;
    let filename = "";
    try {
      const info = await request(`https://pixeldrain.com/api/file/${match[1]}/info`, {
        headers: { "User-Agent": BROWSER_UA, Accept: "application/json" },
      });
      if (info.status === 200) filename = String(JSON.parse(info.body).name || "");
    } catch {}
    return { url: `https://pixeldrain.com/api/file/${match[1]}?download=1`, filename };
  }
  if (host === "archive.org") {
    const match = /^\/details\/([^/?#]+)/.exec(url.pathname);
    if (!match) return null;
    const id = match[1];
    const meta = await request(`https://archive.org/metadata/${id}`, { headers: { "User-Agent": BROWSER_UA } });
    if (meta.status !== 200) return null;
    let metaJson = null;
    let files = [];
    try {
      metaJson = JSON.parse(meta.body);
      files = (metaJson.files || []).filter((f) => f && f.name);
    } catch {
      return null;
    }
    const wanted = files.find((f) => /\.(zip|rar|7z|tar|gz|iso|mp4|mkv|pdf|apk|exe|dmg|epub|flac|mp3)$/i.test(f.name)) || files[0];
    if (!wanted) return null;
    // The item's own download servers: the page can take different pieces of
    // the file from each of them at once (Archive.org answers ranged requests
    // for the same file from every one of its nodes).
    const canonical = `https://archive.org/download/${id}/${encodeURIComponent(wanted.name)}`;
    const dir = String(metaJson.dir || "").replace(/\/+$/, "");
    const nodes = [metaJson.server, metaJson.d1, metaJson.d2].filter((h) => typeof h === "string" && /^[\w.-]+$/.test(h));
    const mirrors = [];
    for (const node of nodes) {
      const link = dir
        ? `https://${node}${dir}/${encodeURIComponent(wanted.name)}`
        : `https://${node}/download/${id}/${encodeURIComponent(wanted.name)}`;
      if (link !== canonical && !mirrors.includes(link)) mirrors.push(link);
    }
    return { url: canonical, filename: wanted.name, mirrors };
  }
  if (host === "mediafire.com") {
    const page = await request(target, { headers: { "User-Agent": BROWSER_UA, Accept: "text/html" } });
    const html = page.body || "";
    const match = /href="(https?:\/\/download[^"]*mediafire\.com\/[^"]+)"/i.exec(html) || /href="(\/\/download[^"]*mediafire\.com\/[^"]+)"/i.exec(html);
    if (!match) return null;
    const link = (match[1].startsWith("//") ? "https:" + match[1] : match[1]).replace(/&amp;/g, "&");
    return { url: link, filename: nameFromDirect(link, "download") };
  }
  if (host === "gofile.io") {
    const match = /^\/d\/([A-Za-z0-9_-]+)/.exec(url.pathname);
    if (!match) return null;
    const account = await request("https://api.gofile.io/accounts", {
      method: "POST",
      headers: { "User-Agent": BROWSER_UA, "Content-Type": "application/json", Accept: "application/json" },
      body: "{}",
    });
    if (account.status >= 400) return null;
    let token = "";
    try {
      token = String(JSON.parse(account.body).data.token || "");
    } catch {}
    if (!token) return null;
    const folder = await request(`https://api.gofile.io/contents/${match[1]}?wt=4fd6sg89d7s6`, {
      headers: { "User-Agent": BROWSER_UA, Authorization: "Bearer " + token, Accept: "application/json" },
    });
    if (folder.status >= 400) return null;
    let children = [];
    try {
      const data = JSON.parse(folder.body).data;
      children = data && data.children ? Object.values(data.children) : [];
    } catch {
      return null;
    }
    const file = children.find((c) => c && c.type === "file" && c.link) || children.find((c) => c && c.link);
    if (!file) return null;
    return { url: file.link, filename: String(file.name || nameFromDirect(file.link, "download")) };
  }
  const direct = rewrittenDirect(target);
  return direct ? { url: direct, filename: nameFromDirect(direct, "") } : null;
}

async function resolveDownloadPage(target, forceAi) {
  // A file URL, or a share link that redirects straight to its file, answers
  // with bytes on the first ranged request and needs no page work at all.
  const already = await probeDirect(target);
  if (already) {
    return fileResult(already, nameFromDirect(already, fileNameFromPage("", target)));
  }
  const page = await request(target, { headers: { "User-Agent": BROWSER_UA, Accept: "text/html,application/xhtml+xml,*/*" } });
  if (page.status >= 400) throw new Error(`page answered HTTP ${page.status}`);
  const contentType = String(page.headers["content-type"] || "").toLowerCase();
  const fileName = fileNameFromPage(page.body || "", target);
  if (contentType && !/html|xml|text\/plain/i.test(contentType)) {
    return fileResult(target, fileName);
  }
  const html = page.body || "";
  const host = new URL(target).hostname.toLowerCase();
  const ctx = { target, html, cookies: cookieHeaderFrom(page) };
  // A link only counts when a ranged request comes back with real file bytes,
  // so an HTML page (or an expired link) is never handed to the downloader.
  const validate = async (direct) => (direct ? await probeDirect(direct) : "");
  if (!forceAi) {
    const rule = loadHosts()[host];
    if (rule) {
      try {
        const planned = rule.mode === "get"
          ? await sendPlan({ mode: "get", url: target, fields: rule.fields }, ctx)
          : await sendPlan({ mode: "post", url: target, fields: rule.fields }, ctx);
        const direct = await validate(planned);
        if (direct) return fileResult(direct, fileName);
        deleteHost(host);
      } catch {}
    }
    const generic = await validate(await tryGenericForm(target, html, ctx.cookies));
    if (generic) return fileResult(generic, fileName);
  }
  const plan = await askAiPlan(target, html);
  const mode = String(plan.mode || "").toLowerCase();
  let direct = "";
  if (mode === "direct" && plan.url) direct = await validate(locationFrom(plan.url, target));
  else if (mode !== "none") direct = await validate(await sendPlan(plan, ctx));
  if (direct) {
    if (mode !== "direct") learnRule(ctx, plan);
    return fileResult(direct, fileName);
  }
  if (forceAi) {
    const generic = await validate(await tryGenericForm(target, html, ctx.cookies));
    if (generic) return fileResult(generic, fileName);
  }
  throw new Error("no direct file link found on this page" + (plan && plan.reason ? ": " + plan.reason : ""));
}

function resolveWithYtdlp(target, timeoutMs = 120000) {
  return new Promise((resolve, reject) => {
    execFile(
      YTDLP,
      ["-J", "--no-playlist", "--no-warnings", target],
      { timeout: timeoutMs, maxBuffer: 64 * 1024 * 1024 },
      (error, stdout, stderr) => {
        if (error) {
          const last = String(stderr || error.message).trim().split("\n").pop();
          return reject(new Error("yt-dlp: " + last));
        }
        let info;
        try {
          info = JSON.parse(stdout);
        } catch {
          return reject(new Error("yt-dlp returned invalid JSON"));
        }
        const formats = info.formats || [];
        const progressive = formats
          .filter((f) => f.url && f.vcodec !== "none" && f.acodec !== "none")
          .sort((a, b) => (b.height || 0) - (a.height || 0));
        const hasVideo = formats.some((f) => f.url && f.vcodec !== "none" && f.acodec === "none");
        const hasAudio = formats.some((f) => f.url && f.vcodec === "none" && f.acodec !== "none");
        const title =
          String(info.title || "video")
            .replace(/[\\/:*?"<>|]+/g, " ")
            .trim()
            .slice(0, 80) || "video";

        if (hasVideo && hasAudio && FFMPEG) {
          const job = startJob(target, title);
          return resolve({
            url: `/petros-download/api/merged?id=${job.id}`,
            status: `/petros-download/api/status?id=${job.id}`,
            filename: `${title}.mkv`,
          });
        }
        if (progressive.length) {
          const pick = progressive[0];
          return resolve({
            url: "/petros-download/api/media?url=" + encodeURIComponent(pick.url),
            direct: pick.url,
            filename: `${title}.${pick.ext || info.ext || "mp4"}`,
          });
        }
        const audioOnly = formats
          .filter((f) => f.url && f.vcodec === "none" && f.acodec !== "none")
          .sort((a, b) => (b.filesize || b.filesize_approx || 0) - (a.filesize || a.filesize_approx || 0));
        if (audioOnly.length) {
          return resolve({
            url: "/petros-download/api/media?url=" + encodeURIComponent(audioOnly[0].url),
            direct: audioOnly[0].url,
            filename: `${title}.${audioOnly[0].ext || "m4a"}`,
          });
        }
        reject(new Error("yt-dlp returned no downloadable format"));
      },
    );
  });
}

async function resolveAny(target, wantAi) {
  const host = new URL(target).hostname.toLowerCase();
  if (/(^|\.)(youtube\.com|youtu\.be)$/i.test(host)) return resolveWithYtdlp(target);
  if (/(^|\.)filekeeper\.net$/.test(host) && !wantAi) return resolveFilekeeper(target);
  if (/(^|\.)top2download\.biz$/i.test(host)) return resolveTop2Download(target);
  if (/(^|\.)pspkg\.com$/i.test(host)) return resolvePspkg(target);
  try {
    const known = await resolveKnownHost(target);
    if (known && known.url) {
      const direct = await probeDirect(known.url);
      if (direct) {
        return fileResult(direct, known.filename || nameFromDirect(direct, fileNameFromPage("", target)), known.mirrors);
      }
    }
  } catch {}
  let pageError = null;
  try {
    return await resolveDownloadPage(target, wantAi);
  } catch (error) {
    pageError = error;
  }
  if (!wantAi) {
    try {
      return await resolveWithYtdlp(target, 45000);
    } catch {}
  }
  throw pageError;
}

// ------------------------------------------------------------- deep research
// The deep-research loop of https://github.com/dzhng/deep-research (MIT, cloned
// beside this project as deep-research/) adapted to finding files, with no
// extra dependencies: the visitor's words become several search queries
// (breadth), each query is searched on Archive.org and on the web, every hit is
// read for a real file a ranged request confirms, what was found steers the
// next round (depth), and the files are then ranked by how well they answer the
// request. The Petros AI gateway plans the queries and orders the shortlist
// when it answers; every step has a plain fallback, so research still works
// without it. Setting FIRECRAWL_KEY adds Firecrawl's search as a source.
const RESEARCH_DEADLINE_MS = Number(process.env.PETROS_RESEARCH_DEADLINE_MS || 70000);
const FIRECRAWL_KEY = process.env.FIRECRAWL_KEY || process.env.FIRECRAWL_API_KEY || "";
const FILE_EXT = /\.(zip|rar|7z|tar|gz|bz2|xz|zst|iso|img|apk|exe|msi|deb|rpm|dmg|ipa|mp4|mkv|avi|mov|webm|mp3|flac|wav|ogg|m4a|pdf|epub|mobi|cbz|cbr|bin|torrent)$/i;
const RESEARCH_STOP = new Set([
  "the", "and", "for", "with", "from", "that", "this", "are", "was", "not", "you", "all", "http", "https",
  "www", "com", "download", "free", "best", "full", "file", "files", "دارد", "برای", "این", "آن", "یک", "از",
  "به", "در", "را", "که", "با", "همه", "می", "های", "است", "شد",
]);

function humanSize(bytes) {
  const size = Number(bytes) || 0;
  if (size < 1024) return size + " B";
  const units = ["KB", "MB", "GB", "TB"];
  let value = size / 1024;
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit += 1;
  }
  return (value >= 10 ? Math.round(value) : value.toFixed(1)) + " " + units[unit];
}

function researchWords(text) {
  const words = String(text || "").toLowerCase().split(/[^\p{L}\p{N}]+/u).filter(Boolean);
  return [...new Set(words.filter((word) => word.length >= 2 && !RESEARCH_STOP.has(word)))];
}

// The FMHY source: every link on the wiki pages of https://fmhy.net, built by
// deploy/build-fmhy-index.js and installed beside server.js as fmhy-links.json.
// Each link keeps its address, the text it is shown with, the page it was found
// on and a lowercase copy of both for matching. Read once and kept in memory.
let fmhyCache = null;
function fmhyIndex() {
  if (fmhyCache) return fmhyCache;
  let parsed = null;
  try {
    parsed = JSON.parse(fs.readFileSync(FMHY_FILE, "utf8"));
  } catch {}
  const links = (parsed && Array.isArray(parsed.links) ? parsed.links : [])
    .map((link) => {
      if (!link || typeof link.u !== "string" || !/^https?:\/\//i.test(link.u)) return null;
      let host = "";
      try {
        host = new URL(link.u).hostname.toLowerCase().replace(/^www\./, "");
      } catch {
        return null;
      }
      const title = String(link.t || "").slice(0, 140);
      const section = String(link.s || "").slice(0, 90);
      return { u: link.u, t: title, s: section, p: String(link.p || ""), host, h: (link.u + " " + title + " " + section + " " + String(link.p || "")).toLowerCase() };
    })
    .filter(Boolean);
  const listed = parsed && Array.isArray(parsed.hosts) ? parsed.hosts : links.map((link) => link.host);
  fmhyCache = {
    generatedAt: Number(parsed && parsed.generatedAt) || 0,
    pages: Number(parsed && parsed.pages) || 0,
    links,
    hosts: new Set(listed.map((host) => String(host).toLowerCase().replace(/^www\./, ""))),
  };
  return fmhyCache;
}

function isFmhyHost(host) {
  const clean = String(host || "").toLowerCase().replace(/^www\./, "");
  if (!clean) return false;
  if (fmhyIndex().hosts.has(clean)) return true;
  return FMHY_HOSTS.some(([entry]) => clean === entry || clean.endsWith("." + entry));
}

// Words that appear in half the wiki's video links ("4K", "1080p", "movie",
// a year) say nothing about which link answers the request, so the FMHY
// matching looks only at the words that narrow it.
const FMHY_GENERIC = new Set([
  "movie", "movies", "film", "films", "video", "videos", "series", "show", "shows", "download", "downloads",
  "free", "best", "full", "new", "good", "quality", "high", "1080p", "720p", "2160p", "2160", "4k", "uhd",
  "bluray", "blu-ray", "bdrip", "brrip", "webrip", "web-dl", "webdl", "hdtv", "dvdrip", "x264", "x265",
  "hevc", "remux", "dual", "audio", "dubbed", "with", "for", "and", "the", "from", "2023", "2024", "2025",
  "2026",
]);
function fmhyWords(text) {
  const words = researchWords(text);
  const narrow = words.filter((word) => !FMHY_GENERIC.has(word) && !/^\d+$/.test(word) && word.length >= 3);
  return narrow.length ? narrow : [];
}

// The fmhy.net links that share the most words with the request; links already
// pointing at a file count extra, so the site's own listing is searched in
// every research round beside Archive.org and the web. A section heading ("ROM
// Sites", "Emulators", "Iconic Sites" …) matches the whole list under it even
// when the words are not in the link's own title.
function fmhyMatches(query, limit) {
  const index = fmhyIndex();
  const words = fmhyWords(query);
  if (!index.links.length || !words.length) return [];
  const scored = [];
  for (const link of index.links) {
    let matched = 0;
    for (const word of words) {
      if ((link.t + " " + link.u).toLowerCase().includes(word)) matched += 1;
      else if ((link.s + " " + link.p).toLowerCase().includes(word)) matched += 0.7;
    }
    if (!matched) continue;
    let score = matched / words.length;
    if (FILE_EXT.test(link.u.split("?")[0])) score += 0.35;
    if (link.t) score += 0.05;
    scored.push({ link, score });
  }
  scored.sort((a, b) => b.score - a.score);
  return scored.slice(0, limit).map((row) => row.link);
}

// The FMHY hosts whose listed pages mention the request the most: the research
// looks inside them with site: queries, so a resource the site lists is reached
// even when a general search would not surface it.
function fmhySiteQueries(query, limit) {
  const index = fmhyIndex();
  const words = fmhyWords(query);
  if (!index.links.length || !words.length) return [];
  const scores = new Map();
  for (const link of index.links) {
    let matched = 0;
    for (const word of words) if (link.h.includes(word)) matched += 1;
    if (!matched) continue;
    scores.set(link.host, (scores.get(link.host) || 0) + matched);
  }
  const fixed = new Set(["github.com", "sourceforge.net", "archive.org"]);
  return [...scores.entries()]
    .filter(([host]) => !fixed.has(host))
    .sort((a, b) => b[1] - a[1])
    .slice(0, limit)
    .map(([host]) => "site:" + host + " " + query);
}

// The hosts fmhy.net lists under the sections for the kind of file asked for
// (repack and game-download sites for a game, video sites for a film …): a
// site: query inside them reaches the download page of a file that no archive
// carries, and that page is then opened for its links.
function fmhyIntentHosts(exts, limit) {
  const index = fmhyIndex();
  const out = [];
  const seen = new Set();
  const wantPages = exts.has("iso")
    ? /^\/(gaming|downloading|torrenting|gaming-tools)/i
    : exts.has("mp4") || exts.has("mkv")
      ? /^\/video/i
      : exts.has("pdf") || exts.has("epub")
        ? /^\/reading/i
        : exts.has("mp3")
          ? /^\/audio/i
          : /^\/(downloading|file-tools|system-tools)/i;
  // The order of the sections on the page says how close each list is to the
  // file asked for: repacks, then game downloads, then console ROM sites. For
  // a film the wiki's own "Download Sites" (DDL) list comes first, streaming
  // sites last: a stream is not a file to download.
  const film = isFilmIntent(exts);
  const sectionRank = (section) => {
    const s = String(section || "");
    if (exts.has("iso")) {
      if (/repack/i.test(s)) return 4;
      if (/download games/i.test(s)) return 3;
      if (/(playstation|nintendo)\s+roms|rom sites/i.test(s)) return 2;
      if (/torrent|direct download/i.test(s)) return 1;
      return 0;
    }
    if (film) {
      if (/download sites?|direct download|ddl|movie download/i.test(s)) return 4;
      if (/download/i.test(s)) return 3;
      if (/torrent/i.test(s)) return 2;
      if (/stream|watch/i.test(s)) return 1;
      return /site|directory|index|tool/i.test(s) ? 1 : 0;
    }
    if (/download|direct|stream/i.test(s)) return 2;
    return /site|directory|index|tool/i.test(s) ? 1 : 0;
  };
  const ranked = [];
  for (const link of index.links) {
    if (!wantPages.test(link.p || "")) continue;
    if (!link.host) continue;
    const titled = String(link.t || "").toLowerCase() + " " + String(link.u || "").toLowerCase();
    let rank = sectionRank(link.s);
    if (exts.has("iso")) {
      if (/repack/.test(titled)) rank = Math.max(rank, 4);
      else if (/\broms?\b/.test(titled)) rank = Math.max(rank, 2);
      else if (/\bgames?\b/.test(titled)) rank = Math.max(rank, 3);
    }
    if (film) {
      if (/\b(ddl|ddlbase|psarips|pahe|vegamovies|hdhub4u|katmoviehd|4khdhub|mkvbase|olamovies|moviesdrive|hdencode|downloadhub|filmgo|extramovies|mlwbd|rapidmoviez|tfpdl|uhdmovies|xdmovies|moviesmod|best-moviez|moviesnipipay)\b/.test(titled)) rank = Math.max(rank, 4);
      else if (/torrent/.test(titled)) rank = Math.max(rank, 3);
    }
    if (!rank) continue;
    ranked.push({ host: link.host, rank });
  }
  ranked.sort((a, b) => b.rank - a.rank);
  const picked = [];
  const passes = [{ min: 4, max: 2 }, { min: 2, max: 1 }, { min: 1, max: limit }];
  for (const pass of passes) {
    let taken = 0;
    for (const item of ranked) {
      if (taken >= pass.max || out.length >= limit) break;
      if (item.rank < pass.min || item.rank >= (pass.min === 2 ? 4 : 99)) continue;
      if (seen.has(item.host)) continue;
      if (/^(github\.com|sourceforge\.net|archive\.org|google\.com|youtube\.com|twitter\.com|x\.com|reddit\.com|discord\.gg|virustotal\.com|tria\.ge|rentry\.co|greasyfork\.org|cobalt\.directory|t\.me|telegram\.dog|telegram\.me|paste\.to|notebin\.de)$/i.test(item.host)) continue;
      seen.add(item.host);
      out.push(item.host);
      taken += 1;
    }
  }
  return out.slice(0, limit);
}

// The kind of file the words ask for (a film, a game, a book, music, a program
// or a system image) and the queries that name that kind of file outright.
function intentQueries(query) {
  const q = String(query || "").trim();
  const lower = q.toLowerCase();
  if (!q) return [];
  const groups = [
    [/(game|rom|playstation|xbox|nintendo|steam|repack|\bgta\b|\biso\b|ps[1-5]\b|switch|sega|atari|emulator|بازی)/i, ["iso", "pc"]],
    [/(movie|film|video|series|فیلم|سریال|1080p|720p|2160p|4k|uhd|blu-?ray|bdrip|brrip|web-?dl|webrip|hdtv|remux|x264|x265|hevc|dual.?audio|dubbed)/i, ["mkv", "1080p", "bluray"]],
    [/(book|ebook|pdf|manual|magazine|کتاب|مجله)/i, ["pdf", "epub"]],
    [/(music|album|song|soundtrack|آهنگ|موسیقی)/i, ["mp3", "flac"]],
    [/(app|software|program|apk|برنامه|نرم.?افزار)/i, ["apk", "setup"]],
    [/(linux|ubuntu|debian|windows|distro|سیستم.?عامل)/i, ["iso", "download"]],
  ];
  for (const [pattern, suffixes] of groups) {
    // A suffix the query already carries ("… 1080p") is not added twice.
    if (pattern.test(q)) return suffixes.filter((suffix) => !lower.includes(suffix)).map((suffix) => q + " " + suffix);
  }
  return [];
}

// What kind of file the words ask for: a film, a game, a book, music, a program
// or a system image. A matching extension is worth extra points in the ranking.
// A resolution or a release tag ("1080p", "BluRay", "WEB-DL") already says the
// request is for a film even when the word "movie" is not in it.
const FILM_QUERY = /(movie|film|video|clip|episode|series|فیلم|سریال|ویدیو|انیمیشن|1080p|720p|2160p|2160|4k|uhd|blu-?ray|bdrip|brrip|web-?dl|webrip|web-rip|hdtv|dvdrip|remux|x264|x265|hevc|h\.?26[45]|dual.?audio|dubbed)/i;
function wantedExts(query) {
  const q = String(query || "").toLowerCase();
  const groups = [
    [FILM_QUERY, ["mp4", "mkv", "avi", "mov", "webm"]],
    [/(game|rom|playstation|xbox|nintendo|steam|repack|\bgta\b|\biso\b|ps[1-5]\b|switch|sega|atari|emulator|بازی)/i, ["iso", "zip", "rar", "7z", "bin", "chd"]],
    [/(book|ebook|pdf|manual|magazine|کتاب|مجله|راهنما)/, ["pdf", "epub", "mobi", "cbz", "cbr"]],
    [/(music|song|album|soundtrack|آهنگ|موسیقی|آلبوم)/, ["mp3", "flac", "wav", "ogg", "m4a"]],
    [/(app|software|program|installer|apk|برنامه|نرم.?افزار)/, ["apk", "exe", "msi", "dmg", "deb", "rpm", "zip"]],
    [/(linux|ubuntu|debian|windows|distro|سیستم.?عامل|ایزو)/, ["iso", "img", "tar", "gz", "xz", "zip"]],
  ];
  const out = new Set();
  for (const [pattern, exts] of groups) if (pattern.test(q)) for (const ext of exts) out.add(ext);
  return out;
}

// True when the request asks for a film or an episode rather than a game image.
function isFilmIntent(exts) {
  return Boolean(exts) && !exts.has("iso") && (exts.has("mp4") || exts.has("mkv") || exts.has("avi") || exts.has("mov") || exts.has("webm"));
}

// How well a file answers the request. Words are weighted by how much they
// narrow the search (a long word like "kickstart" says more than "rom"), the
// whole phrase in order counts extra, and a file that matches only the minor
// words (a version number shared with something else) is held well below one
// that matches the main words.
function scoreCandidate(candidate, words, exts) {
  const haystack = ((candidate.title || "") + " " + (candidate.name || "")).toLowerCase();
  const ext = ((/\.([a-z0-9]{2,8})$/i.exec(candidate.name || "") || [])[1] || "").toLowerCase();
  const longest = [...words].sort((a, b) => b.length - a.length).slice(0, Math.min(2, words.length));
  const phrase = words.join(" ");
  // Very short words ("vi", "pc", "2") appear inside almost anything, so they
  // carry little weight and a two-word query only counts fully when the pair
  // is there in order.
  let totalWeight = 0;
  let matchedWeight = 0;
  let mainMatched = 0;
  for (const word of words) {
    const weight = word.length >= 4 ? 1 + Math.min(1.5, word.length / 8) : 0.35;
    totalWeight += weight;
    if (haystack.includes(word)) {
      matchedWeight += weight;
      if (longest.includes(word)) mainMatched += 1;
    }
  }
  let score = totalWeight > 0 ? (matchedWeight / totalWeight) * 60 : 0;
  if (words.length && matchedWeight === totalWeight) score += 10;
  if (words.length > 1 && haystack.includes(phrase)) score += 25;
  else if (words.length === 2) score *= 0.6;
  if (longest.length && mainMatched === 0) score *= 0.45;
  if (ext && exts.has(ext)) score += 18;
  // A game asked for is the game, not the trailer about it; a film is the film,
  // not its soundtrack.
  const gameIntent = exts.has("iso");
  if (gameIntent && /(trailer|teaser|leak|soundtrack|wallpaper|gameplay|walkthrough|review|ost\b|theme|radio|album|benchmark)/i.test(haystack)) score -= 18;
  if (gameIntent && candidate.size > 100 * 1024 * 1024 && ext !== "iso" && /\.(zip|rar|7z)$/i.test(candidate.name || "")) score += 6;
  if (gameIntent && candidate.size > 0 && candidate.size < 1024 * 1024) score -= 12;
  // A film asked for is the film in the quality named, not its trailer, not a
  // CAM recording, not a .torrent of it, and not an older film with the same
  // title from another year.
  if (!gameIntent && isFilmIntent(exts)) {
    const asked = words.join(" ");
    if (/(trailer|teaser|sample|clip|interview|featurette|behind the scenes|first look|recap|review|reaction|soundtrack|ost\b|theme|poster|wallpaper|promo)/i.test(haystack)) score -= 20;
    if (/\.torrent$/i.test(candidate.name || "")) score -= 22;
    if (/(^|[^a-z])(cam|camrip|hdcam|hdts|telesync|hdtc)([^a-z]|$)/i.test(haystack)) score -= 8;
    if (/(bluray|blu-ray|bdrip|brrip|web-?dl|webrip|remux|hevc|x265|h\.?265|2160p|1080p)/i.test(haystack)) score += 6;
    const bytes = Number(candidate.size) || 0;
    if (bytes > 0 && bytes < 40 * 1024 * 1024) score -= 20;
    else if (bytes > 0 && bytes < 180 * 1024 * 1024) score -= 6;
    else if (bytes > 450 * 1024 * 1024) score += 4;
    const askedYear = ((/(?:19|20)\d{2}/.exec(asked) || [])[0] || "");
    if (askedYear) {
      if (haystack.includes(askedYear)) score += 12;
      else if (/(?:19|20)\d{2}/.test(haystack)) score -= 10;
    }
    const askedRes = ((/(2160p|1080p|720p|480p|4k)/i.exec(asked) || [])[0] || "").toLowerCase();
    if (askedRes) {
      const same = askedRes === "4k" ? /(2160p|4k)/i : new RegExp(askedRes, "i");
      if (same.test(haystack)) score += 8;
      else if (/(480p|720p|1080p|2160p)/i.test(haystack)) score -= 4;
    }
  }
  if (/\.torrent$/i.test(candidate.name || "")) score -= 4;
  if (candidate.downloads > 0) score += Math.min(8, Math.log10(candidate.downloads + 1) * 2);
  if (candidate.verified) score += 8;
  if (candidate.trusted) score += 4;
  if (candidate.fmhy) score += 10;
  if (candidate.size > 0) score += 2;
  if (/(sample|trailer|screenshot|\.nfo|\.txt|cover)/i.test(candidate.name || "")) score -= 12;
  if (/(^|[/_.-])(part\s*\d+|cd\s*\d+)([/_.-]|$)/i.test(candidate.name || "")) score -= 3;
  return Math.round(score * 10) / 10;
}

function describeCandidate(candidate, words) {
  const haystack = ((candidate.title || "") + " " + (candidate.name || "")).toLowerCase();
  const matched = words.filter((word) => haystack.includes(word)).length;
  const parts = [];
  if (words.length) parts.push(matched + "/" + words.length + " words");
  if (candidate.size > 0) parts.push(humanSize(candidate.size));
  if (candidate.host) parts.push(candidate.host);
  return parts.join(" · ");
}

// Archive.org matches every word it is given, so a long sentence misses much:
// beside the query as planned, the same words without filler and without
// version numbers are asked too (a revision number that is only in the file's
// own numbering keeps an item out of reach otherwise).
const ARCHIVE_FILLER = new Set(["download", "free", "best", "full", "online", "search", "get", "file", "files", "torrent", "direct", "link", "links"]);
// Words that describe the kind of file, not which film it is: they are kept
// out of the title-scoped archive.org query for a film request.
const FILM_TITLE_FILLER = new Set([
  "movie", "movies", "film", "films", "series", "video", "videos", "clip", "clips", "episode", "episodes",
  "1080p", "720p", "2160p", "2160", "480p", "4k", "uhd", "bluray", "blu-ray", "bdrip", "brrip", "web-dl",
  "webdl", "webrip", "hdtv", "dvdrip", "remux", "x264", "x265", "hevc", "h264", "h265", "dual", "audio",
  "dubbed", "good", "quality", "high", "new", "latest",
]);
function archiveQueries(query, exts) {
  const words = String(query || "").split(/\s+/).filter(Boolean);
  const compact = words.filter((word) => !ARCHIVE_FILLER.has(word.toLowerCase()));
  const withoutVersion = compact.filter((word) => !/^v?\d+(\.\d+)*$/i.test(word));
  const out = [String(query || "").trim()];
  if (compact.length >= 2 && compact.join(" ") !== out[0]) out.push(compact.join(" "));
  if (withoutVersion.length >= 2 && !out.includes(withoutVersion.join(" "))) out.push(withoutVersion.join(" "));
  // Archive.org matches every word in the whole document, so a film request
  // ("Superman 2025 1080p") is answered with reviews and podcasts. The title is
  // asked for directly, which is where the film's own upload is listed.
  if (isFilmIntent(exts)) {
    const titleWords = words
      .map((word) => word.toLowerCase().replace(/[^\p{L}\p{N}]+/gu, ""))
      .filter((word) => word.length >= 3 && !FILM_TITLE_FILLER.has(word));
    const latin = titleWords.filter((word) => /^[a-z0-9]+$/.test(word)).slice(0, 4);
    if (latin.length) {
      const scoped = latin.map((word) => "title:(" + word + ")").join(" AND ") + " AND mediatype:(movies)";
      if (!out.includes(scoped)) out.push(scoped);
    }
  }
  return [...new Set(out)].slice(0, 4);
}

// How likely an archive.org search result is the file itself: a release-looking
// title with the year asked for is read properly, a review or a podcast is not.
function archiveDocScore(doc, words) {
  const title = String(doc.title || "").toLowerCase();
  let score = 0;
  for (const word of words) if (word.length >= 3 && title.includes(word)) score += 2;
  const asked = words.join(" ");
  const askedYear = ((/(?:19|20)\d{2}/.exec(asked) || [])[0] || "");
  if (askedYear) {
    if (title.includes(askedYear)) score += 6;
    else if (/(?:19|20)\d{2}/.test(title)) score -= 3;
  }
  if (/(1080p|720p|2160p|bluray|blu-ray|web-?dl|webrip|bdrip|x264|x265|hevc|remux)/i.test(title)) score += 4;
  if (/(trailer|teaser|review|podcast|interview|reaction|clip|sample|soundtrack|poster|behind|explained|scene)/i.test(title)) score -= 5;
  if (/\.torrent$/i.test(title)) score -= 4;
  if (Number(doc.size) > 300 * 1024 * 1024) score += 3;
  return score;
}

async function archiveSearch(query, limit) {
  const target =
    "https://archive.org/advancedsearch.php?q=" +
    encodeURIComponent(query) +
    "&fl[]=identifier&fl[]=title&fl[]=downloads&fl[]=mediatype&fl[]=item_size&rows=" +
    limit +
    "&page=1&output=json";
  try {
    const response = await request(target, { headers: { "User-Agent": BROWSER_UA } });
    if (response.status !== 200) return [];
    const docs = ((JSON.parse(response.body).response || {}).docs || []).slice(0, limit);
    return docs
      .map((doc) => ({
        identifier: String(doc.identifier || ""),
        title: Array.isArray(doc.title) ? doc.title.join(" ") : String(doc.title || doc.identifier || ""),
        downloads: Number(doc.downloads) || 0,
        size: Number(doc.item_size) || 0,
        mediatype: String(doc.mediatype || ""),
      }))
      .filter((item) => item.identifier);
  } catch {
    return [];
  }
}

// One archive.org item's metadata is asked for once and kept for ten minutes:
// the same item turns up in several of a round's queries.
const archiveMetaCache = new Map();
async function archiveMetadata(identifier) {
  const cached = archiveMetaCache.get(identifier);
  if (cached && Date.now() - cached.at < 10 * 60 * 1000) return cached.json;
  try {
    const meta = await request("https://archive.org/metadata/" + encodeURIComponent(identifier), {
      headers: { "User-Agent": BROWSER_UA },
    });
    if (meta.status !== 200) return null;
    const json = JSON.parse(meta.body);
    archiveMetaCache.set(identifier, { at: Date.now(), json });
    if (archiveMetaCache.size > 200) {
      const oldest = [...archiveMetaCache.entries()].sort((a, b) => a[1].at - b[1].at)[0];
      if (oldest) archiveMetaCache.delete(oldest[0]);
    }
    return json;
  } catch {
    return null;
  }
}

async function archiveCandidates(item, words, exts) {
  const out = [];
  try {
    const json = await archiveMetadata(item.identifier);
    if (!json) return out;
    const metaTitle = json.metadata && json.metadata.title;
    const title = Array.isArray(metaTitle) ? metaTitle.join(" ") : String(metaTitle || item.title || item.identifier);
    for (const file of Array.isArray(json.files) ? json.files : []) {
      const name = String((file && file.name) || "");
      const size = Number(file && file.size) || 0;
      if (!name || !(size > 0) || !FILE_EXT.test(name)) continue;
      const candidate = {
        title: title || name,
        name,
        direct: "https://archive.org/download/" + encodeURIComponent(item.identifier) + "/" + encodeURIComponent(name),
        size,
        host: "archive.org",
        source: "archive.org",
        downloads: item.downloads,
        trusted: true,
      };
      candidate.score = scoreCandidate(candidate, words, exts);
      out.push(candidate);
    }
  } catch {}
  out.sort((a, b) => b.score - a.score);
  return out.slice(0, 3);
}

// Web search without an API key: the no-JavaScript result pages of the search
// engines. Each is fetched with a browser's user agent, redirects are followed
// and the anchors are read without depending on the order of their attributes
// (DuckDuckGo puts its result links behind a uddg redirect param that has to be
// decoded back to the real address). What happened on the last searches is kept
// in webLog, which /web reports so a source that stops answering says why.
const webLog = [];

function decodeEntities(text) {
  return String(text || "")
    .replace(/&amp;/g, "&")
    .replace(/&#38;/g, "&")
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&quot;/g, '"')
    .replace(/&#39;|&apos;/g, "'")
    .replace(/&nbsp;/g, " ");
}

function anchorAttr(attrs, name) {
  const match = new RegExp('(?:^|\\s)' + name + '\\s*=\\s*["\']([^"\']*)["\']', "i").exec(attrs || "");
  return match ? match[1] : "";
}

function searchAnchors(html) {
  const out = [];
  const re = /<a\b([^>]*)>([\s\S]*?)<\/a>/gi;
  let match;
  while ((match = re.exec(html))) {
    const href = anchorAttr(match[1], "href") || anchorAttr(match[1], "data-href");
    if (!href) continue;
    const text = decodeEntities(String(match[2]).replace(/<[^>]+>/g, " ")).replace(/\s+/g, " ").trim();
    if (!text) continue;
    out.push({ href, cls: anchorAttr(match[1], "class"), text });
  }
  return out;
}

function engineHits(engine, html) {
  const hits = [];
  const seen = new Set();
  const push = (rawHref, title) => {
    let link = String(rawHref || "").replace(/&amp;/g, "&").trim();
    if (!link) return false;
    if (link.startsWith("//")) link = "https:" + link;
    const wrapped = /[?&]uddg=([^&]+)/.exec(link);
    if (wrapped) {
      try {
        link = decodeURIComponent(wrapped[1]);
      } catch {
        return false;
      }
    }
    link = decodeBingUrl(decodeYahooUrl(link));
    if (!/^https?:\/\//i.test(link)) return false;
    let host = "";
    try {
      host = new URL(link).hostname.toLowerCase();
    } catch {
      return false;
    }
    if (!host || /(^|\.)(bing\.com|yahoo\.com|mojeek\.com|duckduckgo\.com|microsoft\.com|msn\.com|brave\.com|ecosia\.org|startpage\.com|marginalia\.nu|searx\.be|google\.com|gstatic\.com)$/i.test(host)) return false;
    const text = decodeEntities(String(title || "").replace(/<[^>]+>/g, " ")).replace(/\s+/g, " ").trim();
    if (!text || text.length < 3 || seen.has(link)) return false;
    seen.add(link);
    hits.push({ url: link, title: text.slice(0, 140) });
    return true;
  };
  const blocks = (marker) => html.split(marker).slice(1).map((part) => part.slice(0, 5000));
  // One result per block. The anchors of the block are tried best first — a
  // site link (Bing's tilk) or an absolute address, with a title rather than a
  // URL as its text — and the first that turns into a real outside link wins.
  const pick = (block) => {
    const anchors = searchAnchors(block).filter(
      (anchor) => anchor.href && anchor.href !== "#" && !/(^|\s)(trgr_icon|acf-link__link|mc_vtvc_link)(\s|$)/.test(anchor.cls),
    );
    const rank = (anchor) => {
      let score = 0;
      const text = anchor.text.trim();
      if (/https?:\/\//.test(text)) score -= 2;
      else if (text.length >= 8 && text.length <= 120) score += 2;
      if (/^[\w-]+(\.[\w-]+)+$/.test(text)) score -= 1;
      if (/(^|\s)tilk(\s|$)/.test(anchor.cls)) score += 1;
      if (/^https?:\/\//i.test(anchor.href) || /[?&]u=a1/.test(anchor.href) || /^\//.test(anchor.href)) score += 1;
      return score;
    };
    for (const anchor of anchors.sort((a, b) => rank(b) - rank(a))) {
      const title = anchor.text.replace(/https?:\/\/\S+/, " ").replace(/\s*›.*$/, "").trim() || anchor.text;
      const before = hits.length;
      push(anchor.href, title);
      if (hits.length > before) return true;
    }
    return false;
  };
  if (engine === "bing") {
    for (const block of blocks(/<li[^>]*class="[^"]*b_algo[^"]*"[^>]*>/i)) pick(block);
    return hits;
  }
  if (engine === "yahoo") {
    for (const block of blocks(/<div[^>]*class="[^"]*algo[^"]*"[^>]*>/i)) pick(block);
    return hits;
  }
  if (engine === "mojeek") {
    for (const anchor of searchAnchors(html)) {
      if (/(^|\s)(ob|title)(\s|$)/.test(anchor.cls)) push(anchor.href, anchor.text);
    }
    return hits;
  }
  for (const anchor of searchAnchors(html)) {
    if (/[?&]uddg=/.test(anchor.href) || /(^|\s)(result__a|result-link)(\s|$)/.test(anchor.cls)) {
      push(anchor.href, anchor.text);
    }
  }
  return hits;
}

// When a result page's markup does not match what the engine used to serve,
// its outside links with a real title are still results.
function genericHits(html) {
  const hits = [];
  const seen = new Set();
  for (const anchor of searchAnchors(html)) {
    if (anchor.text.length < 14) continue;
    let link = anchor.href.replace(/&amp;/g, "&").trim();
    if (link.startsWith("//")) link = "https:" + link;
    link = decodeBingUrl(decodeYahooUrl(link));
    if (!/^https?:\/\//i.test(link)) continue;
    let host = "";
    try {
      host = new URL(link).hostname.toLowerCase();
    } catch {
      continue;
    }
    if (!host || /(^|\.)(bing\.com|yahoo\.com|mojeek\.com|duckduckgo\.com|microsoft\.com|msn\.com|brave\.com|ecosia\.org|startpage\.com|marginalia\.nu|searx\.be|google\.com|gstatic\.com)$/i.test(host)) continue;
    if (seen.has(link)) continue;
    seen.add(link);
    hits.push({ url: link, title: anchor.text.slice(0, 140) });
    if (hits.length >= 8) break;
  }
  return hits;
}

function decodeBingUrl(link) {
  const match = /[?&]u=a1([^&]+)/.exec(link || "");
  if (!match) return link;
  try {
    const base = match[1].replace(/-/g, "+").replace(/_/g, "/");
    const padded = base + "=".repeat((4 - (base.length % 4)) % 4);
    const decoded = Buffer.from(padded, "base64").toString("utf8");
    return /^https?:\/\//i.test(decoded) ? decoded : link;
  } catch {
    return link;
  }
}

function decodeYahooUrl(link) {
  if (!/search\.yahoo\.com/i.test(link || "")) return link;
  const match = /\/RU=([^/]+)\//.exec(link);
  if (!match) return link;
  try {
    const decoded = decodeURIComponent(match[1]);
    return /^https?:\/\//i.test(decoded) ? decoded : link;
  } catch {
    return link;
  }
}

async function searchPage(target) {
  let current = target;
  for (let hop = 0; hop < 3; hop += 1) {
    const response = await withTimeout(
      request(current, {
        headers: {
          "User-Agent": BROWSER_UA,
          Accept: "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
          "Accept-Language": "en-US,en;q=0.9",
        },
      }),
      6500,
      null,
    );
    if (!response) return { status: 0, body: "", url: current };
    if ([301, 302, 303, 307, 308].includes(response.status) && response.headers.location) {
      const next = locationFrom(response.headers.location, current);
      if (!next) return { status: response.status, body: "", url: current };
      current = next;
      continue;
    }
    return { status: response.status, body: response.body || "", url: current };
  }
  return { status: 0, body: "", url: current };
}

async function webSearch(query, limit, only) {
  const results = [];
  const seen = new Set();
  // Bing and Yahoo answer from the server's region; Mojeek and the DuckDuckGo
  // pages are tried after them when a query still needs results.
  const engines = [
    ["bing", "https://www.bing.com/search?q=" + encodeURIComponent(query) + "&mkt=en-US&setlang=en"],
    ["google", "https://www.google.com/search?q=" + encodeURIComponent(query) + "&num=10&hl=en"],
    ["yahoo", "https://search.yahoo.com/search?p=" + encodeURIComponent(query)],
    ["mojeek", "https://www.mojeek.com/search?q=" + encodeURIComponent(query)],
    ["brave", "https://search.brave.com/search?q=" + encodeURIComponent(query)],
    ["ecosia", "https://www.ecosia.org/search?q=" + encodeURIComponent(query)],
    ["marginalia", "https://search.marginalia.nu/search?query=" + encodeURIComponent(query)],
    ["searx", "https://searx.be/search?q=" + encodeURIComponent(query)],
    ["ddg", "https://html.duckduckgo.com/html/?q=" + encodeURIComponent(query)],
    ["lite", "https://lite.duckduckgo.com/lite/?q=" + encodeURIComponent(query)],
  ].filter(([engine]) => !only || only.split(",").includes(engine));
  const started = Date.now();
  for (const [engine, url] of engines) {
    if (results.length >= limit || Date.now() - started > 15000) break;
    const page = await searchPage(url);
    let hits = page.status === 200 && page.body ? engineHits(engine, page.body) : [];
    if (!hits.length && page.status === 200 && page.body) hits = genericHits(page.body);
    webLog.push({
      at: Date.now(),
      engine,
      query: query.slice(0, 60),
      status: page.status,
      url: page.url.slice(0, 140),
      title: decodeEntities(((/<title[^>]*>([\s\S]*?)<\/title>/i.exec(page.body) || [])[1] || "").trim()).slice(0, 80),
      bytes: page.body.length,
      hits: hits.length,
      samples: hits.length
        ? hits.slice(0, 3).map((hit) => ({ t: hit.title.slice(0, 36), h: hit.url.slice(0, 50) }))
        : searchAnchors(page.body)
            .filter((anchor) => anchor.text.length > 10)
            .slice(0, 5)
            .map((anchor) => ({ c: anchor.cls.slice(0, 18), t: anchor.text.slice(0, 36), h: anchor.href.slice(0, 48) })),
    });
    if (webLog.length > 24) webLog.splice(0, webLog.length - 24);
    for (const hit of hits) {
      if (results.length >= limit) break;
      if (seen.has(hit.url)) continue;
      seen.add(hit.url);
      results.push(hit);
    }
  }
  return results;
}

async function firecrawlSearch(query, limit) {
  if (!FIRECRAWL_KEY) return [];
  try {
    const response = await request("https://api.firecrawl.dev/v1/search", {
      method: "POST",
      headers: { "Content-Type": "application/json", Authorization: "Bearer " + FIRECRAWL_KEY, "User-Agent": BROWSER_UA },
      body: JSON.stringify({ query, limit, timeout: 15000 }),
    });
    if (response.status >= 400) return [];
    const payload = JSON.parse(response.body);
    return (Array.isArray(payload.data) ? payload.data : [])
      .map((item) => ({ url: String(item.url || ""), title: String(item.title || item.url || "") }))
      .filter((item) => /^https?:\/\//i.test(item.url));
  } catch {
    return [];
  }
}

function withTimeout(promise, ms, fallback) {
  return Promise.race([promise, new Promise((done) => setTimeout(() => done(fallback), ms))]).catch(() => fallback);
}

async function candidateFromHit(hit, words, exts) {
  let host = "";
  try {
    host = new URL(hit.url).hostname.toLowerCase().replace(/^www\./, "");
  } catch {
    return null;
  }
  if (host === "archive.org") return null;
  const trusted = isFmhyHost(host);
  let direct = rewrittenDirect(hit.url);
  if (!direct && FILE_EXT.test(hit.url.split("?")[0])) direct = hit.url;
  if (!direct && trusted) {
    try {
      const known = await withTimeout(resolveKnownHost(hit.url), 8000, null);
      if (known && known.url) direct = known.url;
    } catch {}
  }
  if (!direct) return null;
  const good = await withTimeout(probeDirect(direct), 9000, "");
  if (!good) return null;
  const name = nameFromDirect(good, "");
  if (!name || !FILE_EXT.test(name)) return null;
  const candidate = {
    title: hit.title || name,
    name,
    direct: good,
    size: 0,
    host: siteFor(host).site || host,
    source: "web",
    downloads: 0,
    trusted,
    verified: true,
  };
  candidate.score = scoreCandidate(candidate, words, exts);
  return candidate;
}

// A download page fmhy.net lists (a repack or game-download site) is opened and
// its links are read: a direct file link, a .torrent the page offers, or a link
// to a file host the resolver knows is turned into a file candidate. A page is
// opened once per research run; the whole crawl is capped so a round stays fast.
const openedPages = new Set();
const FILE_HOST_LINK = /(^|\.)(pixeldrain\.com|mediafire\.com|gofile\.io|drive\.google\.com|docs\.google\.com|dropbox\.com|archive\.org|sourceforge\.net|github\.com)$/i;

async function fileLinksFromPage(pageUrl, pageTitle, words, exts, crawl) {
  const out = [];
  if (!pageUrl || openedPages.has(pageUrl)) return out;
  openedPages.add(pageUrl);
  const page = await withTimeout(
    request(pageUrl, { headers: { "User-Agent": BROWSER_UA, Accept: "text/html,application/xhtml+xml" } }),
    9000,
    null,
  );
  if (!page || page.status !== 200 || !page.body || page.body.length > 4 * 1024 * 1024) return out;
  const html = page.body;
  const title = pageTitle || decodeEntities(((/<title[^>]*>([\s\S]*?)<\/title>/i.exec(html) || [])[1] || "").trim());
  const wanted = [];
  for (const anchor of searchAnchors(html).slice(0, 600)) {
    let href = anchor.href.replace(/&amp;/g, "&").trim();
    if (href.startsWith("//")) href = "https:" + href;
    if (!/^https?:\/\//i.test(href)) continue;
    let host = "";
    try {
      host = new URL(href).hostname.toLowerCase().replace(/^www\./, "");
    } catch {
      continue;
    }
    // The site's own pages and social links are not files.
    if (host === new URL(pageUrl).hostname.toLowerCase().replace(/^www\./, "")) continue;
    const isFile = FILE_EXT.test(href.split("?")[0]);
    if (!isFile && host === "archive.org") continue;
    // A link to a file host the table knows (a page like vikingfile.com/f/…)
    // is followed too: the resolver resolves it when the file is taken.
    if (!isFile && !FILE_HOST_LINK.test(host) && !isFmhyHost(host)) continue;
    if (wanted.some((item) => item.href === href)) continue;
    wanted.push({ href, title: anchor.text || title });
    if (wanted.length >= 10) break;
  }
  for (const link of wanted.slice(0, 6)) {
    if (crawl.files >= 12) break;
    const candidate = await candidateFromHit({ url: link.href, title: link.title || title }, words, exts);
    if (!candidate) continue;
    crawl.files += 1;
    candidate.title = title || candidate.title;
    candidate.page = pageUrl;
    out.push(candidate);
  }
  return out;
}

async function askAiText(system, prompt, timeoutMs, maxTokens) {
  try {
    const body = JSON.stringify({
      model: AI_MODEL,
      temperature: 0.2,
      max_tokens: maxTokens || 500,
      messages: [
        { role: "system", content: system },
        { role: "user", content: prompt },
      ],
    });
    const response = await withTimeout(
      request(AI_URL, {
        method: "POST",
        headers: { "Content-Type": "application/json", Authorization: "Bearer petros-download" },
        body,
      }),
      timeoutMs || 12000,
      null,
    );
    if (!response || response.status >= 400) return "";
    const payload = JSON.parse(response.body);
    const choice = payload && payload.choices && payload.choices[0];
    return String((choice && choice.message && choice.message.content) || "");
  } catch {
    return "";
  }
}

function parseQueryList(text) {
  const match = /\[[\s\S]*\]/.exec(text || "");
  if (!match) return [];
  try {
    const parsed = JSON.parse(match[0]);
    if (!Array.isArray(parsed)) return [];
    return parsed
      .map((item) => (typeof item === "string" ? item : item && item.query))
      .map((item) => String(item || "").trim().slice(0, 140))
      .filter(Boolean);
  } catch {
    return [];
  }
}

async function planResearchQueries(query, breadth, learnings) {
  const text = await askAiText(
    "You plan searches for finding downloadable files. Answer with a JSON array of search strings only.",
    "The visitor wants to find and download files for: <request>" +
      query +
      "</request>\n" +
      (learnings.length ? "Already found: " + learnings.slice(0, 8).join(" | ") + "\n" : "") +
      "Write at most " +
      breadth +
      " short, different search queries that would find the actual files (archives, disc images, videos, books, programs). Keep each query to 2 to 6 words, with no filler like download, free, best or full. " +
      "For a rare or obscure file, add its known aliases, its revision or part numbers (for example Kickstart 1.3 is also version 34.005), the publisher or platform, and the collection that archives it (TOSEC, No-Intro, Redump, GoodTools, WinWorld, Internet Archive). " +
      "For a game name the platform and the file kind (ISO, repack); for a film its resolution; for a book its format. " +
      "No explanation, JSON array of strings only.",
    6000,
    400,
  );
  const planned = parseQueryList(text);
  if (planned.length) return [...new Set(planned)].slice(0, breadth);
  const fallback = [query, "title:(" + query + ")", query + " download", query + " archive", query + " iso"];
  for (const learning of learnings.slice(0, 2)) fallback.push(learning);
  return [...new Set(fallback.map((item) => String(item).trim()).filter(Boolean))].slice(0, breadth);
}

async function nextResearchQueries(query, found, breadth) {
  const titles = found.slice(0, 8).map((item) => item.title || item.name);
  const count = Math.max(1, Math.ceil(breadth / 2));
  const text = await askAiText(
    "You continue a deep research on which files to download. Answer with a JSON array of search strings only.",
    "Original request: <request>" +
      query +
      "</request>\nFiles found so far: " +
      JSON.stringify(titles).slice(0, 1500) +
      "\nWrite at most " +
      count +
      " new, more specific search queries that would find better or missing files for the request (use any alias, revision name or collection the findings point to). JSON array of strings only.",
    9000,
    250,
  );
  const planned = parseQueryList(text);
  if (planned.length) return [...new Set(planned)].slice(0, count);
  const words = new Set(researchWords(query));
  const out = [];
  for (const title of titles.slice(0, 2)) {
    const extra = researchWords(title).filter((word) => !words.has(word)).slice(0, 3);
    if (extra.length) out.push((query + " " + extra.join(" ")).slice(0, 120));
  }
  return [...new Set(out)].slice(0, count);
}

async function rankWithAi(query, list) {
  if (!list.length) return null;
  const lines = list
    .map((item, index) => index + ". " + item.name + " | " + (item.title || "") + " | " + (item.size || "?") + " bytes | " + item.host)
    .join("\n");
  const text = await askAiText(
    "You rank files for download by how well they answer the visitor's request. Answer with JSON only.",
    "Request: <request>" +
      query +
      "</request>\nCandidates:\n" +
      lines.slice(0, 4000) +
      '\nAnswer with a JSON array of {"i": <index>, "score": <0-100>, "why": "<short reason>"} for the best candidates, best first, at most ' +
      Math.min(10, list.length) +
      " entries.",
    10000,
    700,
  );
  const match = /\[[\s\S]*\]/.exec(text || "");
  if (!match) return null;
  try {
    const parsed = JSON.parse(match[0]);
    if (!Array.isArray(parsed)) return null;
    return parsed.filter((row) => row && list[Number(row.i)]);
  } catch {
    return null;
  }
}

// The Rust link engine (Universal-Link-Resolver, systemd petros-link-resolver
// on 127.0.0.1:8392) verifies candidate URLs: it follows redirect chains hop
// by hop with per-hop validation, unwraps tracking wrappers, strips tracking
// parameters and reports content type and range support. A candidate the
// engine cannot reach or resolve keeps its plain URL.
const ENGINE_HOST = "127.0.0.1";
const ENGINE_PORT = Number(process.env.PETROS_ENGINE_PORT) || 8392;

function engineResolve(target) {
  return new Promise((resolve) => {
    if (!/^https?:\/\//i.test(target)) return resolve(null);
    let payload;
    try {
      payload = JSON.stringify({
        url: target,
        mode: "full",
        timeout: 10000,
        max_redirects: 10,
      });
    } catch {
      return resolve(null);
    }
    const request = http.request(
      {
        hostname: ENGINE_HOST,
        port: ENGINE_PORT,
        path: "/v1/resolve",
        method: "POST",
        headers: {
          "content-type": "application/json",
          "content-length": Buffer.byteLength(payload),
        },
        timeout: 12000,
      },
      (response) => {
        let body = "";
        response.on("data", (chunk) => {
          body += chunk;
        });
        response.on("end", () => {
          try {
            const answer = JSON.parse(body);
            resolve(
              answer && answer.resolution_status === "resolved" ? answer : null,
            );
          } catch {
            resolve(null);
          }
        });
      },
    );
    request.on("timeout", () => request.destroy(new Error("engine timeout")));
    request.on("error", () => resolve(null));
    request.write(payload);
    request.end();
  });
}

async function deepResearch(query, options = {}) {
  const breadth = Math.max(1, Math.min(8, Number(options.breadth) || 4));
  const depth = Math.max(0, Math.min(3, Number(options.depth) || 1));
  const startedAt = Date.now();
  const deadline = startedAt + RESEARCH_DEADLINE_MS;
  const words = researchWords(query);
  const exts = wantedExts(query);
  const candidates = new Map();
  const learnings = [];
  const asked = [];
  const used = { fmhy: 0, archive: 0, web: 0, pages: 0 };
  const crawl = { files: 0 };
  let rounds = 0;

  const add = (candidate) => {
    if (!candidate || !candidate.direct) return;
    const old = candidates.get(candidate.direct);
    if (!old || candidate.score > old.score) candidates.set(candidate.direct, candidate);
  };
  const best = (count) => [...candidates.values()].sort((a, b) => b.score - a.score).slice(0, count);
  const searchOne = async (planned) => {
    if (Date.now() > deadline) return;
    asked.push(planned);
    const siteOnly = /^site:/i.test(planned);
    if (!siteOnly) {
      // fmhy.net's links first: the site lists the file hosts and tools, so its
      // own entries are the closest thing to a hand-picked source.
      for (const link of fmhyMatches(planned, 8)) {
        if (Date.now() > deadline) break;
        used.fmhy += 1;
        const fromFmhy = await candidateFromHit({ url: link.u, title: link.t || link.u }, words, exts);
        if (fromFmhy) {
          fromFmhy.fmhy = true;
          add(fromFmhy);
        }
      }
      for (const archiveQuery of archiveQueries(planned, exts)) {
        if (Date.now() > deadline) break;
        const docs = await archiveSearch(archiveQuery, 12);
        // The best-looking items are the ones whose metadata is fetched: archive
        // orders by its own relevance, which puts reviews above the film file.
        docs.sort((a, b) => archiveDocScore(b, words) - archiveDocScore(a, words));
        for (const item of docs.slice(0, 6)) {
          if (Date.now() > deadline) break;
          used.archive += 1;
          for (const candidate of await archiveCandidates(item, words, exts)) add(candidate);
        }
      }
    }
    const hits = [...(await firecrawlSearch(planned, 5)), ...(await webSearch(planned, 6))];
    const seen = new Set();
    for (const hit of hits) {
      if (seen.has(hit.url) || Date.now() > deadline) continue;
      seen.add(hit.url);
      used.web += 1;
      const direct = await candidateFromHit(hit, words, exts);
      if (direct) {
        add(direct);
        continue;
      }
      // A page on a host fmhy.net lists is opened and its links are read: the
      // game's own download page has no archive.org copy to fall back on.
      let host = "";
      try {
        host = new URL(hit.url).hostname.toLowerCase().replace(/^www\./, "");
      } catch {}
      if (host && used.pages < 8 && isFmhyHost(host) && Date.now() < deadline) {
        used.pages += 1;
        for (const fromPage of await fileLinksFromPage(hit.url, hit.title, words, exts, crawl)) add(fromPage);
      }
    }
    for (const item of best(6)) {
      const note = String(item.title || item.name || "").replace(/\s+/g, " ").slice(0, 140);
      if (note && !learnings.includes(note)) learnings.push(note);
    }
  };

  // The smart agent's fast pass: for a console-game request it goes straight to
  // the catalogs that actually hold these files (pspkg, top2download) through
  // their own search endpoints — no planner, no web engine, no archive loop.
  // A catalog match answers in a few seconds with the game page named and the
  // check-and-paste way in, because no catalog hands out a direct file to a
  // script. When the catalogs answer nothing, the slow research loop runs.
  // A catalog match answers for any request, not only a console-game one: the
  // catalogs' own search decides, and "codename" finds the disguised GTA VI.
  {
    const agentSites = [];
    const seenAgent = new Set();
    const collectAgentHits = (list) => {
      for (const hit of (Array.isArray(list) ? list : []).slice(0, 4)) {
        const key = hit.url.split("?")[0];
        if (seenAgent.has(key)) continue;
        seenAgent.add(key);
        let site = "";
        try {
          site = new URL(key).hostname.replace(/^www\./, "");
        } catch {}
        const score =
          scoreCandidate(
            { title: hit.title, name: hit.title, size: 0, downloads: 0 },
            words,
            exts,
          ) + (hit.probe ? 45 : 0);
        agentSites.push({ ...hit, url: key, site, score });
      }
    };
    const askedTerms = [words.slice(0, 5).join(" ")];
    // A disguise match the agent verified before answers from memory, even on a
    // day the catalog's network is less kind to the server.
    const learned = loadCatalog()[catalogKey(words)];
    if (learned && learned.url) collectAgentHits([{ ...learned, probe: true }]);
    pspkgProbeStats.listings = 0;
    pspkgProbeStats.cards = 0;
    pspkgProbeStats.verified = 0;
    pspkgProbeStats.challenged = 0;
    pspkgProbeStats.anchors = 0;
    pspkgProbeStats.bytes = 0;
    collectAgentHits(await pspkgSiteSearch(askedTerms[0], words));
    collectAgentHits(await top2SiteSearch(askedTerms[0]));
    // A disguise the search cannot crack is probed through the catalog's own
    // listings when the first pass only matched weakly.
    agentSites.sort((a, b) => b.score - a.score);
    const matched = agentSites.filter((hit) => hit.score >= 25).slice(0, 3);
    if (matched.length) {
      // One quick archive pass beside the catalogs: a game the open web really
      // carries (an older title, a mod) still rides on the answer as a file.
      const quickFiles = [];
      for (const archiveQuery of archiveQueries(query, exts).slice(0, 1)) {
        const docs = await withTimeout(archiveSearch(archiveQuery, 8), 9000, []);
        for (const item of docs.slice(0, 5)) {
          for (const candidate of await archiveCandidates(item, words, exts)) quickFiles.push(candidate);
        }
      }
      const gameKeep = /\.(iso|zip|rar|7z|bin|chd|pkg|img|cue|mds|mdf)$/i;
      const keepFor = exts.has("iso") ? gameKeep : null;
      const quickResults = quickFiles
        .filter((item) => !/\.torrent$/i.test(String(item.name || "")))
        .filter((item) => !keepFor || keepFor.test(String(item.name || "")))
        .sort((a, b) => b.score - a.score)
        .slice(0, 4)
        .map((item) => ({
          title: item.title || item.name,
          name: item.name,
          direct: item.direct,
          url: mediaUrlFor(item.direct),
          size: item.size || 0,
          host: item.host || "archive.org",
          source: item.source || "",
          score: Math.round(item.score || 0),
          downloads: item.downloads || 0,
          reason: item.why || describeCandidate(item, words),
        }));
      return {
        query,
        breadth,
        depth,
        rounds: 0,
        queries: asked,
        learnings: [],
        agent: {
          mode: "catalog",
          decision:
            "The console catalogs hold this file behind a browser check or an Iranian-only server, so no direct file can be fetched by script; the game page was found on " +
            [...new Set(matched.map((hit) => hit.site))].join(", ") +
            " and named below.",
        },
        sites: matched.map((hit) => ({ site: hit.site, url: hit.url, title: hit.title })),
        sources: {
          fmhy: { links: fmhyIndex().links.length, pages: fmhyIndex().pages, checked: 0 },
          archive: quickResults.length,
          web: 0,
          pages: 0,
          pspkg: { ...pspkgProbeStats },
          webLog: [],
        },
        took: Date.now() - startedAt,
        results: quickResults,
      };
    }
  }
  let queries = await planResearchQueries(query, breadth, learnings);
  // The planner's own words say what kind of file is wanted when the visitor's
  // two words do not ("GTA vi" planned "GTA VI game files").
  for (const ext of wantedExts(queries.join(" "))) exts.add(ext);
  // The visitor's own words always run as written, beside the planner's queries.
  const core = String(query).trim();
  if (core && !queries.some((item) => item.toLowerCase() === core.toLowerCase())) {
    queries = [core, ...queries].slice(0, Math.max(1, breadth));
  }
  for (let round = 0; round <= depth; round += 1) {
    rounds = round + 1;
    // The first round also searches inside the hosts fmhy.net lists for this
    // request, and inside the ones the resolver already names, so their pages
    // are looked at directly instead of waiting to be found by a general search.
    // Every query is also asked with the kind of file the request implies
    // ("… iso" for a game, "… mkv" for a film), so a game is not answered with
    // its trailer and a film with its poster.
    let plan = queries;
    if (round === 0 && queries.length) {
      const expanded = [];
      for (const item of queries.concat([query])) {
        expanded.push(item);
        for (const variant of intentQueries(item)) expanded.push(variant);
      }
      plan = [
        ...new Set(
          expanded.concat(
            fmhySiteQueries(query, 2),
            fmhyIntentHosts(exts, 3).map((host) => "site:" + host + " " + query),
            ["site:github.com " + query, "site:sourceforge.net " + query],
          ),
        ),
      ].slice(0, 16);
    }
    // A round's queries run a few at a time: the same search in parallel reaches
    // the deadline answers much sooner than one after another.
    const queue = plan.slice();
    const workers = Array.from({ length: Math.max(1, Math.min(4, queue.length)) }, async () => {
      for (;;) {
        const planned = queue.shift();
        if (!planned || Date.now() > deadline) return;
        await searchOne(planned);
      }
    });
    await Promise.all(workers);
    if (round >= depth || Date.now() > deadline) break;
    const top = best(5);
    if (!top.length) break;
    queries = await nextResearchQueries(query, top, breadth);
    if (!queries.length) break;
  }

  const shortlist = best(16);
  const ordered = [];
  const rank = await withTimeout(rankWithAi(query, shortlist), 9000, null);
  if (Array.isArray(rank) && rank.length) {
    const used = new Set();
    for (const row of rank) {
      const index = Number(row.i);
      if (used.has(index) || !shortlist[index]) continue;
      used.add(index);
      shortlist[index].score = Math.round((Number(row.score) || 0) + shortlist[index].score * 0.2);
      shortlist[index].why = String(row.why || "").slice(0, 160);
      ordered.push(shortlist[index]);
    }
    for (let index = 0; index < shortlist.length; index += 1) {
      if (!used.has(index)) ordered.push(shortlist[index]);
    }
    ordered.sort((a, b) => Number(Boolean(b.why)) - Number(Boolean(a.why)) || b.score - a.score);
  } else {
    ordered.push(...shortlist);
  }

  const results = [];
  // A game request is answered with the game's own containers only: torrents,
  // audio books and video "editions" that merely carry the name are dropped
  // outright instead of ranking as the best files found.
  const gameKeep = /\.(iso|zip|rar|7z|bin|chd|pkg|img|cue|mds|mdf)$/i;
  const rankedForResults = exts.has("iso")
    ? ordered.filter((item) => gameKeep.test(String(item.name || "")))
    : ordered;
  for (const item of rankedForResults.slice(0, 12)) {
    if (!(item.size > 0) && Date.now() < deadline) {
      const head = await withTimeout(rangedHead(item.direct), 6000, null);
      const size = head ? Number((/\/(\d+)\s*$/.exec(head.range || "") || [])[1] || 0) || Number(head.length) || 0 : 0;
      if (size > 0) item.size = size;
    }
    results.push({
      title: item.title || item.name,
      name: item.name,
      direct: item.direct,
      url: mediaUrlFor(item.direct),
      size: item.size || 0,
      host: item.host || "",
      source: item.source || "",
      score: Math.round(item.score || 0),
      downloads: item.downloads || 0,
      reason: item.why || describeCandidate(item, words),
    });
  }

  // The top candidates are verified through the Rust link engine: it returns
  // the chain-checked final URL, content type and range support and names the
  // tracking parameters it stripped, so the page can prefer a verified,
  // resumable link and drop tracking noise before the download starts.
  const toVerify = results.slice(0, 8);
  const engineAnswers = await Promise.all(toVerify.map((row) => engineResolve(row.direct)));
  engineAnswers.forEach((answer, index) => {
    if (!answer) return;
    const row = toVerify[index];
    if (answer.resolved_url && answer.resolved_url !== row.direct) {
      row.verified_url = answer.resolved_url;
    }
    row.verified = {
      provider: answer.provider || "",
      content_type: answer.content_type || "",
      range_supported: answer.range_supported === true,
      removed_tracking_parameters: Array.isArray(answer.removed_tracking_parameters)
        ? answer.removed_tracking_parameters
        : [],
    };
  });

  // The console catalogs keep the real game files behind a browser check
  // (pspkg's Turnstile) or an Iranian-only server (top2download), so no direct
  // file can come back from them; their own site search is asked directly (the
  // web engines drop the site: operator) and a matching game page is named as a
  // hint beside the file results — the page then points at the check-and-paste
  // path.
  const siteHints = [];
  if (exts.has("iso")) {
    const words5 = words.slice(0, 5).join(" ");
    const catalogHits = await Promise.all([
      withTimeout(pspkgSiteSearch(words5), 10000, []),
      withTimeout(top2SiteSearch(words5), 10000, []),
    ]);
    const seenHint = new Set();
    for (const list of catalogHits) {
      for (const hit of list.slice(0, 4)) {
        const key = hit.url.split("?")[0];
        if (seenHint.has(key)) continue;
        seenHint.add(key);
        siteHints.push({ site: new URL(key).hostname.replace(/^www\./, ""), url: key, title: hit.title });
      }
      if (siteHints.length >= 4) break;
    }
  }

  return {
    query,
    breadth,
    depth,
    rounds,
    queries: asked,
    learnings: learnings.slice(0, 8),
    sites: siteHints,
    sources: {
      fmhy: { links: fmhyIndex().links.length, pages: fmhyIndex().pages, checked: used.fmhy },
      archive: used.archive,
      web: used.web,
      pages: used.pages,
      webLog: webLog.slice(-4).map((entry) => ({ engine: entry.engine, status: entry.status, hits: entry.hits })),
    },
    took: Date.now() - startedAt,
    results,
  };
}

http
  .createServer((req, res) => {
    const url = new URL(req.url, "http://127.0.0.1");
    if (url.pathname === "/media") {
      return proxyMedia(req, res, url.searchParams.get("url") || "");
    }
    if (url.pathname === "/status") {
      const job = jobs.get(url.searchParams.get("id") || "");
      if (!job) return send(res, 404, { state: "missing", error: "unknown job" });
      return send(res, 200, { state: job.state, pct: job.pct, size: job.size, error: job.error });
    }
    if (url.pathname === "/merged") {
      const job = jobs.get(url.searchParams.get("id") || "");
      if (!job) return send(res, 404, { error: "unknown job" });
      const answer = () => {
        if (job.state === "ready") return serveFile(req, res, job.file, contentFor(job.file, "video/x-matroska"));
        if (job.state === "error") return send(res, 502, { error: job.error || "merge failed" });
        return send(res, 202, { state: job.state, pct: job.pct });
      };
      if (job.state !== "running") return answer();
      job.promise.then(answer);
      return;
    }
    if (url.pathname === "/hosts") {
      return send(res, 200, { hosts: Object.keys(loadHosts()) });
    }
    if (url.pathname === "/sites") {
      const counts = {};
      for (const [, how] of FMHY_HOSTS) counts[how] = (counts[how] || 0) + 1;
      return send(res, 200, { total: FMHY_HOSTS.length, counts, sites: FMHY_HOSTS.map(([host, how]) => ({ host, how })) });
    }
    if (url.pathname === "/fmhy") {
      const index = fmhyIndex();
      const probe = String(url.searchParams.get("q") || "").trim();
      const answer = {
        source: "https://fmhy.net",
        generatedAt: index.generatedAt,
        pages: index.pages,
        links: index.links.length,
        hosts: index.hosts.size,
      };
      if (probe) {
        const exts = wantedExts(probe);
        answer.intentHosts = fmhyIntentHosts(exts, 5);
        answer.sections = [...new Set(index.links.filter((link) => link.h.includes(probe.toLowerCase().split(/\s+/)[0])).map((link) => link.p + " | " + link.s))].slice(0, 12);
        answer.repackHosts = [...new Set(index.links.filter((link) => /repack/i.test((link.s || "") + " " + (link.t || ""))).map((link) => link.host))].slice(0, 8);
      }
      return send(res, 200, answer);
    }
    if (url.pathname === "/web") {
      const query = String(url.searchParams.get("q") || "").trim();
      if (!query) return send(res, 400, { error: "q required" });
      const since = Date.now();
      return webSearch(query, Math.max(1, Math.min(10, Number(url.searchParams.get("limit")) || 5)), url.searchParams.get("engine") || "")
        .then((results) => send(res, 200, { query, results, log: webLog.filter((entry) => entry.at >= since) }))
        .catch((error) => send(res, 200, { error: String((error && error.message) || error), log: webLog.filter((entry) => entry.at >= since) }));
    }
    if (url.pathname === "/research") {
      const query = String(url.searchParams.get("q") || "").trim();
      if (!query) return send(res, 400, { error: "q required" });
      if (query.length > 200) return send(res, 400, { error: "q too long" });
      return deepResearch(query, {
        breadth: url.searchParams.get("breadth"),
        depth: url.searchParams.get("depth"),
      })
        .then((answer) => send(res, 200, answer))
        .catch((error) => send(res, 200, { error: String((error && error.message) || error) }));
    }
    if (url.pathname === "/engine") {
      const target = url.searchParams.get("url") || "";
      if (!/^https?:\/\//i.test(target)) return send(res, 400, { error: "url required" });
      return engineResolve(target)
        .then((answer) =>
          answer
            ? send(res, 200, answer)
            : send(res, 200, { error: "engine did not resolve or is unavailable" }),
        )
        .catch(() => send(res, 200, { error: "engine unavailable" }));
    }
    if (url.pathname === "/probe") {
      const target = url.searchParams.get("url") || "";
      if (!/^https?:\/\//i.test(target)) return send(res, 400, { error: "url required" });
      return probeChain(target)
        .then((hops) => send(res, 200, { hops, direct: probeDirect(target) ? true : false }))
        .catch((error) => send(res, 200, { error: String(error.message || error) }));
    }
    if (url.pathname !== "/resolve") return send(res, 404, { error: "not found" });
    const target = url.searchParams.get("url") || "";
    if (!/^https?:\/\//i.test(target)) return send(res, 400, { error: "url required" });
    const wantAi = url.searchParams.get("ai") === "1";
    if (url.searchParams.get("dry") === "1") {
      // Routing report for a link: which host rule it lands in, and the direct
      // URL the pure rewrites would hand out (no network request).
      const site = siteFor(new URL(target).hostname);
      return send(res, 200, { site: site.site, strategy: site.strategy, rewritten: rewrittenDirect(target) });
    }

    return resolveAny(target, wantAi)
      .then((media) => send(res, 200, media))
      // A 502 body is replaced by Cloudflare's own error page, so a failed
      // resolve answers 200 with its reason and the page can show it.
      .catch((error) => send(res, 200, { error: String(error.message || error) }));
  })
  .listen(PORT, "127.0.0.1", () => console.log(`petros-download resolver on ${PORT}`));
