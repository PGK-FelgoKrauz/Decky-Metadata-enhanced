//! YouTube and local game-trailer media for the Steam trailer runtime.
//!
//! The runtime inside Steam's UI only plays `https:` media, so locally stored
//! trailers are handed out through a loopback-only HTTP server whose URL
//! embeds a secret token. Resolution honors a strict source priority:
//! a manually picked YouTube reference always wins over a cached entry
//! that an automatic search produced, and saving a new manual reference
//! invalidates the previously cached trailer for that game.

use crate::state::AppState;
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

pub const CACHE_FILE_NAME: &str = "youtube_trailer_cache.json";
pub const MEDIA_DIR_NAME: &str = "trailer_media";

const MAX_REQUEST_BYTES: usize = 8 * 1024;
const SERVE_CHUNK_BYTES: usize = 64 * 1024;
const SERVE_TIMEOUT_SECONDS: u64 = 600;
const MAX_TITLE_CHARS: usize = 200;
const MAX_FOLDER_CHARS: usize = 4096;
const MAX_QUERY_CHARS: usize = 200;
const MAX_LOCAL_FILES: usize = 64;

type LocalFiles = Arc<Mutex<BTreeMap<String, LocalMedia>>>;

/// One cached, downloaded trailer in `youtube_trailer_cache.json`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CacheEntry {
    pub video_id: String,
    /// `"manual"` (a user reference) or `"search"` (an automatic result).
    pub origin: String,
    pub title: String,
    /// File name inside the trailer media directory.
    pub file: String,
    pub mime: String,
    pub height: i64,
    pub bytes: u64,
    pub resolved_at: i64,
}

impl CacheEntry {
    fn origin(&self) -> &str {
        if self.origin == "manual" {
            "manual"
        } else {
            "search"
        }
    }

    fn file_exists(&self, dir: &Path) -> bool {
        std::fs::metadata(dir.join(&self.file))
            .map(|meta| meta.is_file() && meta.len() > 0)
            .unwrap_or(false)
    }
}

/// A user-folder file registered with the loopback server under a safe name.
#[derive(Clone, Debug)]
pub struct LocalMedia {
    pub path: PathBuf,
    pub mime: String,
}

/// Loopback server identity; the token keeps other local processes from
/// enumerating or requesting the media uninvited.
#[derive(Clone, Debug)]
pub struct ServerHandle {
    pub token: String,
    pub port: u16,
}

/// Everything the trailer resolver owns: the media directory, the cache
/// index, registered local files, and the loopback server when started.
pub struct Trailers {
    pub dir: PathBuf,
    pub cache_path: PathBuf,
    pub entries: BTreeMap<String, CacheEntry>,
    pub local_files: LocalFiles,
    pub server: Option<ServerHandle>,
}

impl Trailers {
    /// A root of `None` (no runtime directory) leaves the resolver disabled.
    pub fn new(root: Option<&Path>) -> Self {
        let dir = root
            .filter(|root| !root.as_os_str().is_empty())
            .map(|root| root.join(MEDIA_DIR_NAME))
            .unwrap_or_default();
        let cache_path = root
            .filter(|root| !root.as_os_str().is_empty())
            .map(|root| root.join(CACHE_FILE_NAME))
            .unwrap_or_default();
        Self {
            dir,
            cache_path,
            entries: Default::default(),
            local_files: Default::default(),
            server: None,
        }
    }

    pub fn available(&self) -> bool {
        !self.dir.as_os_str().is_empty()
    }

    /// Loads `youtube_trailer_cache.json`, ignoring damage.
    pub async fn load(&mut self) {
        self.entries = tokio::fs::read(&self.cache_path)
            .await
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .and_then(|value| cache_entries(&value))
            .unwrap_or_default();
    }

    pub async fn save(&self) -> Result<(), String> {
        if !self.available() {
            return Err("trailer cache directory is unavailable".into());
        }
        let payload = json!(self.entries);
        let bytes = serde_json::to_vec(&payload)
            .map_err(|error| format!("trailer cache serialization failed: {error}"))?;
        let temporary = self.cache_path.with_extension("json.tmp");
        tokio::fs::write(&temporary, &bytes)
            .await
            .map_err(|error| format!("trailer cache write failed: {error}"))?;
        tokio::fs::rename(&temporary, &self.cache_path)
            .await
            .map_err(|error| format!("trailer cache replace failed: {error}"))?;
        Ok(())
    }

    /// Removes one game's cached entry and its downloaded file.
    pub async fn invalidate(&mut self, key: &str) -> bool {
        let Some(entry) = self.entries.remove(key) else {
            return false;
        };
        let _ = tokio::fs::remove_file(self.dir.join(&entry.file)).await;
        true
    }

    /// Registers a user-folder file under a URL-safe name for serving.
    pub fn register_local(&mut self, key: &str, media: LocalMedia) -> String {
        let name = format!("local-{key}");
        if let Ok(mut locals) = self.local_files.lock() {
            locals.insert(name.clone(), media);
            while locals.len() > MAX_LOCAL_FILES {
                if let Some(oldest) = locals.keys().next().cloned() {
                    locals.remove(&oldest);
                }
            }
        }
        name
    }

    pub fn media_url(&self, slot: &str, name: &str) -> Option<String> {
        let server = self.server.as_ref()?;
        Some(format!(
            "http://127.0.0.1:{}/{}/{}/{}",
            server.port, server.token, slot, name
        ))
    }
}

fn cache_entries(value: &Value) -> Option<BTreeMap<String, CacheEntry>> {
    let object = value.as_object()?;
    let mut entries = BTreeMap::new();
    for (key, entry) in object {
        let entry: CacheEntry = serde_json::from_value(entry.clone()).ok()?;
        if !valid_video_id(&entry.video_id) || entry.file.is_empty() {
            continue;
        }
        entries.insert(key.clone(), entry);
    }
    Some(entries)
}

// ---------------------------------------------------------------------------
// YouTube reference parsing
// ---------------------------------------------------------------------------

fn valid_video_id(id: &str) -> bool {
    id.len() == 11
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

/// Extracts the 11-character video id from a raw id or a watch, shorts,
/// embed, live, or youtu.be link. Search pages and other hosts are rejected.
pub fn youtube_video_id(value: &str) -> Option<String> {
    let text = value.trim();
    if text.is_empty() {
        return None;
    }
    if valid_video_id(text) {
        return Some(text.to_owned());
    }
    let rest = text
        .strip_prefix("https://")
        .or_else(|| text.strip_prefix("http://"))?;
    let rest = rest.strip_prefix("www.").unwrap_or(rest);
    let rest = rest.strip_prefix("m.").unwrap_or(rest);
    let rest = rest.strip_prefix("music.").unwrap_or(rest);
    let (host, tail) = rest.split_once('/')?;
    if host == "youtu.be" {
        let id = tail.split(['?', '#']).next().unwrap_or_default();
        return valid_video_id(id).then(|| id.to_owned());
    }
    if host != "youtube.com" {
        return None;
    }
    for prefix in ["shorts/", "embed/", "live/", "v/"] {
        if let Some(rest) = tail.strip_prefix(prefix) {
            let id = rest.split(['?', '#', '/']).next().unwrap_or_default();
            return valid_video_id(id).then(|| id.to_owned());
        }
    }
    let query = tail.split('?').nth(1)?;
    let id = query
        .split('&')
        .find_map(|pair| pair.strip_prefix("v="))?
        .split('#')
        .next()
        .unwrap_or_default();
    valid_video_id(id).then(|| id.to_owned())
}

/// The metadata field keeps the id itself; anything unparsable is dropped.
pub fn sanitize_youtube_ref(value: &Value) -> Option<String> {
    let text = crate::matching::py_string(value).trim().to_owned();
    if text.is_empty() || text.len() > 300 {
        return None;
    }
    youtube_video_id(&text)
}

fn sanitized_title(title: &str) -> String {
    title.trim().chars().take(MAX_TITLE_CHARS).collect()
}

fn mime_for_file(path: &Path) -> &'static str {
    match path
        .extension()
        .and_then(|extension| extension.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase()
        .as_str()
    {
        "webm" => "video/webm",
        _ => "video/mp4",
    }
}

// ---------------------------------------------------------------------------
// yt-dlp process runner
// ---------------------------------------------------------------------------

/// The yt-dlp surface the resolver needs, so tests can inject a fake.
pub trait YtDlp: Send {
    fn search<'a>(&'a mut self, query: &'a str) -> BoxFuture<'a, Result<String, String>>;
    fn download<'a>(
        &'a mut self,
        video_id: &'a str,
        height_cap: i64,
        dir: &'a Path,
        base: &'a str,
    ) -> BoxFuture<'a, Result<DownloadedVideo, String>>;
}

#[derive(Clone, Debug)]
pub struct DownloadedVideo {
    pub path: PathBuf,
    pub height: i64,
    pub bytes: u64,
}

/// Runs the real `yt-dlp` on the device.
#[derive(Default)]
pub struct ProcessYtDlp;

/// Height caps for the trailer, following the configured quality ladder.
pub fn height_cap(quality: &Value) -> i64 {
    let height = match quality {
        Value::Number(_) => quality.as_f64().unwrap_or(480.0),
        _ => 480.0,
    };
    let height = if height.is_finite() {
        height.round() as i64
    } else {
        480
    };
    height.clamp(240, 2160)
}

impl YtDlp for ProcessYtDlp {
    fn search<'a>(&'a mut self, query: &'a str) -> BoxFuture<'a, Result<String, String>> {
        async move {
            let query = query.trim();
            if query.is_empty() || query.len() > MAX_QUERY_CHARS {
                return Err("invalid trailer search query".into());
            }
            let output = tokio::process::Command::new("yt-dlp")
                .arg("--no-playlist")
                .arg("--flat-playlist")
                .arg("--no-warnings")
                .arg("--print")
                .arg("%(id)s")
                .arg("--")
                .arg(format!("ytsearch1:{query}"))
                .output()
                .await
                .map_err(|error| format!("yt-dlp failed to start: {error}"))?;
            if !output.status.success() {
                return Err("yt-dlp trailer search failed".into());
            }
            let id = String::from_utf8_lossy(&output.stdout).trim().to_owned();
            valid_video_id(&id)
                .then(|| id)
                .ok_or_else(|| "yt-dlp returned no trailer".to_owned())
        }
        .boxed()
    }

    fn download<'a>(
        &'a mut self,
        video_id: &'a str,
        height_cap: i64,
        dir: &'a Path,
        base: &'a str,
    ) -> BoxFuture<'a, Result<DownloadedVideo, String>> {
        async move {
        if !valid_video_id(video_id) {
            return Err("invalid YouTube video id".into());
        }
        let template = dir.join(format!("{base}.%(ext)s"));
        let template = template.to_string_lossy().into_owned();
        let selector = format!(
            "bv*[ext=mp4][height<={height_cap}]+ba[ext=m4a]/bv*[height<={height_cap}]+ba/b[height<={height_cap}]/b"
        );
        let output = tokio::process::Command::new("yt-dlp")
            .arg("--no-playlist")
            .arg("--no-warnings")
            .arg("--merge-output-format")
            .arg("mp4")
            .arg("-f")
            .arg(&selector)
            .arg("-o")
            .arg(&template)
            .arg("--")
            .arg(format!("https://www.youtube.com/watch?v={video_id}"))
            .output()
            .await
            .map_err(|error| format!("yt-dlp failed to start: {error}"))?;
        if !output.status.success() {
            return Err("yt-dlp trailer download failed".into());
        }
        let candidate = find_downloaded_file(dir, base)
            .ok_or_else(|| "yt-dlp produced no trailer file".to_owned())?;
        let bytes = std::fs::metadata(&candidate)
            .map_err(|error| format!("trailer file unavailable: {error}"))?
            .len();
        if bytes == 0 {
            let _ = std::fs::remove_file(&candidate);
            return Err("yt-dlp trailer file is empty".into());
        }
        Ok(DownloadedVideo {
            path: candidate,
            height: height_cap,
            bytes,
        })
        }
        .boxed()
    }
}

fn find_downloaded_file(dir: &Path, base: &str) -> Option<PathBuf> {
    let entries = std::fs::read_dir(dir).ok()?;
    let mut best: Option<PathBuf> = None;
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(stem) = path.file_stem().and_then(|stem| stem.to_str()) else {
            continue;
        };
        if stem != base || !path.is_file() {
            continue;
        }
        best = Some(path.clone());
        if mime_for_file(&path) == "video/mp4" {
            break;
        }
    }
    best
}

/// Whether a helper binary is reachable through `sh`'s PATH.
pub async fn tool_on_path(tool: &str) -> bool {
    tokio::process::Command::new("sh")
        .arg("-c")
        .arg(format!("command -v {tool}"))
        .output()
        .await
        .map(|output| output.status.success())
        .unwrap_or(false)
}

// ---------------------------------------------------------------------------
// Loopback media server
// ---------------------------------------------------------------------------

fn random_token() -> String {
    use ring::rand::{SecureRandom, SystemRandom};
    let random = SystemRandom::new();
    let mut bytes = [0u8; 16];
    let _ = random.fill(&mut bytes);
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn safe_serve_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 96
        && name.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_' || byte == b'.'
        })
        && !name.starts_with('.')
}

/// Starts the loopback-only media server; the token is embedded in every URL.
pub async fn start_server(
    trailers: &mut Trailers,
    cancel: &CancellationToken,
) -> Result<(), String> {
    if trailers.server.is_some() {
        return Ok(());
    }
    if !trailers.available() {
        return Err("trailer media directory is unavailable".into());
    }
    tokio::fs::create_dir_all(&trailers.dir)
        .await
        .map_err(|error| format!("trailer media directory unavailable: {error}"))?;
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|error| format!("trailer media server bind failed: {error}"))?;
    let port = listener
        .local_addr()
        .map_err(|error| error.to_string())?
        .port();
    let token = random_token();
    trailers.server = Some(ServerHandle {
        token: token.clone(),
        port,
    });
    let media_dir = trailers.dir.clone();
    let locals = Arc::clone(&trailers.local_files);
    let cancel = cancel.clone();
    tokio::spawn(async move {
        serve_loop(listener, media_dir, token, locals, cancel).await;
    });
    Ok(())
}

async fn serve_loop(
    listener: TcpListener,
    media_dir: PathBuf,
    token: String,
    locals: LocalFiles,
    cancel: CancellationToken,
) {
    loop {
        let connection = tokio::select! {
            _ = cancel.cancelled() => break,
            connection = listener.accept() => connection,
        };
        let Ok((mut stream, _)) = connection else {
            continue;
        };
        let media_dir = media_dir.clone();
        let token = token.clone();
        let locals = Arc::clone(&locals);
        let cancel = cancel.clone();
        tokio::spawn(async move {
            let _ = tokio::time::timeout(
                Duration::from_secs(SERVE_TIMEOUT_SECONDS),
                serve_connection(&mut stream, media_dir, token, locals, cancel),
            )
            .await;
            let _ = stream.shutdown().await;
        });
    }
}

async fn serve_connection(
    stream: &mut TcpStream,
    media_dir: PathBuf,
    token: String,
    locals: LocalFiles,
    cancel: CancellationToken,
) {
    let mut head = Vec::new();
    let mut buffer = [0u8; 1024];
    while head.len() < MAX_REQUEST_BYTES {
        let read = tokio::select! {
            _ = cancel.cancelled() => return,
            read = stream.read(&mut buffer) => read,
        };
        let read = match read {
            Ok(0) | Err(_) => return,
            Ok(read) => read,
        };
        head.extend_from_slice(&buffer[..read]);
        if head.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
    }
    let head = String::from_utf8_lossy(&head);
    let mut lines = head.split("\r\n");
    let request = lines.next().unwrap_or_default();
    let mut parts = request.split(' ');
    let method = parts.next().unwrap_or_default();
    let target = parts.next().unwrap_or_default();
    if method != "GET" {
        respond_error(stream, 405, "Method Not Allowed").await;
        return;
    }
    let path = target.split(['?', '#']).next().unwrap_or_default();
    let segments: Vec<&str> = path.trim_matches('/').split('/').collect();
    if segments.len() != 3 || segments[0] != token {
        respond_error(stream, 404, "Not Found").await;
        return;
    }
    let mut range: Option<(u64, u64)> = None;
    for line in lines {
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("range:") {
            range = parse_range(value.trim(), range);
        }
    }
    let Some((mime, path)) = resolve_served(segments[1], segments[2], &media_dir, &locals) else {
        respond_error(stream, 404, "Not Found").await;
        return;
    };
    let Ok(metadata) = tokio::fs::metadata(&path).await else {
        respond_error(stream, 404, "Not Found").await;
        return;
    };
    if !metadata.is_file() || metadata.len() == 0 {
        respond_error(stream, 404, "Not Found").await;
        return;
    }
    let total = metadata.len();
    let (start, end) = match range {
        Some((start, end)) if start < end && end < total => (start, end),
        Some(_) => {
            respond_error(stream, 416, "Range Not Satisfiable").await;
            return;
        }
        None => (0, total - 1),
    };
    let mut file = match tokio::fs::File::open(&path).await {
        Ok(file) => file,
        Err(_) => {
            respond_error(stream, 404, "Not Found").await;
            return;
        }
    };
    let partial = range.is_some();
    let status = if partial {
        "206 Partial Content"
    } else {
        "200 OK"
    };
    let length = end - start + 1;
    let mut headers = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {mime}\r\nAccept-Ranges: bytes\r\nContent-Length: {length}\r\nConnection: close\r\n"
    );
    if partial {
        headers.push_str(&format!("Content-Range: bytes {start}-{end}/{total}\r\n"));
    }
    headers.push_str("\r\n");
    if stream.write_all(headers.as_bytes()).await.is_err() {
        return;
    }
    if file.seek(std::io::SeekFrom::Start(start)).await.is_err() {
        return;
    }
    let mut remaining = length;
    let mut buffer = vec![0u8; SERVE_CHUNK_BYTES.min(1024 * 1024)];
    while remaining > 0 {
        let want = remaining.min(buffer.len() as u64) as usize;
        let read = match file.read(&mut buffer[..want]).await {
            Ok(0) | Err(_) => return,
            Ok(read) => read,
        };
        if stream.write_all(&buffer[..read]).await.is_err() {
            return;
        }
        remaining -= read as u64;
    }
}

fn parse_range(value: &str, previous: Option<(u64, u64)>) -> Option<(u64, u64)> {
    if previous.is_some() {
        return previous;
    }
    let value = value.strip_prefix("bytes=")?;
    let (start, end) = value.split_once('-')?;
    if start.trim().is_empty() {
        return None; // Suffix ranges are not needed by the media element.
    }
    let start = start.trim().parse::<u64>().ok()?;
    let end = if end.trim().is_empty() {
        u64::MAX - 1
    } else {
        end.trim().parse::<u64>().ok()?
    };
    Some((start, end))
}

fn resolve_served(
    slot: &str,
    name: &str,
    media_dir: &Path,
    locals: &LocalFiles,
) -> Option<(String, PathBuf)> {
    if !safe_serve_name(name) {
        return None;
    }
    match slot {
        "cache" => {
            let path = media_dir.join(name);
            Some((mime_for_file(&path).to_owned(), path))
        }
        "local" => {
            let locals = locals.lock().ok()?;
            let media = locals.get(name)?;
            Some((media.mime.clone(), media.path.clone()))
        }
        _ => None,
    }
}

async fn respond_error(stream: &mut TcpStream, code: u16, text: &str) {
    let body = format!("HTTP/1.1 {code} {text}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    let _ = stream.write_all(body.as_bytes()).await;
}

// ---------------------------------------------------------------------------
// Resolution
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Manual references and local files: sources that preempt Steam.
    Preempt,
    /// Cached and freshly searched automatic results, the last resort.
    Search,
}

impl Mode {
    pub fn from_value(value: &Value) -> Option<Self> {
        match value.as_str() {
            Some("preempt") | None => Some(Mode::Preempt),
            Some("search") => Some(Mode::Search),
            _ => None,
        }
    }
}

fn candidate_payload(name: &str, url: &str, mime: &str, height: i64, preempt: bool) -> Value {
    let format = if mime == "video/webm" { "webm" } else { "mp4" };
    json!({
        "name": name,
        "preempt": preempt,
        "candidates": [{ "format": format, "url": url, "height": height.max(360) }],
    })
}

fn trailer_name(title: &str, origin: &str) -> String {
    let label = if title.is_empty() { "Trailer" } else { title };
    match origin {
        "manual" | "search" => format!("{label} (YouTube)"),
        _ => format!("{label} (local)"),
    }
}

/// Finds a trailer media source for one game, in priority order:
/// a manual reference then the local folder in `Preempt` mode, cached and
/// freshly searched automatic results in `Search` mode. A manual reference
/// always supersedes an entry whose origin is `search`.
pub async fn find_game_trailer(
    state: &AppState,
    yt_dlp: &mut dyn YtDlp,
    app_id: &Value,
    title: &str,
    manual_ref: Option<&str>,
    mode: Mode,
) -> Result<Value, String> {
    let key = trailer_app_key(app_id)?;
    let settings = state.store().await?.data()["settings"]["game_trailers"].clone();
    let youtube_enabled = settings["youtubeEnabled"].as_bool().unwrap_or(false);
    let search_enabled = settings["youtubeSearchEnabled"].as_bool().unwrap_or(true);
    let folder = crate::matching::py_string(&settings["localTrailerFolder"])
        .trim()
        .to_owned();
    let title = sanitized_title(title);

    let mut trailers = state.trailers.lock().await;
    if !trailers.available() || !youtube_enabled {
        return Ok(Value::Null);
    }
    trailers.load().await;
    let _ = start_server(&mut trailers, &state.cancel).await;
    let manual_ref = manual_ref
        .and_then(youtube_video_id)
        .filter(|id| valid_video_id(id));

    match mode {
        Mode::Preempt => {
            if let Some(local) = find_local_file(state, &folder, &key, &title) {
                let mime = mime_for_file(&local).to_owned();
                let name = trailers.register_local(
                    &key,
                    LocalMedia {
                        path: local,
                        mime: mime.clone(),
                    },
                );
                if let Some(url) = trailers.media_url("local", &name) {
                    return Ok(candidate_payload(
                        &trailer_name(&title, "local"),
                        &url,
                        &mime,
                        0,
                        true,
                    ));
                }
            }

            let Some(manual) = manual_ref else {
                // With no manual reference left, a manual-origin entry is stale.
                if trailers
                    .entries
                    .get(&key)
                    .is_some_and(|entry| entry.origin() == "manual")
                {
                    trailers.invalidate(&key).await;
                    let _ = trailers.save().await;
                }
                return Ok(Value::Null);
            };
            let entry = match trailers.entries.get(&key) {
                Some(entry)
                    if entry.origin() == "manual"
                        && entry.video_id == manual
                        && entry.file_exists(&trailers.dir) =>
                {
                    entry.clone()
                }
                _ => {
                    // Any previous entry (manual or search) is invalidated first.
                    trailers.invalidate(&key).await;
                    download_entry(
                        &mut trailers,
                        yt_dlp,
                        &key,
                        &manual,
                        "manual",
                        &title,
                        &settings["quality"],
                        &state.cancel,
                    )
                    .await?
                }
            };
            let url = trailers.media_url("cache", &entry.file);
            serve_entry(&entry, url, true)
        }
        Mode::Search => {
            let entry = match trailers.entries.get(&key) {
                Some(entry) if entry.origin() == "search" && entry.file_exists(&trailers.dir) => {
                    Some(entry.clone())
                }
                Some(entry) if entry.origin() == "search" => {
                    // A search entry without its file resolves again below.
                    trailers.invalidate(&key).await;
                    let _ = trailers.save().await;
                    None
                }
                _ => None,
            };
            if let Some(entry) = entry {
                let url = trailers.media_url("cache", &entry.file);
                return serve_entry(&entry, url, false);
            }
            if !search_enabled {
                return Ok(Value::Null);
            }
            let query = format!("{title} official game trailer");
            let video_id = match yt_dlp.search(&query).await {
                Ok(video_id) => video_id,
                Err(_) => return Ok(Value::Null),
            };
            let entry = download_entry(
                &mut trailers,
                yt_dlp,
                &key,
                &video_id,
                "search",
                &title,
                &settings["quality"],
                &state.cancel,
            )
            .await?;
            let url = trailers.media_url("cache", &entry.file);
            serve_entry(&entry, url, false)
        }
    }
}

fn serve_entry(entry: &CacheEntry, url: Option<String>, preempt: bool) -> Result<Value, String> {
    let Some(url) = url else {
        return Err("trailer media server is unavailable".into());
    };
    Ok(candidate_payload(
        &trailer_name(&entry.title, entry.origin()),
        &url,
        &entry.mime,
        entry.height,
        preempt,
    ))
}

async fn download_entry(
    trailers: &mut Trailers,
    yt_dlp: &mut dyn YtDlp,
    key: &str,
    video_id: &str,
    origin: &str,
    title: &str,
    quality: &Value,
    cancel: &CancellationToken,
) -> Result<CacheEntry, String> {
    start_server(trailers, cancel).await?;
    let cap = height_cap(quality);
    let downloaded = yt_dlp.download(video_id, cap, &trailers.dir, key).await?;
    let file = downloaded
        .path
        .file_name()
        .and_then(|name| name.to_str())
        .map(str::to_owned)
        .ok_or("trailer file name is unavailable")?;
    let entry = CacheEntry {
        video_id: video_id.to_owned(),
        origin: origin.to_owned(),
        title: title.to_owned(),
        file,
        mime: mime_for_file(&downloaded.path).to_owned(),
        height: downloaded.height,
        bytes: downloaded.bytes,
        resolved_at: chrono::Utc::now().timestamp(),
    };
    trailers.entries.insert(key.to_owned(), entry.clone());
    trailers.save().await?;
    Ok(entry)
}

pub fn trailer_app_key(app_id: &Value) -> Result<String, String> {
    let key = crate::matching::py_string(app_id);
    let id = key
        .trim()
        .parse::<u64>()
        .map_err(|_| "invalid trailer app id")?;
    if id == 0 || id > u32::MAX as u64 {
        return Err("invalid trailer app id".into());
    }
    Ok(id.to_string())
}

fn find_local_file(state: &AppState, folder: &str, key: &str, title: &str) -> Option<PathBuf> {
    if folder.is_empty() || folder.len() > MAX_FOLDER_CHARS || folder.contains('\0') {
        return None;
    }
    let expanded = expand_home(folder, &state.env.home);
    let title = title.trim();
    let mut candidates: Vec<PathBuf> = Vec::new();
    for extension in ["mp4", "webm"] {
        candidates.push(expanded.join(format!("{key}.{extension}")));
        if !title.is_empty() {
            candidates.push(expanded.join(format!("{title}.{extension}")));
        }
    }
    candidates.into_iter().find(|path| {
        std::fs::metadata(path)
            .map(|meta| meta.is_file())
            .unwrap_or(false)
    })
}

fn expand_home(path: &str, home: &Path) -> PathBuf {
    if let Some(rest) = path.strip_prefix("~/") {
        return home.join(rest);
    }
    if path == "~" {
        return home.to_owned();
    }
    PathBuf::from(path)
}

/// Removes a game's cached trailer after its manual reference changed.
pub async fn invalidate_for_metadata_change(state: &AppState, key: &str) {
    let mut trailers = state.trailers.lock().await;
    if !trailers.available() {
        return;
    }
    trailers.load().await;
    if trailers.invalidate(key).await {
        let _ = trailers.save().await;
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rpc::dispatch;
    use crate::state::AppState;
    use decky_plugin::Env;
    use serde_json::json;
    use std::sync::Arc;

    #[derive(Default)]
    struct FakeYtDlp {
        search_ids: Vec<String>,
        downloads: Vec<String>,
    }

    impl YtDlp for FakeYtDlp {
        fn search<'a>(&'a mut self, _query: &'a str) -> BoxFuture<'a, Result<String, String>> {
            async move {
                self.search_ids
                    .first()
                    .cloned()
                    .ok_or_else(|| "no result".to_owned())
            }
            .boxed()
        }

        fn download<'a>(
            &'a mut self,
            video_id: &'a str,
            height_cap: i64,
            dir: &'a Path,
            base: &'a str,
        ) -> BoxFuture<'a, Result<DownloadedVideo, String>> {
            async move {
                self.downloads.push(video_id.to_owned());
                let path = dir.join(format!("{base}.mp4"));
                std::fs::write(&path, b"0123456789abcdef").unwrap();
                Ok(DownloadedVideo {
                    path,
                    height: height_cap,
                    bytes: 16,
                })
            }
            .boxed()
        }
    }

    struct TestRoot(std::path::PathBuf);

    impl TestRoot {
        async fn state() -> (Self, Arc<AppState>) {
            static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let base = std::env::var_os("TMPDIR")
                .map(std::path::PathBuf::from)
                .unwrap_or_else(|| "/var/tmp/omp-1000".into());
            let root = Self(base.join(format!(
                "trailer-state-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            )));
            std::fs::create_dir_all(&root.0).unwrap();
            let state = AppState::new(Env {
                plugin_settings_dir: root.0.join("settings"),
                plugin_runtime_dir: root.0.join("runtime"),
                plugin_log_dir: root.0.join("logs"),
                home: root.0.join("home"),
                plugin_version: "0.8.1".into(),
                ..Default::default()
            })
            .unwrap();
            state.initialize().await.unwrap();
            (root, state)
        }
    }

    impl Drop for TestRoot {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    async fn enable_youtube(state: &Arc<AppState>, settings: Value) {
        dispatch(Arc::clone(state), "set_trailer_settings", vec![settings])
            .await
            .unwrap();
    }

    fn youtube_settings() -> Value {
        json!({
            "enabled": true, "detailEnabled": true, "homeEnabled": false,
            "audioEnabled": false, "hideLogoDuringTrailer": false, "quality": "auto",
            "detailFadeInDelaySeconds": 3, "homeFadeInDelaySeconds": 3,
            "youtubeEnabled": true, "youtubeSearchEnabled": true, "localTrailerFolder": "",
        })
    }

    async fn shutdown(state: &AppState) {
        state.shutdown().await.unwrap();
    }

    #[test]
    fn youtube_video_id_accepts_raw_ids_and_links() {
        assert_eq!(
            youtube_video_id("dQw4w9WgXcQ"),
            Some("dQw4w9WgXcQ".to_owned())
        );
        assert_eq!(
            youtube_video_id("https://www.youtube.com/watch?v=dQw4w9WgXcQ&t=1s"),
            Some("dQw4w9WgXcQ".to_owned())
        );
        assert_eq!(
            youtube_video_id("https://youtu.be/dQw4w9WgXcQ?si=2"),
            Some("dQw4w9WgXcQ".to_owned())
        );
        assert_eq!(
            youtube_video_id("https://www.youtube.com/shorts/dQw4w9WgXcQ"),
            Some("dQw4w9WgXcQ".to_owned())
        );
        assert_eq!(
            youtube_video_id("https://m.youtube.com/watch?v=dQw4w9WgXcQ"),
            Some("dQw4w9WgXcQ".to_owned())
        );
        assert_eq!(
            youtube_video_id("https://youtube.com/embed/dQw4w9WgXcQ"),
            Some("dQw4w9WgXcQ".to_owned())
        );
        assert_eq!(youtube_video_id("not a link"), None);
        assert_eq!(
            youtube_video_id("https://youtube.com/results?search_query=x"),
            None
        );
        assert_eq!(youtube_video_id("https://vimeo.com/12345"), None);
        assert_eq!(youtube_video_id(""), None);
    }

    #[tokio::test]
    async fn manual_reference_beats_a_search_entry_and_replaces_it() {
        let (_root, state) = TestRoot::state().await;
        enable_youtube(&state, youtube_settings()).await;
        let mut yt_dlp = FakeYtDlp {
            search_ids: vec!["searched123".into()],
            downloads: Vec::new(),
        };

        // An automatic search caches an origin="search" entry.
        let found = find_game_trailer(
            &state,
            &mut yt_dlp,
            &json!(65540),
            "Hollow Knight",
            None,
            Mode::Search,
        )
        .await
        .unwrap();
        assert_eq!(found["preempt"], json!(false));
        let url = found["candidates"][0]["url"].as_str().unwrap().to_owned();
        assert!(url.starts_with("http://127.0.0.1:"));
        let entries = state.trailers.lock().await;
        assert_eq!(entries.entries["65540"].origin, "search");
        drop(entries);

        // A manual reference always wins over the search entry.
        let found = find_game_trailer(
            &state,
            &mut yt_dlp,
            &json!(65540),
            "Hollow Knight",
            Some("https://youtu.be/manual00000"),
            Mode::Preempt,
        )
        .await
        .unwrap();
        assert_eq!(found["preempt"], json!(true));
        assert_eq!(
            yt_dlp.downloads,
            vec!["searched123".to_owned(), "manual00000".to_owned()]
        );

        let entries = state.trailers.lock().await;
        let entry = entries.entries.get("65540").unwrap();
        assert_eq!(entry.origin, "manual");
        assert_eq!(entry.video_id, "manual00000");
        drop(entries);

        // The cached manual entry serves without another download.
        let found = find_game_trailer(
            &state,
            &mut FakeYtDlp::default(),
            &json!(65540),
            "Hollow Knight",
            Some("manual00000"),
            Mode::Preempt,
        )
        .await
        .unwrap();
        assert_eq!(found["preempt"], json!(true));
        shutdown(&state).await;
    }

    #[tokio::test]
    async fn stale_manual_entry_is_cleared_when_the_reference_is_absent() {
        let (_root, state) = TestRoot::state().await;
        enable_youtube(&state, youtube_settings()).await;
        let mut yt_dlp = FakeYtDlp::default();
        find_game_trailer(
            &state,
            &mut yt_dlp,
            &json!(65540),
            "Hollow Knight",
            Some("manual00000"),
            Mode::Preempt,
        )
        .await
        .unwrap();
        let result = find_game_trailer(
            &state,
            &mut yt_dlp,
            &json!(65540),
            "Hollow Knight",
            None,
            Mode::Preempt,
        )
        .await
        .unwrap();
        assert_eq!(result, Value::Null);
        let entries = state.trailers.lock().await;
        assert!(entries.entries.get("65540").is_none());
        drop(entries);
        shutdown(&state).await;
    }

    #[tokio::test]
    async fn local_folder_files_preempt_without_any_youtube_reference() {
        let (_root, state) = TestRoot::state().await;
        let folder = state.env.home.join("Videos").join("trailers");
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("65540.webm"), b"local-bytes").unwrap();
        let mut settings = youtube_settings();
        settings["localTrailerFolder"] = json!(folder.to_string_lossy());
        enable_youtube(&state, settings).await;

        let result = find_game_trailer(
            &state,
            &mut FakeYtDlp::default(),
            &json!(65540),
            "Hollow Knight",
            None,
            Mode::Preempt,
        )
        .await
        .unwrap();
        assert_eq!(result["preempt"], json!(true));
        assert_eq!(result["candidates"][0]["format"], json!("webm"));
        let url = result["candidates"][0]["url"].as_str().unwrap().to_owned();
        assert!(url.contains("/local/"));
        shutdown(&state).await;
    }

    #[tokio::test]
    async fn loopback_server_serves_ranges_and_rejects_foreign_tokens() {
        let (_root, state) = TestRoot::state().await;
        enable_youtube(&state, youtube_settings()).await;
        let media_dir = state.env.plugin_runtime_dir.join(MEDIA_DIR_NAME);
        std::fs::create_dir_all(&media_dir).unwrap();
        std::fs::write(media_dir.join("65540.mp4"), b"0123456789abcdef").unwrap();

        let mut trailers = state.trailers.lock().await;
        start_server(&mut trailers, &state.cancel).await.unwrap();
        let url = trailers.media_url("cache", "65540.mp4").unwrap();
        drop(trailers);

        let response = http_get(&url, None).await;
        assert!(response.starts_with("HTTP/1.1 200"));
        assert!(response.ends_with("0123456789abcdef"));

        let response = http_get(&url, Some("bytes=4-7")).await;
        assert!(response.starts_with("HTTP/1.1 206"));
        assert!(response.contains("Content-Range: bytes 4-7/16"));
        assert!(response.ends_with("4567"));

        let foreign = swap_token(&url, "00000000000000000000000000000000");
        let response = http_get(&foreign, None).await;
        assert!(response.starts_with("HTTP/1.1 404"));

        let traversal = url.replace("65540.mp4", "..%2f..%2fetc");
        let response = http_get(&traversal, None).await;
        assert!(response.starts_with("HTTP/1.1 404"));
        shutdown(&state).await;
    }

    fn swap_token(url: &str, token: &str) -> String {
        let segments: Vec<&str> = url.split('/').collect();
        format!(
            "http://{}/{}/{}/{}",
            segments[2], token, segments[4], segments[5]
        )
    }

    async fn http_get(url: &str, range: Option<&str>) -> String {
        let (authority, path) = url
            .strip_prefix("http://")
            .and_then(|rest| rest.split_once('/'))
            .unwrap();
        let (host, port) = authority.rsplit_once(':').unwrap();
        let path = format!("/{path}");
        let mut stream = TcpStream::connect((host, port.parse::<u16>().unwrap()))
            .await
            .unwrap();
        let request = match range {
            Some(range) => format!(
                "GET {path} HTTP/1.1\r\nHost: {host}\r\nRange: {range}\r\nConnection: close\r\n\r\n"
            ),
            None => format!("GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"),
        };
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.unwrap();
        String::from_utf8_lossy(&response).into_owned()
    }

    #[tokio::test]
    async fn find_game_trailer_rpc_reports_tools_and_clear_results() {
        let (_root, state) = TestRoot::state().await;
        enable_youtube(&state, youtube_settings()).await;

        let tools = dispatch(Arc::clone(&state), "get_trailer_media_tools", Vec::new())
            .await
            .unwrap();
        assert!(tools["ytDlp"].is_boolean());
        assert!(tools["ffmpeg"].is_boolean());

        // Invalid app ids are rejected outright.
        assert!(
            dispatch(
                Arc::clone(&state),
                "find_game_trailer",
                vec![json!(0), json!("T")]
            )
            .await
            .is_err()
        );
        assert!(
            dispatch(
                Arc::clone(&state),
                "find_game_trailer",
                vec![json!("x"), json!("T")]
            )
            .await
            .is_err()
        );

        // Without a manual reference and with search disabled there is no media.
        let mut settings = youtube_settings();
        settings["youtubeSearchEnabled"] = json!(false);
        enable_youtube(&state, settings).await;
        let result = dispatch(
            Arc::clone(&state),
            "find_game_trailer",
            vec![
                json!(65540),
                json!("Hollow Knight"),
                Value::Null,
                json!("search"),
            ],
        )
        .await
        .unwrap();
        assert_eq!(result, Value::Null);

        let cleared = dispatch(
            Arc::clone(&state),
            "clear_youtube_trailer_cache",
            vec![json!(65540)],
        )
        .await
        .unwrap();
        assert_eq!(cleared["ok"], json!(true));
        assert_eq!(cleared["cleared"], json!(false));
        shutdown(&state).await;
    }

    #[tokio::test]
    async fn disabled_youtube_setting_returns_no_media() {
        let (_root, state) = TestRoot::state().await;
        let result = find_game_trailer(
            &state,
            &mut FakeYtDlp::default(),
            &json!(65540),
            "Hollow Knight",
            Some("manual00000"),
            Mode::Preempt,
        )
        .await
        .unwrap();
        assert_eq!(result, Value::Null);
        shutdown(&state).await;
    }

    #[tokio::test]
    async fn saving_metadata_with_a_new_youtube_trailer_invalidates_the_cache() {
        let (_root, state) = TestRoot::state().await;
        enable_youtube(&state, youtube_settings()).await;
        let mut yt_dlp = FakeYtDlp {
            search_ids: vec!["searched123".into()],
            downloads: Vec::new(),
        };
        find_game_trailer(
            &state,
            &mut yt_dlp,
            &json!(65540),
            "Hollow Knight",
            None,
            Mode::Search,
        )
        .await
        .unwrap();
        let media_dir = state.env.plugin_runtime_dir.join(MEDIA_DIR_NAME);
        assert!(media_dir.join("65540.mp4").is_file());

        let saved = dispatch(
            Arc::clone(&state),
            "save_metadata",
            vec![
                json!(65540),
                json!({"title":"Hollow Knight","youtube_trailer":"https://youtu.be/other000000"}),
            ],
        )
        .await
        .unwrap();
        assert_eq!(saved["youtube_trailer"], json!("other000000"));

        let trailers = state.trailers.lock().await;
        assert!(trailers.entries.get("65540").is_none());
        drop(trailers);
        assert!(!media_dir.join("65540.mp4").exists());

        // Saving again without changing the reference leaves the entry alone.
        let mut yt_dlp = FakeYtDlp::default();
        find_game_trailer(
            &state,
            &mut yt_dlp,
            &json!(65540),
            "Hollow Knight",
            Some("other000000"),
            Mode::Preempt,
        )
        .await
        .unwrap();
        dispatch(
            Arc::clone(&state),
            "save_metadata",
            vec![
                json!(65540),
                json!({"title":"Hollow Knight","youtube_trailer":"other000000"}),
            ],
        )
        .await
        .unwrap();
        let trailers = state.trailers.lock().await;
        assert_eq!(
            trailers
                .entries
                .get("65540")
                .map(|entry| entry.video_id.clone()),
            Some("other000000".to_owned())
        );
        drop(trailers);
        shutdown(&state).await;
    }

    #[tokio::test]
    async fn invalid_youtube_references_are_dropped_from_metadata() {
        let (_root, state) = TestRoot::state().await;
        let saved = dispatch(
            Arc::clone(&state),
            "save_metadata",
            vec![
                json!(65540),
                json!({"title":"Hollow Knight","youtube_trailer":"definitely not a link"}),
            ],
        )
        .await
        .unwrap();
        assert!(saved.get("youtube_trailer").is_none());

        let saved = dispatch(
            Arc::clone(&state),
            "save_metadata",
            vec![
                json!(65540),
                json!({"title":"Hollow Knight","youtube_trailer":""}),
            ],
        )
        .await
        .unwrap();
        assert!(saved.get("youtube_trailer").is_none());
        shutdown(&state).await;
    }

    #[tokio::test]
    async fn height_cap_follows_the_quality_ladder() {
        assert_eq!(height_cap(&json!("auto")), 480);
        assert_eq!(height_cap(&json!(720)), 720);
        assert_eq!(height_cap(&json!(2160)), 2160);
        assert_eq!(height_cap(&json!(999999)), 2160);
        assert_eq!(height_cap(&json!(120.0)), 240);
    }
}
