// 纯 MoonBit 异步 S3 客户端（无 curl / 无 C stub）。
//
// 职责边界：
//   - 签名与 URL/头构造：全部委托给 turbofish/s3store 的 sigv4_sign_request，
//     本包不重新实现 SigV4（也不做 canonical 化）。
//   - 传输：moonbitlang/async 的 @http.Client 持久连接（每槽位一条 TCP/TLS）。
//   - 状态码语义、重试/退避、ListObjectsV2 分页。
//
// 设计要点：
//   - S3Client::send 接收一个“重新构造请求”的闭包，每次重试都重新签名
//     （同时刷新 x-amz-date），因此 body 天然可重放。
//   - max_inflight 个连接槽位；每个槽位带一把 @async.Mutex，槽位间可并发，
//     槽位内串行（HTTP/1.1 一条连接同时只能有一个请求）。
//   - 网络错误 / 5xx 时会丢弃该槽位连接（关闭并在下次请求时重连）。

///|
/// 客户端错误：非 2xx 且不属于“明确业务语义”的状态码一律 raise 此类型。
pub suberror S3ClientError {
  /// (status, 请求方法与响应的简短描述)
  HttpStatus(Int, String)
  /// 无法解析的响应（例如缺少 Content-Length 语义的畸形响应）
  MalformedResponse(String)
}

///|
/// S3 Class A/B operation counters and retry metrics for a single client.
/// All fields are mutable for in-place increment (no atomics needed in
/// single-threaded async event loop).
pub struct S3Metrics {
  /// Class A: PUT, DELETE, LIST (cost-tier A in S3 pricing)
  mut class_a_puts : Int64
  mut class_a_lists : Int64
  /// Class B: GET, HEAD (cost-tier B in S3 pricing)
  mut class_b_gets : Int64
  mut class_b_ranges : Int64
  /// Retry counters per retryable status
  mut retries_429 : Int64
  mut retries_503 : Int64
  /// Bytes transferred
  mut bytes_read : Int64
  mut bytes_written : Int64
  /// Last x-amz-request-id seen (empty if none)
  mut last_request_id : String
}

///|
pub fn S3Metrics::new() -> S3Metrics {
  {
    class_a_puts: 0L,
    class_a_lists: 0L,
    class_b_gets: 0L,
    class_b_ranges: 0L,
    retries_429: 0L,
    retries_503: 0L,
    bytes_read: 0L,
    bytes_written: 0L,
    last_request_id: "",
  }
}

///|
/// Serialise metrics as Prometheus text exposition format.
/// `ns_prefix` is prepended to each metric name (e.g. `"turbofish_s3"`).
pub fn S3Metrics::metrics_prometheus(
  self : S3Metrics,
  ns_prefix : String,
) -> String {
  let b = StringBuilder()
  fn line(name : String, help : String, value : Int64) {
    b.write_string("# HELP ")
    b.write_string(ns_prefix)
    b.write_char('_')
    b.write_string(name)
    b.write_char(' ')
    b.write_string(help)
    b.write_char('\n')
    b.write_string("# TYPE ")
    b.write_string(ns_prefix)
    b.write_char('_')
    b.write_string(name)
    b.write_string(" counter\n")
    b.write_string(ns_prefix)
    b.write_char('_')
    b.write_string(name)
    b.write_char(' ')
    b.write_string(value.to_string())
    b.write_char('\n')
  }
  line("class_a_puts", "Total S3 Class A PUT requests", self.class_a_puts)
  line("class_a_lists", "Total S3 Class A LIST requests", self.class_a_lists)
  line("class_b_gets", "Total S3 Class B GET requests", self.class_b_gets)
  line(
    "class_b_ranges",
    "Total S3 Class B Range GET requests",
    self.class_b_ranges,
  )
  line("retries_429", "Total S3 retries due to HTTP 429", self.retries_429)
  line("retries_503", "Total S3 retries due to HTTP 503", self.retries_503)
  line("bytes_read", "Total bytes read from S3", self.bytes_read)
  line("bytes_written", "Total bytes written to S3", self.bytes_written)
  b.to_string()
}

///|
/// 单个连接槽位（持久连接 + 串行锁）
pub struct S3Slot {
  mut client : @http.Client?
  lock : @async.Mutex
}

///|
/// 一次原始 HTTP 往返的结果
priv struct RawResponse {
  status : Int
  headers : Array[(String, String)]
  body : Bytes
}

///|
/// 默认 ListObjectsV2 单页大小
const DEFAULT_MAX_KEYS : Int = 1000

///|
/// 默认并发连接数（可通过 S3_MAX_INFLIGHT 环境变量覆盖）
const DEFAULT_MAX_INFLIGHT : Int = 32

///|
/// 默认最大尝试次数（1 次首次请求 + 最多 3 次重试）
const DEFAULT_MAX_ATTEMPTS : Int = 4

///|
/// 退避基数（毫秒）与上限
const BACKOFF_BASE_MS : Int = 50

const BACKOFF_CAP_MS : Int = 2000

///|
/// Retry-After 上限（毫秒）
const RETRY_AFTER_CAP_MS : Int = 60000

///|
fn parse_non_neg_int(s : String) -> Int? {
  let t = s.trim()
  if t.is_empty() {
    return None
  }
  let mut acc = 0
  for ch in t {
    if ch < '0' || ch > '9' {
      return None
    }
    let digit = ch.to_int() - '0'.to_int()
    if acc > (2147483647 - digit) / 10 {
      return Some(2147483647)
    }
    acc = acc * 10 + digit
  }
  Some(acc)
}

///|
fn parse_max_inflight(raw : String?) -> Int {
  match raw {
    Some(s) =>
      match parse_non_neg_int(s) {
        Some(v) => if v < 1 { DEFAULT_MAX_INFLIGHT } else { v }
        None => DEFAULT_MAX_INFLIGHT
      }
    None => DEFAULT_MAX_INFLIGHT
  }
}

///|
pub fn default_max_inflight() -> Int {
  parse_max_inflight(@env.get_env_var("S3_MAX_INFLIGHT"))
}

pub struct ClientLeaseHandler {
  acquire_fn : (String, String, Int64) -> Bool
  release_fn : (String, String) -> Bool
}

///|
/// 异步 S3 客户端
pub struct S3Client {
  scheme : String
  host : String
  bucket : String
  region : String
  creds : @s3store.S3Credentials
  max_inflight : Int
  max_attempts : Int
  now_amz_date : () -> String
  slots : Array[S3Slot]
  mut next_slot : Int
  pick : @async.Mutex
  mut conditional_writes_supported : Bool
  mut lease_coordinator : ClientLeaseHandler?
  mut owner_id : String
  /// Per-client observability counters (Class A/B + retry/bytes)
  metrics : S3Metrics
  /// Optional W3C traceparent to propagate on outgoing requests
  mut traceparent : String?
}

///|
/// 构造客户端。
///
/// - `endpoint`：`https://s3.amazonaws.com` / `http://127.0.0.1:9000`（可有尾斜杠）
/// - `max_inflight`：并发连接数上限（≥1）
/// - `max_attempts`：单次调用的最大尝试次数（≥1，含首次）
/// - `now_amz_date`：可选注入时钟（测试确定性用），默认取系统 UTC 时间
pub fn S3Client::new(
  endpoint : String,
  bucket : String,
  region : String,
  access_key : String,
  secret_key : String,
  max_inflight~ : Int = default_max_inflight(),
  max_attempts~ : Int = DEFAULT_MAX_ATTEMPTS,
  now_amz_date? : (() -> String)? = None,
) -> S3Client {
  let (scheme, host) = split_endpoint(endpoint)
  let n = if max_inflight < 1 { 1 } else { max_inflight }
  let slots : Array[S3Slot] = []
  for _ in 0..<n {
    slots.push({ client: None, lock: @async.Mutex::Mutex() })
  }
  {
    scheme,
    host,
    bucket,
    region,
    creds: { access_key: access_key, secret_key: secret_key },
    max_inflight: n,
    max_attempts: if max_attempts < 1 { 1 } else { max_attempts },
    now_amz_date: match now_amz_date {
      Some(f) => f
      None => fn() { default_amz_date() }
    },
    slots,
    next_slot: 0,
    pick: @async.Mutex::Mutex(),
    conditional_writes_supported: true,
    lease_coordinator: None,
    owner_id: "s3client-default",
    metrics: S3Metrics::new(),
    traceparent: None,
  }
}

///|
pub fn S3Client::set_conditional_writes_supported(
  self : S3Client,
  supported : Bool,
) -> Unit {
  self.conditional_writes_supported = supported
}

///|
pub fn S3Client::conditional_writes_supported(self : S3Client) -> Bool {
  self.conditional_writes_supported
}

///|
pub fn[L : @s3store.LeaseCoordinator] S3Client::set_lease_coordinator(
  self : S3Client,
  coordinator : L,
  owner_id~ : String = "s3client-default",
) -> Unit {
  self.lease_coordinator = Some({
    acquire_fn: fn(k, o, ttl) { coordinator.acquire(k, o, ttl) },
    release_fn: fn(k, o) { coordinator.release(k, o) },
  })
  self.owner_id = owner_id
}

///|
pub fn[L : @s3store.LeaseCoordinator] S3Client::with_lease_coordinator(
  self : S3Client,
  coordinator : L,
  owner_id~ : String = "s3client-default",
) -> S3Client {
  self.set_lease_coordinator(coordinator, owner_id~)
  self
}

///|
/// 关闭所有持久连接（幂等）。
pub fn S3Client::close(self : S3Client) -> Unit {
  for slot in self.slots {
    match slot.client {
      Some(c) => {
        c.close()
        slot.client = None
      }
      None => ()
    }
  }
}

///|
/// Expose the per-client S3 metrics counters.
pub fn S3Client::get_metrics(self : S3Client) -> S3Metrics {
  self.metrics
}

///|
/// Set (or clear) the W3C traceparent header to propagate on outgoing requests.
pub fn S3Client::set_traceparent(self : S3Client, tp : String?) -> Unit {
  self.traceparent = tp
}

///|
/// Get the current traceparent value.
pub fn S3Client::get_traceparent(self : S3Client) -> String? {
  self.traceparent
}

// ---------- URL / 请求构造 ----------

///|
/// 拆分 endpoint 为 (scheme, authority)，并去掉尾部路径/斜杠。
fn split_endpoint(endpoint : String) -> (String, String) {
  let e = endpoint.trim().to_owned()
  let (scheme, rest) = if e.has_prefix("http://") {
    ("http", e[7:].to_owned())
  } else if e.has_prefix("https://") {
    ("https", e[8:].to_owned())
  } else {
    ("https", e)
  }
  let auth = match rest.find("/") {
    Some(i) => rest[:i].to_owned()
    None => rest
  }
  (scheme, auth)
}

///|
/// 对象路径（与 s3store.S3Store::object_path 同规则：逐段百分号编码）。
fn S3Client::object_path(self : S3Client, key : String) -> String {
  if key == "" {
    return "/" + self.bucket
  }
  let b = StringBuilder()
  b.write_char('/')
  b.write_string(self.bucket)
  for seg in key.split("/") {
    b.write_char('/')
    b.write_string(@s3store.uri_encode(seg.to_owned(), true))
  }
  b.to_string()
}

///|
/// 统一签名入口：全部 URL / 头都来自 s3store.sigv4_sign_request。
fn S3Client::sign(
  self : S3Client,
  http_method : String,
  path : String,
  query : Array[(String, String)],
  extra_headers : Array[(String, String)],
  payload : Bytes,
) -> @s3store.SignedRequest {
  @s3store.sigv4_sign_request(
    http_method,
    self.scheme,
    self.host,
    path,
    query,
    extra_headers,
    payload,
    self.creds,
    self.region,
    "s3",
    (self.now_amz_date)(),
  )
}

///|
fn empty_payload() -> Bytes {
  Bytes::make(0, b'\x00')
}

///|
fn S3Client::build_get(
  self : S3Client,
  key : String,
  range_header : String?,
) -> @s3store.SignedRequest {
  let payload = empty_payload()
  let extra : Array[(String, String)] = [
    ("x-amz-content-sha256", @s3store.sha256_hex(payload)),
  ]
  match range_header {
    Some(r) => extra.push(("Range", r))
    None => ()
  }
  self.sign("GET", self.object_path(key), [], extra, payload)
}

///|
fn S3Client::build_put(
  self : S3Client,
  key : String,
  body : Bytes,
  if_match : String?,
  if_none_match : String?,
) -> @s3store.SignedRequest {
  let extra : Array[(String, String)] = [
    ("x-amz-content-sha256", @s3store.sha256_hex(body)),
  ]
  match if_match {
    Some(v) => extra.push(("If-Match", v))
    None => ()
  }
  match if_none_match {
    Some(v) => extra.push(("If-None-Match", v))
    None => ()
  }
  self.sign("PUT", self.object_path(key), [], extra, body)
}

///|
fn S3Client::build_put_vectored(
  self : S3Client,
  key : String,
) -> @s3store.SignedRequest {
  let amz_date = (self.now_amz_date)()
  let payload_hash = "UNSIGNED-PAYLOAD"
  let date_stamp = amz_date[:8].to_owned()
  let path = self.object_path(key)
  let headers : Array[(String, String)] = [
    ("host", self.host),
    ("x-amz-date", amz_date),
    ("x-amz-content-sha256", payload_hash),
  ]
  let canonical = @s3store.sigv4_canonical_request(
    "PUT", path, "", headers, payload_hash,
  )
  let scope = "\{date_stamp}/\{self.region}/s3/aws4_request"
  let sts = @s3store.sigv4_string_to_sign(amz_date, scope, canonical)
  let signing_key = @s3store.sigv4_signing_key(
    self.creds.secret_key,
    date_stamp,
    self.region,
    "s3",
  )
  let signature = @s3store.bytes_to_hex(
    @s3store.hmac_sha256(signing_key, @utf8.encode(sts)),
  )
  let (_, signed_names) = @s3store.canonical_header_block(headers)
  let authorization = "AWS4-HMAC-SHA256 Credential=\{self.creds.access_key}/\{scope}, SignedHeaders=\{signed_names}, Signature=\{signature}"
  headers.push(("Authorization", authorization))
  {
    http_method: "PUT",
    url: "\{self.scheme}://\{self.host}\{path}",
    headers,
    body: empty_payload(),
  }
}

///|
fn S3Client::build_delete(
  self : S3Client,
  key : String,
) -> @s3store.SignedRequest {
  let payload = empty_payload()
  let extra : Array[(String, String)] = [
    ("x-amz-content-sha256", @s3store.sha256_hex(payload)),
  ]
  self.sign("DELETE", self.object_path(key), [], extra, payload)
}

///|
fn S3Client::build_head(
  self : S3Client,
  key : String,
) -> @s3store.SignedRequest {
  let payload = empty_payload()
  let extra : Array[(String, String)] = [
    ("x-amz-content-sha256", @s3store.sha256_hex(payload)),
  ]
  self.sign("HEAD", self.object_path(key), [], extra, payload)
}

///|
fn S3Client::build_list(
  self : S3Client,
  prefix : String,
  max_keys : Int,
  continuation_token : String?,
) -> @s3store.SignedRequest {
  let payload = empty_payload()
  let query : Array[(String, String)] = [
    ("list-type", "2"),
    ("prefix", prefix),
    ("max-keys", max_keys.to_string()),
  ]
  match continuation_token {
    Some(t) => query.push(("continuation-token", t))
    None => ()
  }
  let extra : Array[(String, String)] = [
    ("x-amz-content-sha256", @s3store.sha256_hex(payload)),
  ]
  self.sign("GET", self.object_path(""), query, extra, payload)
}

// ---------- 传输 ----------

///|
fn request_method(m : String) -> @http.RequestMethod raise S3ClientError {
  match m {
    "GET" => @http.Get
    "HEAD" => @http.Head
    "PUT" => @http.Put
    "POST" => @http.Post
    "DELETE" => @http.Delete
    other => raise S3ClientError::MalformedResponse("unsupported method " + other)
  }
}

///|
/// 从 SignedRequest.url 中取 `path?query`（Host 由 @http.Client 自动设置）。
fn request_path(url : String) -> String {
  let after_scheme = match url.find("://") {
    Some(i) => url[i + 3:].to_owned()
    None => url
  }
  match after_scheme.find("/") {
    Some(i) => after_scheme[i:].to_owned()
    None => "/"
  }
}

///|
fn header_get(headers : Array[(String, String)], name : String) -> String? {
  for h in headers {
    if h.0.equal_ignore_ascii_case(name) {
      return Some(h.1)
    }
  }
  None
}

///|
/// 取一个连接槽位（并发上限 = 槽位数；同槽位串行）。
async fn S3Client::acquire(self : S3Client) -> S3Slot {
  self.pick.acquire()
  let n = self.slots.length()
  let idx = self.next_slot % n
  self.next_slot = (self.next_slot + 1) % n
  self.pick.release()
  let slot = self.slots[idx]
  slot.lock.acquire()
  slot
}

///|
async fn S3Client::ensure_client(
  self : S3Client,
  slot : S3Slot,
) -> @http.Client {
  match slot.client {
    Some(c) => c
    None => {
      let c = @http.Client::Client(self.scheme + "://" + self.host)
      slot.client = Some(c)
      c
    }
  }
}

///|
/// 丢弃（关闭）槽位上的连接，下次请求时重连。
fn discard_slot(slot : S3Slot) -> Unit {
  match slot.client {
    Some(c) => {
      c.close()
      slot.client = None
    }
    None => ()
  }
}

///|
/// 单次 HTTP 往返（支持多片零拷贝流式写入）。失败（网络错误）时关闭该槽位连接后把错误抛出。
async fn S3Client::raw_send_parts(
  self : S3Client,
  req : @s3store.SignedRequest,
  parts : Array[Bytes],
) -> RawResponse {
  let path = request_path(req.url)
  let meth = request_method(req.http_method)
  let headers : @http.Headers = Map([])
  for h in req.headers {
    let name = h.0.to_lower()
    if name == "host" {
      // Host 由 @http.Client 自动设置，不能重复添加
      continue
    }
    headers.set(@http.CaseInsensitiveString(name), h.1)
  }
  // Propagate W3C traceparent header when present
  match self.traceparent {
    Some(tp) => headers.set(@http.CaseInsensitiveString("traceparent"), tp)
    None => ()
  }
  let mut total_len = 0L
  for p in parts {
    total_len += p.length().to_int64()
  }
  // @http.Client 在没有 Content-Length 时会退回 chunked 编码，S3 不接受；
  // 这里显式声明（PUT 即使空 body 也声明 0，避免 411 Length Required）。
  // 该头未参与签名（S3 只校验 SignedHeaders 中的头），不影响 Authorization。
  let needs_length = total_len > 0L ||
    (meth is @http.Put || meth is @http.Post)
  if needs_length {
    headers.set(
      @http.CaseInsensitiveString("content-length"),
      total_len.to_string(),
    )
  }
  let slot = self.acquire()
  let attempt : Result[RawResponse, Error] = try {
    let client = self.ensure_client(slot)
    client.request(meth, path, extra_headers=headers)
    for part in parts {
      if part.length() > 0 {
        client.write(part)
      }
    }
    let resp = client.end_request()
    let data = client.read_all()
    let hs : Array[(String, String)] = []
    for k, v in resp.headers {
      hs.push((k.to_string(), v))
    }
    Ok({ status: resp.code, headers: hs, body: data.binary() })
  } catch {
    e => Err(e)
  }
  match attempt {
    Ok(r) => {
      slot.lock.release()
      self.metrics.bytes_written += total_len
      self.metrics.bytes_read += r.body.length().to_int64()
      match header_get(r.headers, "x-amz-request-id") {
        Some(rid) => self.metrics.last_request_id = rid
        None => ()
      }
      r
    }
    Err(e) => {
      discard_slot(slot)
      slot.lock.release()
      raise e
    }
  }
}

///|
fn is_ok_status(status : Int) -> Bool {
  status >= 200 && status < 300
}

///|
fn is_retryable_status(status : Int) -> Bool {
  status == 429 ||
  status == 500 ||
  status == 502 ||
  status == 503 ||
  status == 504
}

///|
fn parse_retry_after_ms(header : String?) -> Int? {
  match header {
    Some(v) =>
      match parse_non_neg_int(v) {
        Some(secs) => {
          let cap_secs = RETRY_AFTER_CAP_MS / 1000
          let ms = if secs > cap_secs {
            RETRY_AFTER_CAP_MS
          } else {
            secs * 1000
          }
          Some(ms)
        }
        None => None
      }
    None => None
  }
}

///|
fn backoff_delay_ms(attempt : Int) -> Int {
  let mut delay = BACKOFF_BASE_MS
  let mut i = 1
  while i < attempt && delay < BACKOFF_CAP_MS {
    delay = delay * 2
    i += 1
  }
  if delay > BACKOFF_CAP_MS {
    BACKOFF_CAP_MS
  } else {
    delay
  }
}

///|
/// 指数退避 + 抖动（0.75x..1.25x 区间内的离散抖动）；若存在 Retry-After 则优先遵守。
async fn S3Client::backoff(
  attempt : Int,
  retry_after : String?,
) -> Unit {
  match parse_retry_after_ms(retry_after) {
    Some(ms) => if ms > 0 { @async.sleep(ms) }
    None => {
      let delay = backoff_delay_ms(attempt)
      let base = delay - delay / 4
      let jitter = rand_below(delay / 2 + 1)
      @async.sleep(base + jitter)
    }
  }
}

///|
/// 0..<n 的均匀随机数（无则退化为 0）
fn rand_below(n : Int) -> Int {
  if n <= 1 {
    return 0
  }
  match @env.rand(8) {
    Some(b) => {
      let mut acc = 0UL
      for i in 0..<8 {
        acc = (acc << 8) | b.get(i).unwrap_or(b'\x00').to_int().to_uint64()
      }
      (acc % n.to_uint64()).to_int()
    }
    None => 0
  }
}

///|
/// 发送（带重试）：每次尝试都重新签名，因此 body 可重放。
///
/// 重试条件：429 / 500 / 502 / 503 / 504 / 网络错误。
async fn S3Client::send_parts(
  self : S3Client,
  build : () -> @s3store.SignedRequest,
  parts_override : Array[Bytes]?,
) -> RawResponse {
  let mut attempt = 1
  while attempt <= self.max_attempts {
    let req = build()
    let parts = match parts_override {
      Some(ps) => ps
      None => if req.body.length() > 0 { [req.body] } else { [] }
    }
    let res : Result[RawResponse, Error] = try {
      Ok(self.raw_send_parts(req, parts))
    } catch {
      e => Err(e)
    }
    let should_retry = match res {
      Ok(r) => is_retryable_status(r.status)
      // 本版本 async 的 cancellation 不是 Error（见 catch 语义），
      // 因此 Err 分支就是网络/协议错误，可重试。
      Err(_) => true
    }
    if !should_retry || attempt >= self.max_attempts {
      match res {
        Ok(r) => return r
        Err(e) => raise e
      }
    }
    match res {
      Ok(r) =>
        if r.status == 429 {
          self.metrics.retries_429 += 1L
        } else if r.status == 503 {
          self.metrics.retries_503 += 1L
        }
      Err(_) => ()
    }
    let retry_after = match res {
      Ok(r) => header_get(r.headers, "retry-after")
      Err(_) => None
    }
    S3Client::backoff(attempt, retry_after)
    attempt += 1
  }
  raise S3ClientError::MalformedResponse("retry loop exhausted")
}

///|
async fn S3Client::send(
  self : S3Client,
  build : () -> @s3store.SignedRequest,
) -> RawResponse {
  self.send_parts(build, None)
}

///|
/// 构造错误描述（含响应体前缀，便于定位 S3 错误码）
fn describe_status(req_desc : String, r : RawResponse) -> String {
  let text = @utf8.decode_lossy(r.body.exact_view())
  let snippet = if text.length() > 512 { text[:512].to_owned() } else { text }
  "\{req_desc} -> HTTP \{r.status}: \{snippet}"
}

///|
fn ensure_ok(req_desc : String, r : RawResponse) -> Unit raise S3ClientError {
  if !is_ok_status(r.status) {
    raise S3ClientError::HttpStatus(r.status, describe_status(req_desc, r))
  }
}

///|
fn slice_bytes(body : Bytes, offset : Int, len : Int) -> Bytes {
  if offset >= body.length() || len <= 0 {
    return Bytes::make(0, b'\x00')
  }
  let end = if offset + len > body.length() {
    body.length()
  } else {
    offset + len
  }
  body.unsafe_view(start=offset, end=end).to_owned()
}

// ---------- 公开 API ----------

///|
/// GetObject：200/206 → Some(body)；404/416 → None；其他非 2xx → raise。
pub async fn S3Client::get(self : S3Client, key : String) -> Bytes? {
  self.metrics.class_b_gets += 1L
  let r = self.send(fn() { self.build_get(key, None) })
  if r.status == 200 || r.status == 206 {
    Some(r.body)
  } else if r.status == 404 || r.status == 416 {
    None
  } else {
    raise S3ClientError::HttpStatus(r.status, describe_status("GET " + key, r))
  }
}

///|
/// Range 头：`bytes=<offset>-<offset+len-1>`（闭区间）
pub fn range_header(offset : Int, len : Int) -> String {
  "bytes=\{offset}-\{offset + len - 1}"
}

///|
/// GetObject(range)：`Range: bytes=off-(off+len-1)`。
/// 206 → body；服务端忽略 Range 返回 200 → 本地切片；404/416 → None。
pub async fn S3Client::get_range(
  self : S3Client,
  key : String,
  offset : Int,
  len : Int,
) -> Bytes? {
  if len <= 0 {
    return Some(Bytes::make(0, b'\x00'))
  }
  self.metrics.class_b_ranges += 1L
  let r = self.send(fn() { self.build_get(key, Some(range_header(offset, len))) })
  match r.status {
    200 => Some(slice_bytes(r.body, offset, len))
    206 => Some(r.body)
    404 | 416 => None
    s =>
      raise S3ClientError::HttpStatus(
        s,
        describe_status("GET(range) " + key, r),
      )
  }
}

///|
/// PutObject：2xx 成功，其他 raise。
pub async fn S3Client::put(
  self : S3Client,
  key : String,
  body : Bytes,
) -> Unit {
  self.metrics.class_a_puts += 1L
  let r = self.send(fn() { self.build_put(key, body, None, None) })
  ensure_ok("PUT " + key, r)
}

///|
/// 分片零拷贝 PutObject：计算总 Content-Length 并逐片流式写入 HTTP 连接，
/// 避免将多个 Bytes 切片拼接为单个大缓冲区。2xx 返回 true，其余返回 false。
pub async fn S3Client::put_vectored(
  self : S3Client,
  key : String,
  parts : Array[Bytes],
) -> Bool {
  self.metrics.class_a_puts += 1L
  let r = self.send_parts(
    fn() { self.build_put_vectored(key) },
    Some(parts),
  )
  is_ok_status(r.status)
}

///|
/// 条件写（CAS）：
/// - `expected=None` → `If-None-Match: *`（仅当对象不存在时创建）
/// - `expected=Some(v)` → `If-Match: <v>`（仅当当前版本为 v 时更新）
/// 200/204 → true；409/412 → false；
/// 若服务端返回 501/400（如部分 MinIO/旧 S3 兼容实现）且配置了 `lease_coordinator`，
/// 则自动降级为 lease 仲裁（与 `S3Store::put_if_match_lease` 对齐）；其他非 2xx → raise。
pub async fn S3Client::put_if_match(
  self : S3Client,
  key : String,
  body : Bytes,
  expected : String?,
) -> Bool {
  if self.conditional_writes_supported {
    self.metrics.class_a_puts += 1L
    let r = self.send(fn() {
      match expected {
        None => self.build_put(key, body, None, Some("*"))
        Some(v) => self.build_put(key, body, Some(v), None)
      }
    })
    if is_ok_status(r.status) {
      true
    } else if r.status == 409 || r.status == 412 {
      false
    } else if (r.status == 501 || r.status == 400) &&
      self.lease_coordinator is Some(_) {
      self.conditional_writes_supported = false
      self.put_if_match_lease(key, body, expected)
    } else {
      raise S3ClientError::HttpStatus(
        r.status,
        describe_status("PUT(if-match) " + key, r),
      )
    }
  } else {
    self.put_if_match_lease(key, body, expected)
  }
}

///|
async fn S3Client::put_if_match_lease(
  self : S3Client,
  key : String,
  body : Bytes,
  expected : String?,
) -> Bool {
  match self.lease_coordinator {
    None => false
    Some(coord) => {
      if !(coord.acquire_fn)(key, self.owner_id, 30000L) {
        return false
      }
      let res = try {
        let cur_ver = self.head_version(key)
        let matched = match expected {
          None => cur_ver is None
          Some(exp) =>
            match cur_ver {
              Some(v) => v == exp
              None => false
            }
        }
        if !matched {
          Ok(false)
        } else {
          let r = self.send(fn() { self.build_put(key, body, None, None) })
          Ok(is_ok_status(r.status))
        }
      } catch {
        e => Err(e)
      }
      let _ = (coord.release_fn)(key, self.owner_id)
      match res {
        Ok(ok) => ok
        Err(e) => raise e
      }
    }
  }
}

///|
/// DeleteObject：2xx 或 404（幂等）成功，其他 raise。
pub async fn S3Client::delete(self : S3Client, key : String) -> Unit {
  let r = self.send(fn() { self.build_delete(key) })
  if is_ok_status(r.status) || r.status == 404 {
    ()
  } else {
    raise S3ClientError::HttpStatus(
      r.status,
      describe_status("DELETE " + key, r),
    )
  }
}

///|
/// HeadObject → ETag（版本串）；不存在 → None。
pub async fn S3Client::head_version(self : S3Client, key : String) -> String? {
  let r = self.send(fn() { self.build_head(key) })
  if r.status == 200 {
    header_get(r.headers, "etag")
  } else if r.status == 404 {
    None
  } else {
    raise S3ClientError::HttpStatus(
      r.status,
      describe_status("HEAD " + key, r),
    )
  }
}

///|
/// ListObjectsV2：按 `<IsTruncated>` / `<NextContinuationToken>` 自动翻页，
/// 返回所有 `<Key>`（不含 CommonPrefixes，本客户端不设 delimiter）。
pub async fn S3Client::list(
  self : S3Client,
  prefix : String,
) -> Array[String] {
  let out : Array[String] = []
  let mut token : String? = None
  let mut pages = 0
  while true {
    self.metrics.class_a_lists += 1L
    let r = self.send(fn() { self.build_list(prefix, DEFAULT_MAX_KEYS, token) })
    if !is_ok_status(r.status) {
      raise S3ClientError::HttpStatus(
        r.status,
        describe_status("LIST " + prefix, r),
      )
    }
    let xml = @utf8.decode_lossy(r.body.exact_view())
    for k in xml_tag_values(xml, "Key") {
      out.push(k)
    }
    let truncated = match xml_first_value(xml, "IsTruncated") {
      Some(v) => v.trim() == "true"
      None => false
    }
    let next = xml_first_value(xml, "NextContinuationToken")
    pages += 1
    if !truncated || next is None || pages > 100000 {
      break
    }
    token = next
  }
  out
}

// ---------- @store.ObjectStore / @store.BatchStore ----------
//
// S3Client 天生就是异步网络客户端，因此它就是 `@store.ObjectStore` 的原生实现：
// 单键方法直接复用上面的 async 实现（签名一一对应），批量方法（get_many /
// get_range_many / put_many）用协程真并发执行——**不是顺序循环**：
//
// - 每个请求一个 task，`@async.Semaphore` 把同时在飞的请求数限制在
//   `max_inflight`；底层连接槽位（slots）本身也是 max_inflight 条持久连接，
//   两处限流一致，不会互相阻塞（无限嵌套等待）。
// - 结果按**输入原下标**写入预分配数组：不压缩、不重排，缺失 key（404）
//   的 None 停在原位，与单键 get / get_range 语义逐位一致（见 store/batch.mbt 契约）。
// - 任一批次内请求失败（raise S3ClientError）会让 task group 整体失败并取消其余任务，
//   调用方据此重试整批；不会静默吞掉错误。

///|
/// 并发批处理内核：为 `count` 个下标各起一个协程，同时在飞数 ≤ `max_inflight`。
/// `job` 必须按原下标写回结果（由调用方预分配数组），这里不做任何重排。
async fn S3Client::for_each_inflight(
  self : S3Client,
  count : Int,
  job : async (Int) -> Unit,
) -> Unit {
  if count <= 0 {
    return
  }
  let inflight = @async.Semaphore::Semaphore(self.max_inflight)
  @async.with_task_group(fn (group) {
    for i in 0..<count {
      let idx = i
      group.spawn_bg(async fn () {
        inflight.acquire()
        job(idx)
        inflight.release()
      })
    }
  })
}

///|
impl @store.ObjectStore for S3Client with fn get(
  self : S3Client,
  key : String,
) -> Bytes? {
  self.get(key)
}

///|
impl @store.ObjectStore for S3Client with fn put(
  self : S3Client,
  key : String,
  value : Bytes,
) -> Unit {
  self.put(key, value)
}

///|
/// 注意参数顺序：trait 是 `(key, expected, value)`，而 S3Client 自己的
/// `put_if_match` 是 `(key, body, expected)`。二者相反，这里显式换位。
impl @store.ObjectStore for S3Client with fn put_if_match(
  self : S3Client,
  key : String,
  expected : String?,
  value : Bytes,
) -> Bool {
  self.put_if_match(key, value, expected)
}

///|
impl @store.ObjectStore for S3Client with fn get_range(
  self : S3Client,
  key : String,
  offset : Int,
  len : Int,
) -> Bytes? {
  self.get_range(key, offset, len)
}

///|
impl @store.ObjectStore for S3Client with fn list(
  self : S3Client,
  prefix : String,
) -> Array[String] {
  self.list(prefix)
}

///|
impl @store.ObjectStore for S3Client with fn delete(
  self : S3Client,
  key : String,
) -> Unit {
  self.delete(key)
}

///|
impl @store.ObjectStore for S3Client with fn head_version(
  self : S3Client,
  key : String,
) -> String? {
  self.head_version(key)
}

///|
/// ObjectStore 的批量整读：委托给 @store.BatchStore 的并发实现（同一套调度，
/// 只保留一个实现，避免 ObjectStore / BatchStore 两份逻辑漂移）。
impl @store.ObjectStore for S3Client with fn get_many(
  self : S3Client,
  keys : Array[String],
) -> Array[Bytes?] {
  @store.BatchStore::get_many(self, keys)
}

///|
/// ObjectStore 的批量范围读：同样委托给 @store.BatchStore。
impl @store.ObjectStore for S3Client with fn get_range_many(
  self : S3Client,
  ranges : Array[(String, Int, Int)],
) -> Array[Bytes?] {
  @store.BatchStore::get_range_many(self, ranges)
}

///|
/// 真并发批量写入：n 个 PutObject 同时在飞（≤ max_inflight）。
impl @store.ObjectStore for S3Client with fn put_many(
  self : S3Client,
  items : Array[(String, Bytes)],
) -> Unit {
  self.for_each_inflight(items.length(), async fn (i) {
    let (key, value) = items[i]
    self.put(key, value)
  })
}

///|
/// 真并发批量整读：n 个 GetObject 同时在飞（≤ max_inflight），结果按原下标写回。
impl @store.BatchStore for S3Client with fn get_many(
  self : S3Client,
  keys : Array[String],
) -> Array[Bytes?] {
  let n = keys.length()
  let out : Array[Bytes?] = Array(capacity=n)
  for _ in 0..<n {
    out.push(None)
  }
  self.for_each_inflight(n, async fn (i) {
    let v = self.get(keys[i])
    out[i] = v
  })
  out
}

///|
/// 真并发批量范围读：元素为 (key, offset, len)，与单键 get_range 逐位一致。
impl @store.BatchStore for S3Client with fn get_range_many(
  self : S3Client,
  ranges : Array[(String, Int, Int)],
) -> Array[Bytes?] {
  let n = ranges.length()
  let out : Array[Bytes?] = Array(capacity=n)
  for _ in 0..<n {
    out.push(None)
  }
  self.for_each_inflight(n, async fn (i) {
    let (key, offset, len) = ranges[i]
    let v = self.get_range(key, offset, len)
    out[i] = v
  })
  out
}

pub extend S3Client with @turbofish/store.ObjectStore::{
  get_many,
  get_range_many,
  put_many,
}
