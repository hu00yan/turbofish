// W3C Distributed Tracing (traceparent) + Server-Timing span collector.
//
// traceparent format (W3C Trace Context Level 1):
//   {version}-{trace-id}-{parent-id}-{flags}
//   e.g. "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
//
// SpanCollector records per-request phase durations (microseconds) and can
// serialise them to Server-Timing header format or JSON.

// ---------- TraceContext ----------

///|
/// W3C Trace Context `traceparent` parsed representation.
pub struct TraceContext {
  /// 32 hex chars (128-bit)
  trace_id : String
  /// 16 hex chars (64-bit)
  span_id : String
  /// true when sampled (flags bit 0 set)
  sampled : Bool
}

///|
fn is_hex_char(c : Char) -> Bool {
  (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

///|
fn all_hex(s : String, expected_len : Int) -> Bool {
  if s.length() != expected_len {
    return false
  }
  for c in s {
    if !is_hex_char(c) {
      return false
    }
  }
  true
}

///|
/// Parse a W3C `traceparent` header value.
/// Returns `None` for malformed or unsupported version headers.
pub fn parse_traceparent(header : String) -> TraceContext? {
  // Split on '-'
  let parts : Array[String] = []
  let cur = StringBuilder()
  for c in header {
    if c == '-' {
      parts.push(cur.to_string())
      cur.reset()
    } else {
      cur.write_char(c)
    }
  }
  parts.push(cur.to_string())
  if parts.length() != 4 {
    return None
  }
  let version = parts[0]
  let trace_id = parts[1]
  let span_id = parts[2]
  let flags = parts[3]
  // version must be exactly "00" (we reject "ff" as the spec says)
  if version != "00" {
    return None
  }
  if !all_hex(trace_id, 32) {
    return None
  }
  if !all_hex(span_id, 16) {
    return None
  }
  if !all_hex(flags, 2) {
    return None
  }
  // All-zero trace-id or span-id are invalid per spec
  let all_zero_trace = trace_id == "00000000000000000000000000000000"
  let all_zero_span = span_id == "0000000000000000"
  if all_zero_trace || all_zero_span {
    return None
  }
  let flags_byte = parse_hex_byte(flags[0], flags[1])
  Some({ trace_id, span_id, sampled: (flags_byte & 1) == 1 })
}

///|
fn parse_hex_byte(hi : UInt16, lo : UInt16) -> Int {
  hex_digit(hi.to_int()) * 16 + hex_digit(lo.to_int())
}

///|
fn hex_digit(c : Int) -> Int {
  if c >= '0'.to_int() && c <= '9'.to_int() {
    c - '0'.to_int()
  } else if c >= 'a'.to_int() && c <= 'f'.to_int() {
    c - 'a'.to_int() + 10
  } else if c >= 'A'.to_int() && c <= 'F'.to_int() {
    c - 'A'.to_int() + 10
  } else {
    0
  }
}

///|
/// Format a `TraceContext` as a W3C `traceparent` header value.
pub fn format_traceparent(ctx : TraceContext) -> String {
  let flags = if ctx.sampled { "01" } else { "00" }
  "00-" + ctx.trace_id + "-" + ctx.span_id + "-" + flags
}

///|
/// Generate a hex string of `nibbles` nibbles (must be even, using random_u64).
fn rand_hex(nibbles : Int) -> String {
  let b = StringBuilder()
  let mut remaining = nibbles
  while remaining > 0 {
    let r = random_u64()
    // Each u64 gives 16 hex nibbles
    let take = if remaining > 16 { 16 } else { remaining }
    let hex = u64_to_hex(r)
    b.write_string(hex[:take].to_owned())
    remaining -= take
  }
  b.to_string()
}

///|
fn u64_to_hex(v : UInt64) -> String {
  let digits : Array[Char] = [
    '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'a', 'b', 'c', 'd', 'e',
    'f',
  ]
  let chars : Array[Char] = []
  let mut x = v
  for _ in 0..<16 {
    let nibble = ((x >> 60) & 15UL).to_int()
    chars.push(digits[nibble])
    x = x << 4
  }
  String::from_array(chars.exact_view())
}

///|
/// Generate a fresh child span: same trace_id, new random span_id, inherits sampled.
pub fn child_span(parent : TraceContext) -> TraceContext {
  { trace_id: parent.trace_id, span_id: rand_hex(16), sampled: parent.sampled }
}

///|
/// Generate a fresh root TraceContext with random trace_id and span_id.
pub fn new_trace_context(sampled~ : Bool = true) -> TraceContext {
  { trace_id: rand_hex(32), span_id: rand_hex(16), sampled }
}

// ---------- SpanCollector ----------

///|
/// Per-request span phase durations in microseconds.
/// Zero means "not recorded".
pub struct SpanCollector {
  mut head_check_us : Int64
  mut s3_range_us : Int64
  mut nvme_hit_us : Int64
  mut simd_score_us : Int64
  mut total_us : Int64
}

///|
pub fn SpanCollector::new() -> SpanCollector {
  {
    head_check_us: 0L,
    s3_range_us: 0L,
    nvme_hit_us: 0L,
    simd_score_us: 0L,
    total_us: 0L,
  }
}

///|
pub fn SpanCollector::record_head_check(self : SpanCollector, us : Int64) -> Unit {
  self.head_check_us = us
}

///|
pub fn SpanCollector::record_s3_range(self : SpanCollector, us : Int64) -> Unit {
  self.s3_range_us = us
}

///|
pub fn SpanCollector::record_nvme_hit(self : SpanCollector, us : Int64) -> Unit {
  self.nvme_hit_us = us
}

///|
pub fn SpanCollector::record_simd_score(self : SpanCollector, us : Int64) -> Unit {
  self.simd_score_us = us
}

///|
pub fn SpanCollector::record_total(self : SpanCollector, us : Int64) -> Unit {
  self.total_us = us
}

///|
/// Serialise to `Server-Timing` HTTP header format.
/// Only phases with a non-zero duration are included.
/// Format: `s3;dur=12.3, nvme;dur=0.5, cpu;dur=4.1, total;dur=20.1`
/// (durations are in milliseconds as required by the Server-Timing spec,
/// but we store microseconds so we divide by 1000; keep one decimal place).
pub fn SpanCollector::to_server_timing(self : SpanCollector) -> String {
  let b = StringBuilder()
  let mut first = true
  fn emit(name : String, us : Int64) {
    if us <= 0L {
      return
    }
    if !first {
      b.write_string(", ")
    }
    first = false
    // ms with one decimal: us / 1000 . (us % 1000) / 100
    let ms_int = (us / 1000L).to_int()
    let ms_frac = ((us % 1000L).to_int() / 100)
    b.write_string(name)
    b.write_string(";dur=")
    b.write_string(ms_int.to_string())
    b.write_char('.')
    b.write_string(ms_frac.to_string())
  }
  emit("head", self.head_check_us)
  emit("s3", self.s3_range_us)
  emit("nvme", self.nvme_hit_us)
  emit("cpu", self.simd_score_us)
  emit("total", self.total_us)
  b.to_string()
}

///|
/// Serialise to compact JSON object.
/// Only phases with a non-zero duration are included.
pub fn SpanCollector::to_json(self : SpanCollector) -> String {
  let b = StringBuilder()
  b.write_char('{')
  let mut first = true
  fn emit(key : String, us : Int64) {
    if us <= 0L {
      return
    }
    if !first {
      b.write_char(',')
    }
    first = false
    b.write_char('"')
    b.write_string(key)
    b.write_string("\":")
    b.write_string(us.to_string())
  }
  emit("head_check_us", self.head_check_us)
  emit("s3_range_us", self.s3_range_us)
  emit("nvme_hit_us", self.nvme_hit_us)
  emit("simd_score_us", self.simd_score_us)
  emit("total_us", self.total_us)
  b.write_char('}')
  b.to_string()
}
