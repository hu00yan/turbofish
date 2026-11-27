// NvmeBlockCache：本地 NVMe 磁盘块/范围缓存，包装任意 @store.ObjectStore。
//
// 设计：
// - 缓存 get(key) 与 get_range(key, offset, len) / get_range_many 命中的数据块到本地磁盘目录
//   （由 SPND_CACHE_DIR 指定；未设置时默认禁用）。
// - 内存 LRU 索引追踪每个缓存块的磁盘路径、字节大小与最近访问 tick，超过 max_bytes
//   （由 SPND_CACHE_MAX_MB 配置）时按 LRU 逐出并 unlink 本地磁盘文件。
// - put / put_many / put_if_match(成功) / delete 自动失效受影响 object key 的全部缓存条目
//   （包括整读与所有范围读）。
// - 可变头指针 key（/_head_ptr 与 /_heads/）跳过缓存，确保强一致性读与多写者可见性。

///|
#borrow(path)
extern "C" fn nvme_c_open_ro(path : Bytes, flags : Int) -> Int = "open"

///|
#borrow(path)
extern "C" fn nvme_c_creat(path : Bytes, mode : UInt) -> Int = "creat"

///|
#borrow(buf)
extern "C" fn nvme_c_read(
  fd : Int,
  buf : FixedArray[Byte],
  count : UInt64,
) -> Int64 = "read"

///|
#borrow(buf)
extern "C" fn nvme_c_write_bytes(
  fd : Int,
  buf : Bytes,
  count : UInt64,
) -> Int64 = "write"

///|
extern "C" fn nvme_c_close(fd : Int) -> Int = "close"

///|
#borrow(path)
extern "C" fn nvme_c_unlink(path : Bytes) -> Int = "unlink"

///|
#borrow(old, new)
extern "C" fn nvme_c_rename(old : Bytes, new : Bytes) -> Int = "rename"

///|
#borrow(path)
extern "C" fn nvme_c_mkdir(path : Bytes, mode : UInt) -> Int = "mkdir"

///|
fn nvme_cstr(s : String) -> Bytes {
  let b = Buffer()
  b.write_string_utf8(s)
  b.write_byte(b'\x00')
  b.to_bytes()
}

///|
fn nvme_mkdir_p(path : String) -> Unit {
  if path == "" {
    return
  }
  let mut acc = if path.has_prefix("/") { "/" } else { "" }
  for seg in path.split("/") {
    if seg.is_empty() {
      continue
    }
    if acc == "" || acc == "/" {
      acc = acc + seg.to_owned()
    } else {
      acc = acc + "/" + seg.to_owned()
    }
    ignore(nvme_c_mkdir(nvme_cstr(acc), 493U))
  }
}

///|
fn nvme_fd_read_all(fd : Int, buf : FixedArray[Byte]) -> Bool {
  let n = buf.length()
  if n == 0 {
    return true
  }
  // 单次读通常即可读满常规本地文件；若短读则直接返回 false 并回源。
  let got = nvme_c_read(fd, buf, n.to_uint64())
  got == n.to_int64()
}

///|
fn nvme_fd_write_bytes_all(fd : Int, data : Bytes) -> Bool {
  let n = data.length()
  if n == 0 {
    return true
  }
  let put = nvme_c_write_bytes(fd, data, n.to_uint64())
  put == n.to_int64()
}

///|
/// 按已知字节长度直接读取缓存文件，省去热命中时的 lseek(SEEK_END) / lseek(SEEK_SET) 与重复 cstr 分配。
fn nvme_disk_read_exact(c_path : Bytes, expected_size : Int64) -> Bytes? {
  if expected_size < 0L || expected_size > 2147483647L {
    return None
  }
  let fd = nvme_c_open_ro(c_path, 0)
  if fd < 0 {
    return None
  }
  if expected_size == 0L {
    ignore(nvme_c_close(fd))
    return Some(b"")
  }
  let buf = FixedArray::make(expected_size.to_int(), b'\x00')
  let ok = nvme_fd_read_all(fd, buf)
  ignore(nvme_c_close(fd))
  if ok {
    Some(Bytes::from_array(buf))
  } else {
    None
  }
}

///|
fn nvme_disk_write_atomic(
  c_path : Bytes,
  c_tmp : Bytes,
  data : Bytes,
) -> Bool {
  let fd = nvme_c_creat(c_tmp, 420U)
  if fd < 0 {
    return false
  }
  if data.length() > 0 && !nvme_fd_write_bytes_all(fd, data) {
    ignore(nvme_c_close(fd))
    ignore(nvme_c_unlink(c_tmp))
    return false
  }
  if nvme_c_close(fd) != 0 {
    ignore(nvme_c_unlink(c_tmp))
    return false
  }
  if nvme_c_rename(c_tmp, c_path) != 0 {
    ignore(nvme_c_unlink(c_tmp))
    return false
  }
  true
}

///|
fn hex_u64(v : UInt64) -> String {
  let digits = "0123456789abcdef"
  let buf = FixedArray::make(16, '0')
  let mut x = v
  for i in 0..<16 {
    let idx = (x & 0xfUL).to_int()
    buf[15 - i] = digits[idx].to_int().unsafe_to_char()
    x = x >> 4
  }
  String::from_array(buf)
}

///|
/// 双 64 位 FNV-1a 哈希生成稳定无冲突的磁盘文件名，避免目录层级与非法路径字符问题。
/// 直接迭代字符串 UTF-8 字节，避免中间 @utf8.encode 分配。
fn hash_cache_key(ck : String) -> String {
  let mut h1 = 14695981039346656037UL
  let mut h2 = 1099511628211UL
  for ch in ck.iter() {
    let cp = ch.to_int()
    // 手动 UTF-8 编码（1–4 字节），与 @utf8.encode 语义一致
    if cp < 0x80 {
      let x = cp.to_uint64()
      h1 = (h1 ^ x) * 1099511628211UL
      h2 = (h2 ^ (x + 0x9e3779b97f4a7c15UL)) * 6364136223846793005UL
    } else if cp < 0x800 {
      let b0 = (0xC0 | (cp >> 6)).to_uint64()
      let b1 = (0x80 | (cp & 0x3F)).to_uint64()
      h1 = (h1 ^ b0) * 1099511628211UL
      h2 = (h2 ^ (b0 + 0x9e3779b97f4a7c15UL)) * 6364136223846793005UL
      h1 = (h1 ^ b1) * 1099511628211UL
      h2 = (h2 ^ (b1 + 0x9e3779b97f4a7c15UL)) * 6364136223846793005UL
    } else if cp < 0x10000 {
      let b0 = (0xE0 | (cp >> 12)).to_uint64()
      let b1 = (0x80 | ((cp >> 6) & 0x3F)).to_uint64()
      let b2 = (0x80 | (cp & 0x3F)).to_uint64()
      h1 = (h1 ^ b0) * 1099511628211UL
      h2 = (h2 ^ (b0 + 0x9e3779b97f4a7c15UL)) * 6364136223846793005UL
      h1 = (h1 ^ b1) * 1099511628211UL
      h2 = (h2 ^ (b1 + 0x9e3779b97f4a7c15UL)) * 6364136223846793005UL
      h1 = (h1 ^ b2) * 1099511628211UL
      h2 = (h2 ^ (b2 + 0x9e3779b97f4a7c15UL)) * 6364136223846793005UL
    } else {
      let b0 = (0xF0 | (cp >> 18)).to_uint64()
      let b1 = (0x80 | ((cp >> 12) & 0x3F)).to_uint64()
      let b2 = (0x80 | ((cp >> 6) & 0x3F)).to_uint64()
      let b3 = (0x80 | (cp & 0x3F)).to_uint64()
      h1 = (h1 ^ b0) * 1099511628211UL
      h2 = (h2 ^ (b0 + 0x9e3779b97f4a7c15UL)) * 6364136223846793005UL
      h1 = (h1 ^ b1) * 1099511628211UL
      h2 = (h2 ^ (b1 + 0x9e3779b97f4a7c15UL)) * 6364136223846793005UL
      h1 = (h1 ^ b2) * 1099511628211UL
      h2 = (h2 ^ (b2 + 0x9e3779b97f4a7c15UL)) * 6364136223846793005UL
      h1 = (h1 ^ b3) * 1099511628211UL
      h2 = (h2 ^ (b3 + 0x9e3779b97f4a7c15UL)) * 6364136223846793005UL
    }
  }
  hex_u64(h1) + hex_u64(h2)
}

///|
fn cache_key_get(key : String) -> String {
  "G:" + key
}

///|
fn cache_key_range(key : String, offset : Int, len : Int) -> String {
  "R:\{offset}:\{len}:" + key
}

///|
fn is_mutable_head_key(key : String) -> Bool {
  key.has_suffix("/_head_ptr") ||
  key == "_head_ptr" ||
  key.contains("/_heads/")
}

///|
struct NvmeCacheEntry {
  c_disk_path : Bytes
  size : Int64
  mut last_used : UInt64
}

///|
pub struct NvmeBlockCache[S] {
  inner : S
  cache_dir : String
  max_bytes : Int64
  mut current_bytes : Int64
  mut tick : UInt64
  mut hits : Int
  mut misses : Int
  mut evictions : Int
  entries : Map[String, NvmeCacheEntry]
  key_index : Map[String, Array[String]]
}

///|
pub fn[S] NvmeBlockCache::new(
  inner : S,
  cache_dir : String,
  max_mb : Int,
) -> NvmeBlockCache[S] {
  let mb = if max_mb < 0 { 0L } else { max_mb.to_int64() }
  NvmeBlockCache::new_with_max_bytes(inner, cache_dir, mb * 1024L * 1024L)
}

///|
pub fn[S] NvmeBlockCache::new_with_max_bytes(
  inner : S,
  cache_dir : String,
  max_bytes : Int64,
) -> NvmeBlockCache[S] {
  let mut dir = cache_dir
  while dir.length() > 1 && dir.has_suffix("/") {
    dir = dir[:dir.length() - 1].to_owned()
  }
  nvme_mkdir_p(dir)
  {
    inner,
    cache_dir: dir,
    max_bytes: if max_bytes < 0L { 0L } else { max_bytes },
    current_bytes: 0L,
    tick: 0UL,
    hits: 0,
    misses: 0,
    evictions: 0,
    entries: Map([]),
    key_index: Map([]),
  }
}

///|
pub fn[S] NvmeBlockCache::inner_store(self : NvmeBlockCache[S]) -> S {
  self.inner
}

///|
pub fn[S] NvmeBlockCache::stats(
  self : NvmeBlockCache[S],
) -> (Int, Int, Int, Int64, Int) {
  (
    self.hits,
    self.misses,
    self.evictions,
    self.current_bytes,
    self.entries.length(),
  )
}

///|
fn[S] NvmeBlockCache::disk_path_for(
  self : NvmeBlockCache[S],
  cache_key : String,
) -> String {
  self.cache_dir + "/" + hash_cache_key(cache_key) + ".blk"
}

///|
fn[S] NvmeBlockCache::remove_entry(
  self : NvmeBlockCache[S],
  cache_key : String,
) -> Unit {
  match self.entries.remove_and_get(cache_key) {
    Some(e) => {
      self.current_bytes = self.current_bytes - e.size
      if self.current_bytes < 0L {
        self.current_bytes = 0L
      }
      ignore(nvme_c_unlink(e.c_disk_path))
    }
    None => ()
  }
}

///|
fn[S] NvmeBlockCache::evict_one_lru(self : NvmeBlockCache[S]) -> Bool {
  let mut victim : String? = None
  let mut oldest_tick = 18446744073709551615UL
  for ck, e in self.entries {
    if e.last_used <= oldest_tick {
      oldest_tick = e.last_used
      victim = Some(ck)
    }
  }
  match victim {
    Some(ck) => {
      self.remove_entry(ck)
      self.evictions = self.evictions + 1
      true
    }
    None => false
  }
}

///|
fn[S] NvmeBlockCache::read_cached(
  self : NvmeBlockCache[S],
  cache_key : String,
) -> Bytes? {
  match self.entries.get(cache_key) {
    Some(e) =>
      match nvme_disk_read_exact(e.c_disk_path, e.size) {
        Some(bs) => {
          self.tick = self.tick + 1UL
          e.last_used = self.tick
          self.hits = self.hits + 1
          Some(bs)
        }
        None => {
          self.remove_entry(cache_key)
          None
        }
      }
    None => None
  }
}

///|
fn[S] NvmeBlockCache::write_cached(
  self : NvmeBlockCache[S],
  object_key : String,
  cache_key : String,
  bs : Bytes,
) -> Unit {
  let size = bs.length().to_int64()
  if self.max_bytes <= 0L || size > self.max_bytes {
    return
  }
  if self.entries.contains(cache_key) {
    self.remove_entry(cache_key)
  }
  while self.current_bytes + size > self.max_bytes {
    if !self.evict_one_lru() {
      break
    }
  }
  if self.current_bytes + size > self.max_bytes {
    return
  }
  let path = self.disk_path_for(cache_key)
  let c_path = nvme_cstr(path)
  let c_tmp = nvme_cstr(path + ".tmp")
  if !nvme_disk_write_atomic(c_path, c_tmp, bs) {
    return
  }
  self.tick = self.tick + 1UL
  self.entries.set(cache_key, {
    c_disk_path: c_path,
    size,
    last_used: self.tick,
  })
  self.current_bytes = self.current_bytes + size
  match self.key_index.get(object_key) {
    Some(arr) => arr.push(cache_key)
    None => self.key_index.set(object_key, [cache_key])
  }
}

///|
/// 失效指定 object_key 关联的全部整读与范围读缓存条目。
pub fn[S] NvmeBlockCache::invalidate(
  self : NvmeBlockCache[S],
  object_key : String,
) -> Unit {
  match self.key_index.remove_and_get(object_key) {
    Some(cks) =>
      for ck in cks {
        self.remove_entry(ck)
      }
    None => ()
  }
}

///|
pub impl[S : ObjectStore] ObjectStore for NvmeBlockCache[S] with fn get(
  self : NvmeBlockCache[S],
  key : String,
) -> Bytes? {
  if is_mutable_head_key(key) {
    return self.inner.get(key)
  }
  let ck = cache_key_get(key)
  match self.read_cached(ck) {
    Some(bs) => Some(bs)
    None => {
      self.misses = self.misses + 1
      match self.inner.get(key) {
        Some(bs) => {
          self.write_cached(key, ck, bs)
          Some(bs)
        }
        None => None
      }
    }
  }
}

///|
pub impl[S : ObjectStore] ObjectStore for NvmeBlockCache[S] with fn get_many(
  self : NvmeBlockCache[S],
  keys : Array[String],
) -> Array[Bytes?] {
  let n = keys.length()
  let out : Array[Bytes?] = Array::make(n, None)
  let missing_keys : Array[String] = []
  let missing_cks : Array[String] = []
  let missing_mutable : Array[Bool] = []
  // 每个唯一缺失 key 映射到所有请求下标，避免批内重复 key 多次回源与重复落盘
  let missing_slots : Array[Array[Int]] = []
  let miss_pos : Map[String, Int] = Map([])
  for i in 0..<n {
    let key = keys[i]
    let is_mut = is_mutable_head_key(key)
    if !is_mut {
      let ck = cache_key_get(key)
      match self.read_cached(ck) {
        Some(bs) => {
          out[i] = Some(bs)
          continue
        }
        None => self.misses = self.misses + 1
      }
      match miss_pos.get(key) {
        Some(pos) => missing_slots[pos].push(i)
        None => {
          miss_pos.set(key, missing_keys.length())
          missing_keys.push(key)
          missing_cks.push(ck)
          missing_mutable.push(false)
          missing_slots.push([i])
        }
      }
    } else {
      match miss_pos.get(key) {
        Some(pos) => missing_slots[pos].push(i)
        None => {
          miss_pos.set(key, missing_keys.length())
          missing_keys.push(key)
          missing_cks.push("")
          missing_mutable.push(true)
          missing_slots.push([i])
        }
      }
    }
  }
  if !missing_keys.is_empty() {
    let fetched = self.inner.get_many(missing_keys)
    for j in 0..<missing_keys.length() {
      match fetched[j] {
        Some(bs) => {
          if !missing_mutable[j] {
            self.write_cached(missing_keys[j], missing_cks[j], bs)
          }
          for slot in missing_slots[j] {
            out[slot] = Some(bs)
          }
        }
        None => ()
      }
    }
  }
  out
}

///|
pub impl[S : ObjectStore] ObjectStore for NvmeBlockCache[S] with fn get_range(
  self : NvmeBlockCache[S],
  key : String,
  offset : Int,
  len : Int,
) -> Bytes? {
  if is_mutable_head_key(key) {
    return self.inner.get_range(key, offset, len)
  }
  let ck = cache_key_range(key, offset, len)
  match self.read_cached(ck) {
    Some(bs) => Some(bs)
    None => {
      self.misses = self.misses + 1
      match self.inner.get_range(key, offset, len) {
        Some(bs) => {
          self.write_cached(key, ck, bs)
          Some(bs)
        }
        None => None
      }
    }
  }
}

///|
pub impl[S : ObjectStore] ObjectStore for NvmeBlockCache[S] with fn get_range_many(
  self : NvmeBlockCache[S],
  ranges : Array[(String, Int, Int)],
) -> Array[Bytes?] {
  let n = ranges.length()
  let out : Array[Bytes?] = Array::make(n, None)
  let missing_ranges : Array[(String, Int, Int)] = []
  let missing_idx : Array[Int] = []
  for i in 0..<n {
    let (key, offset, len) = ranges[i]
    if is_mutable_head_key(key) {
      missing_ranges.push((key, offset, len))
      missing_idx.push(i)
      continue
    }
    let ck = cache_key_range(key, offset, len)
    match self.read_cached(ck) {
      Some(bs) => out[i] = Some(bs)
      None => {
        self.misses = self.misses + 1
        missing_ranges.push((key, offset, len))
        missing_idx.push(i)
      }
    }
  }
  if !missing_ranges.is_empty() {
    let fetched = self.inner.get_range_many(missing_ranges)
    for j in 0..<missing_ranges.length() {
      let (key, offset, len) = missing_ranges[j]
      match fetched[j] {
        Some(bs) => {
          if !is_mutable_head_key(key) {
            self.write_cached(key, cache_key_range(key, offset, len), bs)
          }
          out[missing_idx[j]] = Some(bs)
        }
        None => ()
      }
    }
  }
  out
}

///|
pub impl[S : ObjectStore] ObjectStore for NvmeBlockCache[S] with fn put(
  self : NvmeBlockCache[S],
  key : String,
  bs : Bytes,
) -> Unit {
  self.invalidate(key)
  self.inner.put(key, bs)
}

///|
pub impl[S : ObjectStore] ObjectStore for NvmeBlockCache[S] with fn put_many(
  self : NvmeBlockCache[S],
  items : Array[(String, Bytes)],
) -> Unit {
  if !self.key_index.is_empty() {
    for kv in items {
      self.invalidate(kv.0)
    }
  }
  self.inner.put_many(items)
}

///|
pub impl[S : ObjectStore] ObjectStore for NvmeBlockCache[S] with fn put_if_match(
  self : NvmeBlockCache[S],
  key : String,
  expected : String?,
  bs : Bytes,
) -> Bool {
  let ok = self.inner.put_if_match(key, expected, bs)
  if ok {
    self.invalidate(key)
  }
  ok
}

///|
pub impl[S : ObjectStore] ObjectStore for NvmeBlockCache[S] with fn list(
  self : NvmeBlockCache[S],
  prefix : String,
) -> Array[String] {
  self.inner.list(prefix)
}

///|
pub impl[S : ObjectStore] ObjectStore for NvmeBlockCache[S] with fn delete(
  self : NvmeBlockCache[S],
  key : String,
) -> Unit {
  self.invalidate(key)
  self.inner.delete(key)
}

///|
pub impl[S : ObjectStore] ObjectStore for NvmeBlockCache[S] with fn head_version(
  self : NvmeBlockCache[S],
  key : String,
) -> String? {
  self.inner.head_version(key)
}

///|
pub extend NvmeBlockCache with ObjectStore::{
  get,
  get_many,
  get_range,
  get_range_many,
  put,
  put_many,
  put_if_match,
  list,
  delete,
  head_version,
}
