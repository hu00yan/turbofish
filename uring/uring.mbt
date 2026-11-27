// uring：极致文件 IO 完成引擎的 MoonBit 侧。
//
// 后端由 uring/uring.c 决定（对上层透明）：
// - Linux：内核 io_uring（raw syscall，不需要系统装 liburing）
// - macOS / 受限 Linux：pipe 唤醒 + 4 个 C pthread worker（真正的 pread/pwrite/fsync）
//
// 完成通知统一走一个 fd：C 侧每完成一个请求就让它可读（io_uring 用注册的
// eventfd，POSIX 路径用 pipe）。MoonBit 侧用 `@raw_fd.RawFd` 把它挂到 async
// 事件循环上，因此等待是真正的挂起（不是 sleep 轮询）。
//
// ===== 流水线并发与单等待者不变式 =====
// 多个协程可同时向 ring 提交读/写请求（无需全局 gate 串行化），提交与收割
// 都是同步 C FFI 调用，不在中途挂起。
// 完成通知 fd（Linux eventfd / POSIX pipe）同一时刻最多由一个协程读取
// （`waiting_fd` 标记），其余协程在 `done_cond : @cond_var.Cond` 上挂起等待。
// 收割采用 `tf_uring_reap_batch` 一次 FFI 取出所有已完成槽位并立即释放 C 槽。
//
// ===== 内存安全 =====
// 数据缓冲全部在 C 侧 malloc，完成时由 `tf_uring_copy_result` 拷回 MoonBit
// FixedArray[Byte] 并释放；C worker 线程从不触碰 MoonBit 对象。

///|
/// 不透明句柄（C 侧句柄表下标）。只在 C 侧有意义，公开仅为满足类型可见性。
#external
pub type TfUringHandle

///|
extern "C" fn tf_uring_create_raw(depth : Int) -> TfUringHandle = "tf_uring_create"

///|
extern "C" fn tf_uring_is_null_raw(handle : TfUringHandle) -> Int = "tf_uring_is_null"

///|
extern "C" fn tf_uring_backend_kind_raw(handle : TfUringHandle) -> Int = "tf_uring_backend_kind"

///|
extern "C" fn tf_uring_notify_fd_raw(handle : TfUringHandle) -> Int = "tf_uring_notify_fd"

///|
#borrow(path)
extern "C" fn tf_uring_file_size_raw(path : Bytes, path_len : Int) -> Int64 = "tf_uring_file_size"

///|
#borrow(path)
extern "C" fn tf_uring_submit_read_raw(
  handle : TfUringHandle,
  path : Bytes,
  path_len : Int,
  offset : Int64,
  len : Int,
) -> Int = "tf_uring_submit_read"

///|
#borrow(path, data)
extern "C" fn tf_uring_submit_write_raw(
  handle : TfUringHandle,
  path : Bytes,
  path_len : Int,
  offset : Int64,
  data : Bytes,
  len : Int,
  sync : Int,
) -> Int = "tf_uring_submit_write"

///|
#borrow(paths_buf, path_lens, offsets, lens, out_slots)
extern "C" fn tf_uring_submit_read_batch_raw(
  handle : TfUringHandle,
  paths_buf : Bytes,
  path_lens : FixedArray[Int],
  offsets : FixedArray[Int64],
  lens : FixedArray[Int],
  out_slots : FixedArray[Int],
  count : Int,
) -> Int = "tf_uring_submit_read_batch"

///|
#borrow(out_slots, out_lens, out_errs)
extern "C" fn tf_uring_reap_batch_raw(
  handle : TfUringHandle,
  out_slots : FixedArray[Int],
  out_lens : FixedArray[Int],
  out_errs : FixedArray[Int],
  max_count : Int,
) -> Int = "tf_uring_reap_batch"

///|
#borrow(dst)
extern "C" fn tf_uring_copy_result_raw(
  handle : TfUringHandle,
  slot : Int,
  dst : FixedArray[Byte],
  cap : Int,
) -> Int = "tf_uring_copy_result"

///|
extern "C" fn tf_uring_discard_raw(handle : TfUringHandle, slot : Int) -> Unit = "tf_uring_discard"

///|
#borrow(from, to)
extern "C" fn tf_uring_rename_raw(
  from : Bytes,
  from_len : Int,
  to : Bytes,
  to_len : Int,
) -> Int = "tf_uring_rename"

///|
#borrow(path)
extern "C" fn tf_uring_unlink_raw(path : Bytes, path_len : Int) -> Int = "tf_uring_unlink"

///|
extern "C" fn tf_uring_close_raw(handle : TfUringHandle) -> Unit = "tf_uring_close"

///|
extern "C" fn tf_uring_next_tmp_id_raw() -> Int = "tf_uring_next_tmp_id"

///|
#borrow(data)
extern "C" fn tf_uring_bytes_ptr_raw(data : Bytes) -> Int64 = "tf_uring_bytes_ptr"

///|
#borrow(fds)
extern "C" fn tf_uring_register_files_raw(
  handle : TfUringHandle,
  fds : FixedArray[Int],
  count : Int,
) -> Int = "tf_uring_register_files"

///|
#borrow(ptrs, lens)
extern "C" fn tf_uring_writev_fd_raw(
  handle : TfUringHandle,
  fd : Int,
  offset : Int64,
  ptrs : FixedArray[Int64],
  lens : FixedArray[Int],
  iovcnt : Int,
) -> Int = "tf_uring_writev_fd"

///|
struct ReqWaiter {
  want_data : Bool
  mut done : Bool
  mut len : Int
  mut err : Int
  mut data : Bytes?
  mut keep_alive : Array[Bytes]?
}

///|
/// 一次文件 IO 完成引擎。
///
/// 构造后即可并发提交读/写请求；`close()` 之外的接口在 close 之后调用是
/// 未定义行为（本模块统一 abort，避免静默错乱）。
pub struct UringEngine {
  handle : TfUringHandle
  mut notify : @raw_fd.RawFd?
  backend : String
  depth : Int
  done_cond : @cond_var.Cond
  mut waiting_fd : Bool
  mut in_flight : Int
  active_reqs : Array[ReqWaiter?]
  reap_slots : FixedArray[Int]
  reap_lens : FixedArray[Int]
  reap_errs : FixedArray[Int]
  notify_buf : FixedArray[Byte]
  mut closed : Bool
}

///|
fn utf8_bytes(s : String) -> Bytes {
  let b = Buffer()
  b.write_string_utf8(s)
  b.to_bytes()
}

///|
fn empty_bytes() -> Bytes {
  Bytes::make(0, b'\x00')
}

///|
/// 创建引擎，`queue_depth` 是 ring 深度（同时在飞的请求上限）。
///
/// Linux 上优先用内核 io_uring；内核禁用（ENOSYS/EPERM）时自动退化到
/// POSIX pthread worker 路径，调用方无需关心。
pub async fn UringEngine::new(queue_depth? : Int = 64) -> UringEngine {
  let depth = if queue_depth < 2 {
    2
  } else if queue_depth > 4096 {
    4096
  } else {
    queue_depth
  }
  let handle = tf_uring_create_raw(depth)
  if tf_uring_is_null_raw(handle) != 0 {
    abort("UringEngine::new: cannot create completion ring (fd/thread exhaustion)")
  }
  let fd = tf_uring_notify_fd_raw(handle)
  if fd < 0 {
    tf_uring_close_raw(handle)
    abort("UringEngine::new: completion ring has no notify fd")
  }
  let backend = match tf_uring_backend_kind_raw(handle) {
    0 => "linux_io_uring"
    _ => "posix_pread_pool"
  }
  // RawFd 接管 fd 所有权（async 构造器，隐式 await）。
  let notify = @raw_fd.RawFd::RawFd(fd)
  {
    handle,
    notify: Some(notify),
    backend,
    depth,
    done_cond: @cond_var.Cond::Cond(),
    waiting_fd: false,
    in_flight: 0,
    active_reqs: Array::make(depth, None),
    reap_slots: FixedArray::make(depth, 0),
    reap_lens: FixedArray::make(depth, 0),
    reap_errs: FixedArray::make(depth, 0),
    notify_buf: FixedArray::make(64, b'\x00'),
    closed: false,
  }
}

///|
/// 实际生效的后端：`"linux_io_uring"` 或 `"posix_pread_pool"`。
pub fn UringEngine::backend_kind(self : UringEngine) -> String {
  self.backend
}

///|
/// ring 深度（同时在飞请求上限）。
pub fn UringEngine::queue_depth(self : UringEngine) -> Int {
  self.depth
}

///|
/// 释放 ring 与全部资源。幂等：重复调用是空操作。
///
/// 顺序有讲究：先让 C 侧排空 worker 队列并关闭完成通知的写端，再关闭
/// MoonBit 持有的读端 RawFd（反向顺序会让 worker 的 write 撞上 EPIPE）。
pub fn UringEngine::close(self : UringEngine) -> Unit {
  if self.closed {
    return
  }
  self.closed = true
  self.done_cond.broadcast()
  tf_uring_close_raw(self.handle)
  match self.notify {
    Some(fd) => fd.close()
    None => ()
  }
  self.notify = None
}

///|
fn UringEngine::ensure_open(self : UringEngine) -> Unit {
  if self.closed {
    abort("UringEngine: engine already closed")
  }
}

///|
/// 当前批量提交的分片大小：不超过 ring 深度的一半，保证提交不会 EBUSY，
/// 同时留出足够并发度。
fn UringEngine::chunk_size(self : UringEngine) -> Int {
  let half = self.depth / 2
  if half < 1 {
    1
  } else {
    half
  }
}

///|
/// 批量收割所有已完成槽位，立即将数据拷入对应的 `ReqWaiter` 并释放 C 侧槽位。
fn UringEngine::reap_all_ready(self : UringEngine) -> Int {
  let mut total = 0
  while true {
    let n = tf_uring_reap_batch_raw(
      self.handle,
      self.reap_slots,
      self.reap_lens,
      self.reap_errs,
      self.depth,
    )
    if n <= 0 {
      break
    }
    for i in 0..<n {
      let slot = self.reap_slots[i]
      let rl = self.reap_lens[i]
      let err = self.reap_errs[i]
      match self.active_reqs[slot] {
        Some(w) => {
          self.active_reqs[slot] = None
          if w.want_data && rl >= 0 {
            let arr : FixedArray[Byte] = FixedArray::make(rl, b'\x00')
            let copied = tf_uring_copy_result_raw(self.handle, slot, arr, rl)
            w.len = copied
            w.data = Some(Bytes::from_array(arr.exact_view()))
          } else {
            tf_uring_discard_raw(self.handle, slot)
            w.len = rl
            w.data = None
          }
          w.err = err
          w.done = true
        }
        None => tf_uring_discard_raw(self.handle, slot)
      }
      self.in_flight -= 1
    }
    total += n
  }
  if total > 0 {
    self.done_cond.broadcast()
  }
  total
}

///|
/// 等待完成通知：同一时刻仅由一个协程读 `notify` fd，其余协程在 `done_cond` 上等待。
async fn UringEngine::wait_for_progress(self : UringEngine) -> Unit {
  if self.closed {
    abort("UringEngine: wait on closed engine")
  }
  if self.waiting_fd {
    self.done_cond.wait()
    return
  }
  match self.notify {
    Some(fd) => {
      self.waiting_fd = true
      errdefer {
        self.waiting_fd = false
        self.done_cond.broadcast()
      }
      let _ = fd.read(self.notify_buf)
      self.waiting_fd = false
      self.done_cond.broadcast()
    }
    None => abort("UringEngine: wait on closed engine")
  }
}

///|
/// 等待 ring 至少有 `need` 个空闲槽位。
async fn UringEngine::wait_slot_capacity(
  self : UringEngine,
  need : Int,
) -> Unit {
  while self.in_flight + need > self.depth {
    let _ = self.reap_all_ready()
    if self.in_flight + need <= self.depth {
      break
    }
    self.wait_for_progress()
  }
}

///|
/// 收割直到 `waiters` 全部完成。
async fn UringEngine::collect_waiters(
  self : UringEngine,
  waiters : Array[ReqWaiter],
  targets : Array[Int],
  outs : Array[Bytes?],
) -> (Array[Int], Array[Int]) {
  let n = waiters.length()
  let mut res_len = outs.length()
  for t in targets {
    if t + 1 > res_len {
      res_len = t + 1
    }
  }
  let lens : Array[Int] = Array::make(res_len, -1)
  let errs : Array[Int] = Array::make(res_len, 0)
  while true {
    let _ = self.reap_all_ready()
    let mut all_done = true
    for w in waiters {
      if !w.done {
        all_done = false
        break
      }
    }
    if all_done {
      break
    }
    self.wait_for_progress()
  }
  for i in 0..<n {
    let w = waiters[i]
    let idx = targets[i]
    lens[idx] = w.len
    errs[idx] = w.err
    if idx < outs.length() {
      outs[idx] = w.data
    }
    ignore(w.keep_alive)
    w.data = None
    w.keep_alive = None
  }
  (lens, errs)
}

///|
/// 提交读请求（调用方持有 gate），返回槽位或负 errno。
fn UringEngine::submit_read(self : UringEngine, path : Bytes, offset : Int, len : Int) -> Int {
  tf_uring_submit_read_raw(self.handle, path, path.length(), offset.to_int64(), len)
}

///|
/// 提交写请求（调用方持有 gate），返回槽位或负 errno。
fn UringEngine::submit_write(
  self : UringEngine,
  path : Bytes,
  offset : Int,
  data : Bytes,
  sync : Bool,
) -> Int {
  tf_uring_submit_write_raw(
    self.handle,
    path,
    path.length(),
    offset.to_int64(),
    data,
    data.length(),
    if sync {
      1
    } else {
      0
    },
  )
}

///|
/// 整文件读。文件不存在 / 打不开返回 `None`。
pub async fn UringEngine::read_file(self : UringEngine, path : String) -> Bytes? {
  self.ensure_open()
  let pb = utf8_bytes(path)
  let size = tf_uring_file_size_raw(pb, pb.length())
  if size < 0 {
    return None
  }
  if size == 0 {
    return Some(empty_bytes())
  }
  self.read_range(path, 0, size.to_int())
}

///|
/// 读 `[offset, offset+len)`。越界部分不会伪造数据：返回实际读到的字节
/// （可能短于 `len`，完全越界时是空 Bytes）。文件不存在返回 `None`。
pub async fn UringEngine::read_range(
  self : UringEngine,
  path : String,
  offset : Int,
  len : Int,
) -> Bytes? {
  self.ensure_open()
  if offset < 0 || len < 0 {
    return None
  }
  let pb = utf8_bytes(path)
  self.wait_slot_capacity(1)
  let slot = self.submit_read(pb, offset, len)
  if slot < 0 {
    return None
  }
  let w : ReqWaiter = {
    want_data: true,
    done: false,
    len: -1,
    err: 0,
    data: None,
    keep_alive: None,
  }
  self.active_reqs[slot] = Some(w)
  self.in_flight += 1
  let waiters : Array[ReqWaiter] = [w]
  let targets : Array[Int] = [0]
  let outs : Array[Bytes?] = Array::make(1, None)
  let (lens, _) = self.collect_waiters(waiters, targets, outs)
  if lens[0] < 0 {
    return None
  }
  outs[0]
}

///|
/// 批量范围读：`reqs` 里每个 `(path, offset, len)` 都会在一次 FFI 调用里打包提交到
/// ring，全部在飞之后通过 `tf_uring_reap_batch` 一次性收割所有 CQE，且支持多协程
/// 流水线并发提交。
/// 返回与 `reqs` 同长同序；单个请求失败（如文件不存在）只影响它自己的位置。
pub async fn UringEngine::read_ranges_batch(
  self : UringEngine,
  reqs : Array[(String, Int, Int)],
) -> Array[Bytes?] {
  self.ensure_open()
  let n = reqs.length()
  let outs : Array[Bytes?] = Array::make(n, None)
  if n == 0 {
    return outs
  }
  let chunk = self.chunk_size()
  let mut base = 0
  while base < n {
    let stop = if base + chunk > n {
      n
    } else {
      base + chunk
    }
    let m = stop - base
    let paths_buf = Buffer()
    let path_lens : FixedArray[Int] = FixedArray::make(m, 0)
    let offsets : FixedArray[Int64] = FixedArray::make(m, 0L)
    let lens : FixedArray[Int] = FixedArray::make(m, 0)
    let out_slots : FixedArray[Int] = FixedArray::make(m, -1)
    for k in 0..<m {
      let (path, offset, len) = reqs[base + k]
      let pb = utf8_bytes(path)
      paths_buf.write_bytes(pb)
      path_lens[k] = pb.length()
      offsets[k] = offset.to_int64()
      lens[k] = len
    }
    self.wait_slot_capacity(m)
    let _ = tf_uring_submit_read_batch_raw(
      self.handle,
      paths_buf.to_bytes(),
      path_lens,
      offsets,
      lens,
      out_slots,
      m,
    )
    let waiters : Array[ReqWaiter] = []
    let targets : Array[Int] = []
    for k in 0..<m {
      let slot = out_slots[k]
      if slot >= 0 {
        let w : ReqWaiter = {
          want_data: true,
          done: false,
          len: -1,
          err: 0,
          data: None,
          keep_alive: None,
        }
        self.active_reqs[slot] = Some(w)
        self.in_flight += 1
        waiters.push(w)
        targets.push(base + k)
      }
    }
    if waiters.length() > 0 {
      let _ = self.collect_waiters(waiters, targets, outs)
    }
    base = stop
  }
  outs
}

///|
/// 原子写整个文件：先写同目录下的临时文件（可选 fsync），再 `rename(2)` 覆盖
/// 目标路径。同目录 rename 在 POSIX 上是原子的，读者永远看到旧内容或新内容。
///
/// 失败时清理临时文件并 abort（签名是 `-> Unit`，不抛错；调用方若需要错误
/// 语义请先用 `read_file`/`file_size` 之类的探测接口确认前提条件）。
pub async fn UringEngine::write_file_atomic(
  self : UringEngine,
  path : String,
  data : Bytes,
  sync? : Bool = false,
) -> Unit {
  self.ensure_open()
  let tmp = "\{path}.tftmp.\{tf_uring_next_tmp_id_raw()}"
  let tb = utf8_bytes(tmp)
  self.wait_slot_capacity(1)
  let slot = self.submit_write(tb, 0, data, sync)
  if slot < 0 {
    abort("UringEngine::write_file_atomic: submit failed for \{tmp} (errno \{-slot})")
  }
  let w : ReqWaiter = {
    want_data: false,
    done: false,
    len: -1,
    err: 0,
    data: None,
    keep_alive: None,
  }
  self.active_reqs[slot] = Some(w)
  self.in_flight += 1
  let waiters : Array[ReqWaiter] = [w]
  let targets : Array[Int] = [0]
  let outs : Array[Bytes?] = Array::make(0, None)
  let (lens, errs) = self.collect_waiters(waiters, targets, outs)
  if lens[0] < 0 {
    let err = errs[0]
    let _ = tf_uring_unlink_raw(tb, tb.length())
    if err != 0 {
      abort(
        "UringEngine::write_file_atomic: write failed for \{tmp} (errno \{err})",
      )
    }
    abort("UringEngine::write_file_atomic: write failed for \{tmp}")
  }
  let pb = utf8_bytes(path)
  let rc = tf_uring_rename_raw(tb, tb.length(), pb, pb.length())
  if rc != 0 {
    let _ = tf_uring_unlink_raw(tb, tb.length())
    abort("UringEngine::write_file_atomic: rename failed for \{path} (errno \{-rc})")
  }
}

///|
/// 文件大小（字节）。打不开返回 `None`。
pub fn UringEngine::file_size(self : UringEngine, path : String) -> Int64? {
  self.ensure_open()
  let pb = utf8_bytes(path)
  let size = tf_uring_file_size_raw(pb, pb.length())
  if size < 0 {
    None
  } else {
    Some(size)
  }
}

///|
/// 注册固定 fd 列表（Linux `IORING_REGISTER_FILES`；macOS/POSIX 上无操作返回 `0`）。
/// 传入空数组可注销已注册的 fd。成功返回 `0`，失败返回负 errno。
pub fn UringEngine::register_files(self : UringEngine, fds : Array[Int]) -> Int {
  self.ensure_open()
  let n = fds.length()
  let arr : FixedArray[Int] = FixedArray::make(n, -1)
  for i in 0..<n {
    arr[i] = fds[i]
  }
  tf_uring_register_files_raw(self.handle, arr, n)
}

///|
/// 向量化异步写已打开的 `fd`（Linux 上走 `IORING_OP_WRITEV`，macOS/POSIX 上走
/// `pwritev`）：把 `parts` 多个 `Bytes` 切片直接写入 `offset` 处，无需中间 `memcpy`。
/// 调用方仍持有 `fd`（本函数不会关闭 `fd`）。成功返回写入字节数（`>= 0`），失败返回负值。
pub async fn UringEngine::writev_parts(
  self : UringEngine,
  fd : Int,
  offset : Int,
  parts : Array[Bytes],
) -> Int {
  self.ensure_open()
  if fd < 0 || offset < 0 {
    return -1
  }
  let n = parts.length()
  let ptrs : FixedArray[Int64] = FixedArray::make(n, 0L)
  let lens : FixedArray[Int] = FixedArray::make(n, 0)
  for i in 0..<n {
    ptrs[i] = tf_uring_bytes_ptr_raw(parts[i])
    lens[i] = parts[i].length()
  }
  self.wait_slot_capacity(1)
  let slot = tf_uring_writev_fd_raw(
    self.handle,
    fd,
    offset.to_int64(),
    ptrs,
    lens,
    n,
  )
  if slot < 0 {
    return slot
  }
  let w : ReqWaiter = {
    want_data: false,
    done: false,
    len: -1,
    err: 0,
    data: None,
    keep_alive: Some(parts),
  }
  self.active_reqs[slot] = Some(w)
  self.in_flight += 1
  let waiters : Array[ReqWaiter] = [w]
  let targets : Array[Int] = [0]
  let outs : Array[Bytes?] = Array::make(0, None)
  let (out_lens, errs) = self.collect_waiters(waiters, targets, outs)
  if out_lens[0] < 0 {
    if errs[0] > 0 {
      -errs[0]
    } else {
      -1
    }
  } else {
    out_lens[0]
  }
}

///|
/// 删除文件（幂等：不存在也算成功）。主要给测试/清理路径用。
pub fn UringEngine::remove_file(self : UringEngine, path : String) -> Unit {
  self.ensure_open()
  let pb = utf8_bytes(path)
  let _ = tf_uring_unlink_raw(pb, pb.length())
}
