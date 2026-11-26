// BatchStore：顺序等价的批取扩展（Mimo 设计评审）。
//
// 契约：
// - 只影响调度（调用方可以把多个单键请求合并成一次调用），不影响缓存 / 计费 / 404 语义：
//   批量结果必须与逐项调用现有 get / get_range 完全一致（顺序等价）。
// - 返回数组长度与输入一致；缺失 key 的 None 保持在原下标位置，不压缩、不重排。
// - 顺序 fallback 契约：不引入真实并发 / 线程，逐项委托现有单键方法，
//   记账 / 缓存 / 字节统计逻辑原样保留、不复制。

///|
/// 顺序等价的批取能力；只影响调度，不影响缓存/计费/404 语义。
///
/// `None` 与单键 `get`/`get_range` 完全一致：表示 key 缺失**或**不可读；
/// 调用方不得用 `None` 区分 404 与 transient 错误。波次化接入时应把消费点
/// 收敛到单一 wrapper，未来若需要错误通道再替换为 BatchResult。
pub(open) trait BatchStore : ObjectStore {
  async fn get_many(Self, Array[String]) -> Array[Bytes?]
  async fn get_range_many(Self, Array[(String, Int, Int)]) -> Array[Bytes?]
}

///|
/// ObjectStore 的默认批量实现：顺序委托单键 get / get_range。
/// 这样所有既有 store（含 AnyStore、SimStore、自定义测试 store）无需改动即可
/// 使用 query 的批量读路径；有真实批量能力的 store（S3Store）会覆盖这两个方法。
impl ObjectStore with fn get_many(
  self : Self,
  keys : Array[String],
) -> Array[Bytes?] {
  let out : Array[Bytes?] = Array(capacity=keys.length())
  for k in keys {
    out.push(self.get(k))
  }
  out
}

///|
impl ObjectStore with fn get_range_many(
  self : Self,
  ranges : Array[(String, Int, Int)],
) -> Array[Bytes?] {
  let out : Array[Bytes?] = Array(capacity=ranges.length())
  for r in ranges {
    out.push(self.get_range(r.0, r.1, r.2))
  }
  out
}

///|
/// 顺序 fallback：逐项委托现有单键 get，计费 / 缓存 / 404 语义不变。
pub impl BatchStore for MemStore with fn get_many(
  self : MemStore,
  keys : Array[String],
) -> Array[Bytes?] {
  let out : Array[Bytes?] = Array()
  for k in keys {
    out.push(self.get(k))
  }
  out
}

///|
/// 顺序 fallback：逐项委托现有单键 get_range（元素为 (key, offset, len)）。
pub impl BatchStore for MemStore with fn get_range_many(
  self : MemStore,
  ranges : Array[(String, Int, Int)],
) -> Array[Bytes?] {
  let out : Array[Bytes?] = Array()
  for r in ranges {
    out.push(self.get_range(r.0, r.1, r.2))
  }
  out
}

impl ObjectStore with fn put_many(
  self : Self,
  items : Array[(String, Bytes)],
) -> Unit {
  for kv in items {
    self.put(kv.0, kv.1)
  }
}

pub extend MemStore with BatchStore::{get_many, get_range_many}

///|
/// 将同一对象上的多个 `(offset, length)` 范围请求按 `offset` 排序并合并为更少、更大的
/// `(offset, length)` 区间：相邻区间间隔 `<= max_gap` 且合并后总跨度 `<= max_span` 时合并。
pub fn coalesce_ranges(
  ranges : Array[(Int, Int)],
  max_gap? : Int = 65536,
  max_span? : Int = 4194304,
) -> Array[(Int, Int)] {
  let valid : Array[(Int, Int)] = Array(capacity=ranges.length())
  for r in ranges {
    let off = if r.0 < 0 { 0 } else { r.0 }
    let len = r.1
    if len > 0 {
      valid.push((off, off + len))
    }
  }
  if valid.is_empty() {
    return []
  }
  valid.sort_by(fn(a, b) {
    let c = a.0.compare(b.0)
    if c != 0 {
      c
    } else {
      a.1.compare(b.1)
    }
  })
  let out : Array[(Int, Int)] = Array()
  let mut cur_start = valid[0].0
  let mut cur_end = valid[0].1
  for i in 1..<valid.length() {
    let (ns, ne) = valid[i]
    let next_end = if ne > cur_end { ne } else { cur_end }
    if ns - cur_end <= max_gap && next_end - cur_start <= max_span {
      cur_end = next_end
    } else {
      out.push((cur_start, cur_end - cur_start))
      cur_start = ns
      cur_end = ne
    }
  }
  out.push((cur_start, cur_end - cur_start))
  out
}

///|
/// 对 `(key, offset, length)` 批量 Range 请求按 key 分组并合并邻近区间，
/// 再通过 `ObjectStore::get_range_many` 一次发出，并将子区间切片还原到原下标顺序。
pub async fn[S : ObjectStore] get_range_many_coalesced(
  store : S,
  ranges : Array[(String, Int, Int)],
  max_gap? : Int = 65536,
  max_span? : Int = 4194304,
) -> Array[Bytes?] {
  let out : Array[Bytes?] = Array(capacity=ranges.length())
  for _ in 0..<ranges.length() {
    out.push(None)
  }
  if ranges.is_empty() {
    return out
  }
  // 按 key 分组，保留原始下标
  let by_key : Map[String, Array[(Int, Int, Int)]] = Map([])
  let key_order : Array[String] = Array()
  for i in 0..<ranges.length() {
    let (k, off, len) = ranges[i]
    let lo = if off < 0 { 0 } else { off }
    match by_key.get(k) {
      Some(arr) => arr.push((lo, len, i))
      None => {
        key_order.push(k)
        by_key.set(k, [(lo, len, i)])
      }
    }
  }
  let merged_reqs : Array[(String, Int, Int)] = Array()
  let merged_groups : Array[(Int, Array[(Int, Int, Int)])] = Array()
  for k in key_order {
    let items = match by_key.get(k) {
      Some(a) => a
      None => continue
    }
    let non_empty : Array[(Int, Int, Int)] = Array()
    for it in items {
      if it.1 <= 0 {
        // len <= 0 仍按单键语义处理（需探测 key 是否存在）
        merged_reqs.push((k, it.0, 0))
        merged_groups.push((it.0, [it]))
      } else {
        non_empty.push(it)
      }
    }
    if non_empty.is_empty() {
      continue
    }
    non_empty.sort_by(fn(a, b) {
      let c = a.0.compare(b.0)
      if c != 0 {
        c
      } else {
        a.1.compare(b.1)
      }
    })
    let mut cur_start = non_empty[0].0
    let mut cur_end = non_empty[0].0 + non_empty[0].1
    let mut cur_items : Array[(Int, Int, Int)] = [non_empty[0]]
    for i in 1..<non_empty.length() {
      let it = non_empty[i]
      let ns = it.0
      let ne = ns + it.1
      let next_end = if ne > cur_end { ne } else { cur_end }
      if ns - cur_end <= max_gap && next_end - cur_start <= max_span {
        cur_end = next_end
        cur_items.push(it)
      } else {
        merged_reqs.push((k, cur_start, cur_end - cur_start))
        merged_groups.push((cur_start, cur_items))
        cur_start = ns
        cur_end = ne
        cur_items = [it]
      }
    }
    merged_reqs.push((k, cur_start, cur_end - cur_start))
    merged_groups.push((cur_start, cur_items))
  }
  let fetched = ObjectStore::get_range_many(store, merged_reqs)
  for gi in 0..<merged_groups.length() {
    let (span_start, items) = merged_groups[gi]
    match fetched[gi] {
      None => ()
      Some(buf) =>
        for it in items {
          let (req_off, req_len, orig_idx) = it
          if req_len <= 0 {
            out[orig_idx] = Some(Bytes::make(0, b'\x00'))
          } else {
            let rel_lo = req_off - span_start
            let rel_hi = rel_lo + req_len
            let clamped_lo = if rel_lo < 0 { 0 } else if rel_lo > buf.length() { buf.length() } else { rel_lo }
            let clamped_hi = if rel_hi > buf.length() { buf.length() } else { rel_hi }
            if clamped_hi <= clamped_lo {
              out[orig_idx] = Some(Bytes::make(0, b'\x00'))
            } else {
              out[orig_idx] = Some(buf[clamped_lo:clamped_hi].to_owned())
            }
          }
        }
    }
  }
  out
}
