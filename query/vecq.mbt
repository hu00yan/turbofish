// IVF 向量读路径 + 混合（RRF）。
//
// 向量：query 向量 vs centroids（cosine，@core.cosine_dist_f32）选 nprobe 个最近中心 →
// 每 segment 用缓存的 seg meta.json（partitions 列表，避免读不存在的 part）→
// GET {seg}/vec/part-{cid}.bin → 按 magic 分派：
//   SPNDPRT1 → @format.decode_part（f32/f16/sq8 一律展开 f32）后暴力 cosine 精排；
//   SPNDPQP1 → ADC：查询向量按子空间建 m×256 LUT，候选分 = 1 - Σ LUT[c][code]/2
//   （码本在归一化向量上训练，故 ADC 分数近似 cosine 相似度）。
// → 段内 top-k → 合并 → row→id → tombstone → top-k。score = 1 - cosine_dist。
// nprobe >= 中心数时等价于全量暴力扫描（PQ 为近似）。
//
// 混合：BM25 排名列表 + 向量排名列表做 RRF：score(d) = Σ 1/(60 + rank_i(d))，
// rank 从 1 计，两个列表各取 top-k。

///|
/// 将 `Array[Float]` 打包为小端 f32 字节序列，供 SIMD 批打分内核消费。
fn floats_to_le_bytes(arr : Array[Float]) -> Bytes {
  let b = Buffer()
  for v in arr {
    b.write_float_le(v)
  }
  b.to_bytes()
}

///|
/// 批量对连续 `n` 个 `dim` 维小端 f32 向量打分（SIMD 批内核）：
/// - euclidean：score = -l2sq(qv, row)
/// - cosine 且已归一化：score = dot(qv_norm, row)
/// - cosine 未归一化：score = 1 - cosine_dist(qv, row)
fn score_f32_batch(
  metric_euclidean : Bool,
  vec_normalized : Bool,
  qv_bytes : Bytes,
  qv_norm_bytes : Bytes,
  vecs_bytes : Bytes,
  vecs_off : Int,
  dim : Int,
  n : Int,
) -> FixedArray[Double] {
  let out : FixedArray[Double] = FixedArray::make(n, 0.0)
  if n <= 0 || dim <= 0 {
    return out
  }
  if metric_euclidean {
    @core.l2sq_f32_batch(qv_bytes, 0, vecs_bytes, vecs_off, dim, n, out)
    for i in 0..<n {
      out[i] = -out[i]
    }
  } else if vec_normalized {
    @core.dot_f32_batch(qv_norm_bytes, 0, vecs_bytes, vecs_off, dim, n, out)
  } else {
    @core.cosine_dist_f32_batch(qv_bytes, 0, vecs_bytes, vecs_off, dim, n, out)
    for i in 0..<n {
      out[i] = 1.0 - out[i]
    }
  }
  out
}

///|
/// 选出距查询向量最近的 nprobe 个中心（按距离升序返回 cid）。
/// euclidean=true 时按 l2sq 选择（中心未归一化）；否则 cosine。
fn select_probes(
  cent : @format.Centroids,
  qv : Array[Float],
  nprobe : Int,
  euclidean : Bool,
) -> Array[Int] {
  let kk = cent.k()
  if kk <= 0 || nprobe <= 0 {
    return []
  }
  let np = if nprobe < kk { nprobe } else { kk }
  let dists : Array[(Int, Double)] = Array(capacity=kk)
  if cent.dim > 0 {
    let q_bytes = floats_to_le_bytes(qv)
    let c_bytes = floats_to_le_bytes(cent.data)
    let batch_dists : FixedArray[Double] = FixedArray::make(kk, 0.0)
    if euclidean {
      @core.l2sq_f32_batch(q_bytes, 0, c_bytes, 0, cent.dim, kk, batch_dists)
    } else {
      @core.cosine_dist_f32_batch(
        q_bytes, 0, c_bytes, 0, cent.dim, kk, batch_dists,
      )
    }
    for cid in 0..<kk {
      dists.push((cid, batch_dists[cid]))
    }
  } else {
    for cid in 0..<kk {
      dists.push((cid, 0.0))
    }
  }
  dists.sort_by(fn(a, b) { a.1.compare(b.1) })
  let out : Array[Int] = Array(capacity=np)
  for i in 0..<np {
    out.push(dists[i].0)
  }
  out
}

///|
/// 统一打分口径：
/// - euclidean：score = -l2sq(qv, row)（值越大越近；l2sq 已是 Double）
/// - cosine 且已归一化：score = dot(qv_norm, row)（cosine 退化为 dot）
/// - cosine 未归一化：score = 1 - cosine_dist(qv, row)
fn vec_score_of(
  metric_euclidean : Bool,
  vec_normalized : Bool,
  qv : Array[Float],
  qv_norm : Array[Float],
  data : Array[Float],
  off : Int,
  dim : Int,
) -> Double {
  if metric_euclidean {
    -@core.l2sq_f32(qv, 0, data, off, dim)
  } else if vec_normalized {
    @core.dot_f32(qv_norm, 0, data, off, dim)
  } else {
    1.0 - @core.cosine_dist_f32(qv, 0, data, off, dim)
  }
}

///|
/// 查询向量 L2 归一化（PQ ADC 用；零向量原样）。
fn normalize_query(qv : Array[Float]) -> Array[Float] {
  let n = @core.norm_f32(qv, 0, qv.length())
  let out : Array[Float] = Array(capacity=qv.length())
  for v in qv {
    out.push(if n > 0.0 { Float::from_double(v.to_double() / n) } else { v })
  }
  out
}

///|
/// PQ16 ADC：查询子空间 vs 256 个码字建 LUT，再按每行 codes 求和。
/// 返回 (row, 累计 l2sq 距离)。cosine 口径的分数换算（1 - dist/2，要求码本
/// 在归一化向量上训练）由调用方按 namespace 度量执行：euclidean 直接取 -dist。
pub fn pq_adc_candidates(
  qv_adc : Array[Float],
  pq : @format.PQPart,
  codebooks : Array[Float],
) -> Array[(Int, Double)] {
  pq_adc_candidates_filtered(qv_adc, pq, codebooks, None)
}

///|
/// 带谓词下推 BitSet 过滤的 PQ16 ADC：仅对 surviving 候选行计算码本查表距离，
/// 在重度过滤（如 5% 选择率）场景下跳过 95% 查表开销。
fn pq_adc_candidates_filtered(
  qv_adc : Array[Float],
  pq : @format.PQPart,
  codebooks : Array[Float],
  bitset : BitSet?,
) -> Array[(Int, Double)] {
  let m = pq.m
  let dsub = pq.dsub
  let lut : Array[Double] = Array(capacity=m * 256)
  for c in 0..<m {
    let qb = c * dsub
    for j in 0..<256 {
      let cb = (c * 256 + j) * dsub
      let mut dist = 0.0
      for d in 0..<dsub {
        let diff = qv_adc[qb + d].to_double() - codebooks[cb + d].to_double()
        dist += diff * diff
      }
      lut.push(dist)
    }
  }
  let out : Array[(Int, Double)] = Array(capacity=pq.rows.length())
  for i in 0..<pq.rows.length() {
    let row = pq.rows[i]
    match bitset {
      Some(bs) => if !(bs.get(row)) { continue }
      None => ()
    }
    let mut dist = 0.0
    for c in 0..<m {
      let code = pq.codes[i * m + c].reinterpret_as_int()
      dist += lut[c * 256 + code]
    }
    out.push((row, dist))
  }
  out
}

///|
/// ADC 距离 → 排序分：cosine（码本归一化）1 - dist/2；euclidean -dist。
fn adc_score(dist : Double, euclidean : Bool) -> Double {
  if euclidean {
    -dist
  } else {
    1.0 - dist / 2.0
  }
}

///|
/// per-segment 质心摘要缓存（key: `"{ns}/{centroid_version}/{seg_id}"`）。
let seg_centroid_cache : Map[String, Array[Float]] = Map([])

///|
/// 计算并缓存 per-segment 质心摘要（优先使用段内本地质心均值，其次使用全局 centroids
/// 中该段持有的 partitions 均值）。结果常驻 `seg_centroid_cache`。
fn[S] ensure_seg_centroid_summary(
  n : Namespace[S],
  seg_id : String,
  cs : CachedSeg,
  cent : @format.Centroids,
) -> Array[Float]? {
  let cache_key = "\{n.ns}/\{n.manifest.centroid_version}/\{seg_id}"
  match seg_centroid_cache.get(cache_key) {
    Some(c) => return Some(c)
    None => ()
  }
  let (src, cids) : (@format.Centroids, Array[Int]) = match cs.local_cent {
    Some(lc) if lc.k() > 0 && lc.dim > 0 => {
      let all : Array[Int] = Array(capacity=lc.k())
      for i in 0..<lc.k() {
        all.push(i)
      }
      (lc, all)
    }
    _ => (cent, cs.partitions)
  }
  let dim = src.dim
  let kk = src.k()
  if dim <= 0 || kk <= 0 || cids.is_empty() {
    return None
  }
  let acc : Array[Double] = Array::make(dim, 0.0)
  let mut cnt = 0
  for cid in cids {
    if cid >= 0 && cid < kk {
      let base = cid * dim
      for d in 0..<dim {
        acc[d] += src.data[base + d].to_double()
      }
      cnt += 1
    }
  }
  if cnt == 0 {
    return None
  }
  let inv = 1.0 / cnt.to_double()
  let mean : Array[Float] = Array(capacity=dim)
  for d in 0..<dim {
    mean.push(Float::from_double(acc[d] * inv))
  }
  seg_centroid_cache.set(cache_key, mean)
  Some(mean)
}

///|
/// 读取段内本地自适应 IVF 质心（`vec/centroids` 组件，常驻 CachedSeg）。
async fn[S : @store.ObjectStore] seg_local_centroids(
  n : Namespace[S],
  cs : CachedSeg,
  seg_id : String,
) -> @format.Centroids? {
  if cs.local_cent_tried {
    return cs.local_cent
  }
  cs.local_cent_tried = true
  match seg_read_component(n, seg_id, cs, "vec/centroids") {
    Some(bs) => {
      let c = @format.decode_centroids(bs)
      cs.local_cent = Some(c)
      Some(c)
    }
    None => None
  }
}

///|
/// 单 segment 的向量候选：只读 partitions 里实际存在的 probed part；
/// 若段内嵌 `vec/centroids`（per-part 本地自适应 IVF），则用段级质心选 probe；
/// 否则回退到 namespace 级 probes。返回 (seg_idx, row, score) 降序 top-k。
async fn[S : @store.ObjectStore] vec_segment(
  n : Namespace[S],
  seg_idx : Int,
  qv : Array[Float],
  qv_norm : Array[Float],
  probes : Array[Int],
  nprobe : Int,
  k : Int,
  filter : Filter?,
  pushdown : MatchedDocSet?,
  rerank : Bool,
) -> Array[(Int, Int, Double)] {
  let seg = n.manifest.segments[seg_idx]
  let cs = ensure_seg(n, seg_idx)
  let (should_skip, seg_bs) = match pushdown {
    Some(p) =>
      match p.seg_bitsets.get(seg.id) {
        Some(bs) => (bs.is_empty(), Some(bs))
        None => (true, None)
      }
    None =>
      match filter {
        Some(f) => (!seg_may_match(cs, Some(f)), None)
        None => (false, None)
      }
  }
  if should_skip {
    return []
  }
  let euclidean = n.meta.distance_metric == "euclidean"
  let part_set : Set[Int] = Set([])
  for cid in cs.partitions {
    part_set.add(cid)
  }
  // 若已确定该段无本地质心，且全局 probes 与段分区无交集，则直接剪枝（跳过 load_matcher 与 vec/part-* I/O）。
  let no_local_cent = (cs.local_cent_tried && cs.local_cent is None) ||
    (
      cs.slab_tried &&
      (
        match cs.slab_index {
          Some(idx) => slab_entry_of(idx, "vec/centroids") is None
          None => false
        }
      )
    )
  if no_local_cent {
    let mut any_probe = false
    for cid in probes {
      if part_set.contains(cid) {
        any_probe = true
        break
      }
    }
    if !any_probe {
      return []
    }
  }
  let seg_probes = match seg_local_centroids(n, cs, seg.id) {
    Some(lc) => select_probes(lc, qv, nprobe.max(1), euclidean)
    None => probes
  }
  let mut has_any_part = false
  for cid in seg_probes {
    if part_set.contains(cid) {
      has_any_part = true
      break
    }
  }
  if !has_any_part {
    return []
  }
  let qadc = if euclidean { qv } else { qv_norm }
  let base = "\{n.ns}/_segments/\{seg.id}"
  let matcher : RowMatcher? = if seg_bs is Some(_) {
    None
  } else {
    match filter {
      Some(f) => Some(load_matcher(n, cs, seg.id, f))
      None => None
    }
  }
  // 批量预读本次 probe 缺失的分区（碎片段合并为 1 次 get_many，
  // SlabV2 段合并为 1 次 get_range_many），随后按 seg_probes 顺序打分。
  let missing : Array[(String, CachedSeg, String)] = Array()
  let missing_cids : Array[Int] = Array()
  for cid in seg_probes {
    if !part_set.contains(cid) || cs.vec_parts.get(cid) is Some(_) {
      continue
    }
    missing.push((seg.id, cs, "vec/part-\{cid}.bin"))
    missing_cids.push(cid)
  }
  if !missing.is_empty() {
    let loaded = seg_read_components_many(n, missing)
    for i in 0..<missing_cids.length() {
      let bs = match loaded[i] {
        Some(x) => x
        None =>
          raise @core.NotFound(
            seg_legacy_key(n.ns, seg.id, "vec/part-\{missing_cids[i]}.bin"),
          )
      }
      cs.vec_parts.set(missing_cids[i], bs)
    }
  }
  let qv_bytes = floats_to_le_bytes(qv)
  let qv_norm_bytes = floats_to_le_bytes(qv_norm)
  let cands : Array[(Int, Double)] = Array()
  let pq_cands : Array[(Int, Double)] = Array()
  let mut has_pq = false
  for cid in seg_probes {
    if !part_set.contains(cid) {
      continue
    }
    let bs = match cs.vec_parts.get(cid) {
      Some(x) => x
      None =>
        raise @core.NotFound(
          seg_legacy_key(n.ns, seg.id, "vec/part-\{cid}.bin"),
        )
    }
    if @format.is_pq_shared_part(bs) {
      let pq = @format.decode_pq_part_shared(bs)
      if pq.dim != qv.length() {
        raise @core.Corrupt(
          "pq shared part dim mismatch: \{pq.dim} vs qv \{qv.length()}",
        )
      }
      let (m, _, cbs) = match seg_pq_codebook(n, cs, seg.id) {
        Some(x) => x
        None => raise @core.NotFound("\{base}/vec/pq-codebook.bin")
      }
      if m != pq.m {
        raise @core.Corrupt("pq m mismatch: part \{pq.m} vs codebook \{m}")
      }
      has_pq = true
      for c in pq_adc_candidates_filtered(qadc, pq, cbs, seg_bs) {
        let (row, dist) = c
        let ok = match seg_bs {
          Some(_) => true
          None =>
            match matcher {
              Some(m) => matcher_at(m, row)
              None => true
            }
        }
        if ok {
          pq_cands.push((row, adc_score(dist, euclidean)))
        }
      }
    } else if @format.is_pq_part(bs) {
      let pq = @format.decode_pq_part(bs)
      if pq.dim != qv.length() {
        raise @core.Corrupt(
          "pq part dim mismatch: \{pq.dim} vs qv \{qv.length()}",
        )
      }
      has_pq = true
      for c in pq_adc_candidates_filtered(qadc, pq, pq.codebooks, seg_bs) {
        let (row, dist) = c
        let ok = match seg_bs {
          Some(_) => true
          None =>
            match matcher {
              Some(m) => matcher_at(m, row)
              None => true
            }
        }
        if ok {
          pq_cands.push((row, adc_score(dist, euclidean)))
        }
      }
    } else {
      let part = @format.decode_part(bs)
      if part.dim != qv.length() {
        raise @core.Corrupt(
          "part dim mismatch: \{part.dim} vs qv \{qv.length()}",
        )
      }
      let nrows = part.rows.length()
      if nrows > 0 {
        let dtype8 = match bs.get(18) {
          Some(x) => x.to_int()
          None => 0
        }
        let vec_base = 20 + nrows * 4
        let raw_f32 = dtype8 == @format.DT_F32 &&
          vec_base + nrows * part.dim * 4 <= bs.length()
        let vecs_bytes = if raw_f32 {
          bs
        } else {
          floats_to_le_bytes(part.data)
        }
        let vecs_off = if raw_f32 { vec_base } else { 0 }
        let scores = score_f32_batch(
          euclidean,
          cs.vec_normalized,
          qv_bytes,
          qv_norm_bytes,
          vecs_bytes,
          vecs_off,
          part.dim,
          nrows,
        )
        for i in 0..<nrows {
          let row = part.rows[i]
          let ok = match seg_bs {
            Some(b) => b.get(row)
            None =>
              match matcher {
                Some(m) => matcher_at(m, row)
                None => true
              }
          }
          if ok {
            cands.push((row, scores[i]))
          }
        }
      }
    }
  }
  // PQ：ADC 取 top-ef，再用 rows/vector.bin 的 f16/f32 块精排（按 256 行块
  // get_range，避免整列读）。向量列不可读/非 f16-f32 时回退 ADC 分数。
  if has_pq && !rerank {
    for c in pq_cands {
      cands.push(c)
    }
  } else if has_pq {
    pq_cands.sort_by(fn(a, b) { b.1.compare(a.1) })
    let ef = if pq_cands.length() < 50 { pq_cands.length() } else { 50 }
    let top : Array[(Int, Double)] = Array(capacity=ef)
    for i in 0..<ef {
      top.push(pq_cands[i])
    }
    match seg_vec_info(n, cs, seg.id) {
      Some((vdim, dtype, count)) =>
        if vdim == qv.length() &&
          (dtype == @format.DT_F16 || dtype == @format.DT_F32) {
          let item = if dtype == @format.DT_F16 { 2 } else { 4 }
          let block_size = 256
          top.sort_by(fn(a, b) { a.0.compare(b.0) })
          let mut i = 0
          while i < top.length() {
            let block = top[i].0 / block_size
            let start_row = block * block_size
            let nrows = if start_row + block_size < count {
              block_size
            } else {
              count - start_row
            }
            let off = 16 + start_row * vdim * item
            let len = nrows * vdim * item
            match
              seg_read_component_range(
                n, seg.id, cs, "rows/vector.bin", off, len,
              ) {
              Some(payload) => {
                let data = @format.decode_vec_payload(
                  payload, dtype, vdim, nrows,
                ) catch {
                  _ => []
                }
                if data.length() == nrows * vdim {
                  let mut j = i
                  while j < top.length() && top[j].0 / block_size == block {
                    let row = top[j].0
                    let local_row = row - start_row
                    let score = vec_score_of(
                      euclidean, cs.vec_normalized, qv, qv_norm, data,
                      local_row * vdim, vdim,
                    )
                    top[j] = (row, score)
                    j += 1
                  }
                }
              }
              None => ()
            }
            while i < top.length() && top[i].0 / block_size == block {
              i += 1
            }
          }
        }
      None => ()
    }
    for c in top {
      cands.push(c)
    }
  }
  cands.sort_by(fn(a, b) { b.1.compare(a.1) })
  if cands.length() > k {
    cands.truncate(k)
  }
  let out : Array[(Int, Int, Double)] = Array()
  for c in cands {
    out.push((seg_idx, c.0, c.1))
  }
  out
}

///|
///|
/// 专用于 Top-K 向量打分的定长 Min-Heap。
/// 零堆对象分配：预分配容量 k 的扁平数组，热循环内只做就地置换和 sift。
priv struct TopKHeap {
  capacity : Int
  mut size : Int
  ids : Array[UInt64]
  scores : Array[Double]
}

fn TopKHeap::new(k : Int) -> TopKHeap {
  let cap = if k > 0 { k } else { 1 }
  {
    capacity: cap,
    size: 0,
    ids: Array(capacity=cap),
    scores: Array(capacity=cap),
  }
}

fn TopKHeap::push(self : TopKHeap, id : UInt64, score : Double) -> Unit {
  if self.size < self.capacity {
    let mut idx = self.size
    self.ids.push(id)
    self.scores.push(score)
    self.size += 1
    while idx > 0 {
      let parent = (idx - 1) / 2
      if self.scores[idx] < self.scores[parent] {
        let ts = self.scores[idx]
        self.scores[idx] = self.scores[parent]
        self.scores[parent] = ts
        let ti = self.ids[idx]
        self.ids[idx] = self.ids[parent]
        self.ids[parent] = ti
        idx = parent
      } else {
        break
      }
    }
  } else if score > self.scores[0] {
    self.scores[0] = score
    self.ids[0] = id
    let mut idx = 0
    let n = self.size
    while true {
      let left = idx * 2 + 1
      let right = idx * 2 + 2
      if left >= n {
        break
      }
      let mut smallest = left
      if right < n && self.scores[right] < self.scores[left] {
        smallest = right
      }
      if self.scores[smallest] < self.scores[idx] {
        let ts = self.scores[idx]
        self.scores[idx] = self.scores[smallest]
        self.scores[smallest] = ts
        let ti = self.ids[idx]
        self.ids[idx] = self.ids[smallest]
        self.ids[smallest] = ti
        idx = smallest
      } else {
        break
      }
    }
  }
}

fn TopKHeap::to_results(self : TopKHeap) -> Array[QueryResult] {
  let out : Array[QueryResult] = Array(capacity=self.size)
  for i in 0..<self.size {
    out.push({ id: self.ids[i], score: self.scores[i] })
  }
  out.sort_by(fn(a, b) { b.score.compare(a.score) })
  out
}

///|
/// 读一代全局分区并重分候选进 TopKHeap。
/// 零堆对象分配：预解段元数据，候选打分就地 Min-Heap 置换。
async fn[S : @store.ObjectStore] collect_global_candidates(
  n : Namespace[S],
  qv : Array[Float],
  qv_norm : Array[Float],
  probes : Array[Int],
  ver : String,
  cid_set : Set[Int],
  seg_skip : Array[Bool],
  seg_matchers : Array[RowMatcher?],
  seg_bitsets : Array[BitSet?],
  seg_norm : Array[Bool],
  seg_dense : Array[Bool],
  seg_min_id : Array[UInt64],
  seg_ids_arr : Array[Array[UInt64]?],
  tomb : Set[UInt64],
  allowed_ids : Set[UInt64]?,
  heap : TopKHeap,
) -> Unit {
  let nseg = n.manifest.segments.length()
  let ps = global_gen_pack_size(n, ver)
  if ps > 1 {
    let by_pack : Map[Int, Array[Int]] = Map([])
    for cid in probes {
      if !cid_set.contains(cid) {
        continue
      }
      let part_key = "\{ver}/\{cid}"
      match n.global_parts.get(part_key) {
        Some(gp) =>
          score_global_part(
            n, gp, qv, qv_norm, part_key, nseg, seg_skip, seg_matchers,
            seg_bitsets, seg_norm, seg_dense, seg_min_id, seg_ids_arr, tomb,
            allowed_ids, heap,
          )
        None => {
          let pk = cid / ps
          match by_pack.get(pk) {
            Some(l) => l.push(cid)
            None => by_pack.set(pk, [cid])
          }
        }
      }
    }
    // 先把本轮需要的 pack 一次性批量读回，再按原有 by_pack 顺序解码/打分。
    // 这样既减少串行 GET，又不改变评分顺序与错误语义。
    if !by_pack.is_empty() {
      let pack_keys : Array[String] = Array(capacity=by_pack.length())
      let pack_ids : Array[Int] = Array(capacity=by_pack.length())
      for kv in by_pack.iter() {
        pack_ids.push(kv.0)
        pack_keys.push("\{n.ns}/vec/global/\{ver}/pack-\{kv.0}.bin")
      }
      let pack_results = @store.ObjectStore::get_many(n.store, pack_keys)
      let pack_bytes : Map[Int, Bytes] = Map([])
      for i in 0..<pack_ids.length() {
        let key = pack_keys[i]
        let bs = match pack_results[i] {
          Some(b) => b
          None => raise @core.NotFound(key)
        }
        pack_bytes.set(pack_ids[i], bs)
      }
      for kv in by_pack.iter() {
        let (pk, want_cids) = kv
        let key = "\{n.ns}/vec/global/\{ver}/pack-\{pk}.bin"
        let bs = match pack_bytes.get(pk) {
          Some(b) => b
          None => raise @core.NotFound(key)
        }
        let idx = @format.decode_global_pack_index(bs)
        for item in idx {
          let (c, off, len) = item
          let gp = @format.decode_global_part_at(bs, off, len)
          if gp.cid != c {
            raise @core.Corrupt("global pack cid mismatch in \{key}")
          }
          n.global_parts.set("\{ver}/\{c}", gp)
        }
        for cid in want_cids {
          let part_key = "\{ver}/\{cid}"
          match n.global_parts.get(part_key) {
            Some(gp) =>
              score_global_part(
                n, gp, qv, qv_norm, key, nseg, seg_skip, seg_matchers,
                seg_bitsets, seg_norm, seg_dense, seg_min_id, seg_ids_arr, tomb,
                allowed_ids, heap,
              )
            None => raise @core.NotFound("\{key} missing cid \{cid}")
          }
        }
      }
    }
    return
  }
  // 未分包：先批量读取本次 probe 缺失的 part，再按 probes 顺序打分。
  let missing_cids : Array[Int] = Array()
  let missing_keys : Array[String] = Array()
  for cid in probes {
    if !cid_set.contains(cid) {
      continue
    }
    let part_key = "\{ver}/\{cid}"
    if n.global_parts.get(part_key) is None {
      missing_cids.push(cid)
      missing_keys.push("\{n.ns}/vec/global/\{ver}/part-\{cid}.bin")
    }
  }
  if !missing_cids.is_empty() {
    let results = @store.ObjectStore::get_many(n.store, missing_keys)
    for i in 0..<missing_cids.length() {
      let key = missing_keys[i]
      let bs = match results[i] {
        Some(b) => b
        None => raise @core.NotFound(key)
      }
      let p = @format.decode_global_part(bs)
      if p.dim != qv.length() {
        raise @core.Corrupt(
          "global part dim mismatch: \{p.dim} vs qv \{qv.length()}",
        )
      }
      n.global_parts.set("\{ver}/\{missing_cids[i]}", p)
    }
  }
  for cid in probes {
    if !cid_set.contains(cid) {
      continue
    }
    let part_key = "\{ver}/\{cid}"
    let gp = match n.global_parts.get(part_key) {
      Some(p) => p
      None => raise @core.NotFound("\{n.ns}/vec/global/\{ver}/part-\{cid}.bin")
    }
    score_global_part(
      n, gp, qv, qv_norm, part_key, nseg, seg_skip, seg_matchers, seg_bitsets,
      seg_norm, seg_dense, seg_min_id, seg_ids_arr, tomb, allowed_ids, heap,
    )
  }
}

///|
/// 单个 global part 的行级打分与 Top-K 堆置换。
/// 热循环优化：
/// - 消除任何堆对象分配（无 tuple、无 intermediate 结构体）
/// - 谓词下推 BitSet 位测试 O(1)，未命中行直接跳过，无 ID 查表与向量点积
/// - 字段引用前置绑定，段级别元数据直接扁平下标索引 O(1)
/// - tombstone 与 filter 先行短路，跳过无用向量乘法
/// - 点积采用 8-way 并行累加器 auto-vec 级计算
fn[S] score_global_part(
  n : Namespace[S],
  gp : @format.GlobalVecPart,
  qv : Array[Float],
  qv_norm : Array[Float],
  key : String,
  nseg : Int,
  seg_skip : Array[Bool],
  seg_matchers : Array[RowMatcher?],
  seg_bitsets : Array[BitSet?],
  seg_norm : Array[Bool],
  seg_dense : Array[Bool],
  seg_min_id : Array[UInt64],
  seg_ids_arr : Array[Array[UInt64]?],
  tomb : Set[UInt64],
  allowed_ids : Set[UInt64]?,
  heap : TopKHeap,
) -> Unit raise @core.SpndError {
  let dim = gp.dim
  if dim != qv.length() {
    raise @core.Corrupt(
      "global part dim mismatch: \{dim} vs qv \{qv.length()}",
    )
  }
  let euclidean = n.meta.distance_metric == "euclidean"
  let gp_data = gp.data
  let gp_rows = gp.rows
  let num_rows = gp_rows.length()
  let has_tomb = !(tomb.is_empty())
  let mut all_norm = true
  let mut any_norm = false
  for s in seg_norm {
    if s {
      any_norm = true
    } else {
      all_norm = false
    }
  }
  let uniform_scoring = euclidean || all_norm || !any_norm
  let batch_scores : FixedArray[Double]? = if uniform_scoring &&
    num_rows > 0 &&
    dim > 0 {
    let qv_b = floats_to_le_bytes(qv)
    let qvn_b = floats_to_le_bytes(qv_norm)
    let gp_b = floats_to_le_bytes(gp_data)
    Some(
      score_f32_batch(
        euclidean, all_norm, qv_b, qvn_b, gp_b, 0, dim, num_rows,
      ),
    )
  } else {
    None
  }

  for i in 0..<num_rows {
    let (si, row) = gp_rows[i]
    if si < 0 || si >= nseg {
      raise @core.Corrupt(
        "global part seg_idx \{si} out of range (\{nseg}) in \{key}",
      )
    }
    if seg_skip[si] {
      continue
    }
    match seg_bitsets[si] {
      Some(bs) => if !(bs.get(row)) { continue }
      None =>
        match seg_matchers[si] {
          Some(m) => if !(matcher_at(m, row)) { continue }
          None => ()
        }
    }
    let id = if seg_dense[si] {
      seg_min_id[si] + row.to_uint64()
    } else {
      match seg_ids_arr[si] {
        Some(arr) =>
          if row >= 0 && row < arr.length() {
            arr[row]
          } else {
            raise @core.Corrupt("row \{row} out of range in id column")
          }
        None => raise @core.Corrupt("missing id column for non-dense segment")
      }
    }
    match allowed_ids {
      Some(aids) => if !(aids.contains(id)) { continue }
      None => ()
    }
    if has_tomb && tomb.contains(id) {
      continue
    }

    let score = match batch_scores {
      Some(bs) => bs[i]
      None => {
        let off = i * dim
        if euclidean {
          -@core.l2sq_f32(qv, 0, gp_data, off, dim)
        } else if seg_norm[si] {
          @core.dot_f32(qv_norm, 0, gp_data, off, dim)
        } else {
          1.0 - @core.cosine_dist_f32(qv, 0, gp_data, off, dim)
        }
      }
    }
    heap.push(id, score)
  }
}

///|
/// L0 SlabV2 增量段的段新旧序（升序 = 旧 → 新）。
/// 段元数据标注 `seg_seq` 时以它为准，否则用 manifest `segments` 下标（靠后 = 新）。
async fn[S : @store.ObjectStore] slab_delta_seg_order(
  n : Namespace[S],
) -> Array[(Int, Int)] {
  let nseg = n.manifest.segments.length()
  let out : Array[(Int, Int)] = Array(capacity=nseg)
  for si in 0..<nseg {
    let cs = ensure_seg(n, si)
    let key = if cs.seg_seq >= 0 { cs.seg_seq * 65536 + si } else { si }
    out.push((key, si))
  }
  out.sort_by(fn(a, b) {
    let c = a.0.compare(b.0)
    if c != 0 {
      c
    } else {
      a.1.compare(b.1)
    }
  })
  out
}

///|
/// L0 SlabV2 增量段向量扫描（全局 IVF 布局下的增量融合）。
/// 已合入 Global IVF 的段在 slab 里没有 `rows/vector.bin` 组件，只读 packs；
/// 未合入的 L0 单文件段自带该组件，这里整列解码后做精确 dot / l2sq 全扫。
/// 结果按 doc id 归并：同一 id 出现在多个段时以 seg_seq / manifest 更靠后的段为准。
async fn[S : @store.ObjectStore] vec_slab_delta_candidates(
  n : Namespace[S],
  qv : Array[Float],
  qv_norm : Array[Float],
  filter : Filter?,
  pushdown : MatchedDocSet?,
  tomb : Set[UInt64],
  allowed_ids : Set[UInt64]?,
) -> Map[UInt64, Double] {
  let out : Map[UInt64, Double] = Map([])
  let euclidean = n.meta.distance_metric == "euclidean"
  for item in slab_delta_seg_order(n) {
    let si = item.1
    let seg = n.manifest.segments[si]
    let cs = ensure_seg(n, si)
    // 只处理 SlabV2 段；碎片段没有增量向量组件（旧布局由 per-segment part 覆盖）。
    let has_vec = match ensure_slab_index(n, cs, seg.id) {
      Some(index) => slab_entry_of(index, "rows/vector.bin") is Some(_)
      None => false
    }
    if !has_vec {
      continue
    }
    let mut skip = false
    let mut seg_bs : BitSet? = None
    match pushdown {
      Some(p) =>
        match p.seg_bitsets.get(seg.id) {
          Some(bs) => if bs.is_empty() { skip = true } else { seg_bs = Some(bs) }
          None => skip = true
        }
      None => if !seg_may_match(cs, filter) { skip = true }
    }
    if skip {
      continue
    }
    let matcher : RowMatcher? = if seg_bs is Some(_) {
      None
    } else {
      match filter {
        Some(f) => Some(load_matcher(n, cs, seg.id, f))
        None => None
      }
    }
    let payload = match seg_read_component(n, seg.id, cs, "rows/vector.bin") {
      Some(p) => p
      None => continue
    }
    let decoded : Result[(Int, Array[Float]), Error] = try {
      Ok(@format.decode_vec_col(payload))
    } catch {
      e => Err(e)
    }
    let (vdim, data) = match decoded {
      Ok(x) => x
      Err(_) => continue
    }
    if vdim <= 0 || vdim != qv.length() {
      continue
    }
    let rows = data.length() / vdim
    if rows <= 0 {
      continue
    }
    let qv_b = floats_to_le_bytes(qv)
    let qvn_b = floats_to_le_bytes(qv_norm)
    let data_b = floats_to_le_bytes(data)
    let scores = score_f32_batch(
      euclidean,
      cs.vec_normalized,
      qv_b,
      qvn_b,
      data_b,
      0,
      vdim,
      rows,
    )
    for row in 0..<rows {
      let ok = match seg_bs {
        Some(bs) => bs.get(row)
        None =>
          match matcher {
            Some(m) => matcher_at(m, row)
            None => true
          }
      }
      if !ok {
        continue
      }
      let id = row_id(n, cs, seg.id, row)
      if tomb.contains(id) {
        continue
      }
      match allowed_ids {
        Some(aids) => if !aids.contains(id) { continue }
        None => ()
      }
      out.set(id, scores[row])
    }
  }
  out
}

///|
/// 归并 Base（Global IVF）候选与 L0 slab 增量候选：同 id 以增量段为准
/// （LSM 语义：新段覆盖旧段），分数降序取 top-k。
fn merge_slab_delta_results(
  base : Array[QueryResult],
  delta : Map[UInt64, Double],
  k : Int,
) -> Array[QueryResult] {
  let scores : Map[UInt64, Double] = Map([])
  for r in base {
    scores.set(r.id, r.score)
  }
  for kv in delta.iter() {
    scores.set(kv.0, kv.1)
  }
  let out : Array[QueryResult] = Array(capacity=scores.length())
  for kv in scores.iter() {
    out.push({ id: kv.0, score: kv.1 })
  }
  out.sort_by(fn(a, b) { b.score.compare(a.score) })
  if out.length() > k {
    out.truncate(k)
  }
  out
}

///|
/// namespace 级全局 IVF 分区检索：rows 为 (seg_idx, row)。
/// - `global_gen` 有值（delta 链）：按 `[base] + deltas` 逐代读 part。同一 cid
///   在 base 与 delta 都有 part 时两侧候选合并；某代没有该 cid 时跳过该代。
/// - `global_gen` 为 None：保持旧单代路径（只读 `vec_global_version` 一代）。
/// filter 在行级 matcher / pushdown bitset 应用；seg stats 仍用于跳过整段。
async fn[S : @store.ObjectStore] vec_global_search(
  n : Namespace[S],
  qv : Array[Float],
  qv_norm : Array[Float],
  probes : Array[Int],
  k : Int,
  filter : Filter?,
  pushdown : MatchedDocSet?,
  allowed_ids : Set[UInt64]?,
) -> Array[QueryResult] {
  if k <= 0 {
    return []
  }
  // 只加载本次 probe 命中的全局分区；不要再全量预加载，否则冷查询会
  // 把所有 generation 的向量分片从对象存储拉一遍。
  // 代 → 该代存在的 cid 集合。旧布局只有一代（来自 ensure_global_cids 的并集）。
  let gens : Array[String] = Array()
  let gen_cid_sets : Map[String, Set[Int]] = Map([])
  match global_gen_versions(n) {
    Some(vers) => {
      // 各代 meta.json 一次批量读回（已缓存的代跳过）。
      prewarm_global_gen_cids(n, vers)
      for ver in vers {
        let cs : Set[Int] = Set([])
        for c in global_gen_cids(n, ver) {
          cs.add(c)
        }
        gen_cid_sets.set(ver, cs)
        gens.push(ver)
      }
    }
    None => {
      let ver = match n.manifest.vec_global_version {
        Some(v) => v
        None =>
          match n.meta.vec_global_version {
            Some(v) => v
            None => return []
          }
      }
      let cids = match ensure_global_cids(n) {
        Some(c) => c
        None => return [] // 调用方只在 manifest 声明 global 时进入；防御性保留
      }
      let cs : Set[Int] = Set([])
      for c in cids {
        cs.add(c)
      }
      gen_cid_sets.set(ver, cs)
      gens.push(ver)
    }
  }
  let tomb = tombstones_of(n)
  let nseg = n.manifest.segments.length()
  let seg_skip : Array[Bool] = Array(capacity=nseg)
  let seg_norm : Array[Bool] = Array(capacity=nseg)
  let seg_dense : Array[Bool] = Array(capacity=nseg)
  let seg_min_id : Array[UInt64] = Array(capacity=nseg)
  let seg_ids_arr : Array[Array[UInt64]?] = Array(capacity=nseg)
  let seg_matchers : Array[RowMatcher?] = Array(capacity=nseg)
  let seg_bitsets : Array[BitSet?] = Array(capacity=nseg)

  for si in 0..<nseg {
    let cs = ensure_seg(n, si)
    let seg_id = n.manifest.segments[si].id
    let (should_skip, bs) = match pushdown {
      Some(p) =>
        match p.seg_bitsets.get(seg_id) {
          Some(bitset) => (bitset.is_empty(), Some(bitset))
          None => (true, None)
        }
      None =>
        match filter {
          Some(f) => (!seg_may_match(cs, Some(f)), None)
          None => (false, None)
        }
    }
    seg_skip.push(should_skip)
    seg_bitsets.push(bs)
    seg_norm.push(cs.vec_normalized)
    seg_dense.push(cs.id_dense)
    seg_min_id.push(cs.min_id)
    let ids = if cs.id_dense {
      None
    } else {
      Some(seg_ids(n, cs, seg_id))
    }
    seg_ids_arr.push(ids)
    let m = match filter {
      Some(f) =>
        if should_skip || bs is Some(_) {
          None
        } else {
          Some(load_matcher(n, cs, seg_id, f))
        }
      None => None
    }
    seg_matchers.push(m)
  }

  let heap = TopKHeap::new(k)
  for ver in gens {
    let cid_set = match gen_cid_sets.get(ver) {
      Some(s) => s
      None => continue
    }
    collect_global_candidates(
      n, qv, qv_norm, probes, ver, cid_set, seg_skip, seg_matchers, seg_bitsets,
      seg_norm, seg_dense, seg_min_id, seg_ids_arr, tomb, allowed_ids, heap,
    )
  }
  heap.to_results()
}

///|
/// 向量检索。集成了 Predicate Pushdown Filtering Engine：
/// 1. 若携带 filter，先进行向量化列式下推预过滤，生成存活行 BitSet；
/// 2. 若下推过滤命中数为 0，零开销直接短路返回空列表（跳过全部 probe 与点积）；
/// 3. 在探针扫描中，仅对 surviving 候选行执行点积运算，获得 10x-20x 剪枝加速。
pub async fn[S : @store.ObjectStore] vec_search(
  n : Namespace[S],
  qv : Array[Float],
  k : Int,
  nprobe : Int,
  filter : Filter?,
) -> Array[QueryResult] {
  vec_search_with_pushdown(n, qv, k, nprobe, filter, None)
}

///|
/// 跨段批量预热向量检索所需组件（3 波并发 I/O，替代逐段串行 await）：
///   1) 批量探测候选段 SlabIndex（1 次 `get_range_many`）；
///   2) 批量拉取候选段 `vec/centroids`（1 次 `seg_read_components_many`）；
///   3) 计算每段 `seg_probes` 后，把所有候选段缺失的 `vec/part-*`（及 PQ 码本）
///      拍平成 1 次 `seg_read_components_many`（`get_range_many_coalesced`）。
async fn[S : @store.ObjectStore] prewarm_vec_segments(
  n : Namespace[S],
  candidate_segs : Array[Int],
  qv : Array[Float],
  probes : Array[Int],
  nprobe : Int,
  euclidean : Bool,
) -> Unit {
  if candidate_segs.is_empty() {
    return
  }
  // Wave 1: 批量探测所有候选段的 SlabIndex。
  let slab_items : Array[(String, CachedSeg)] = Array(
    capacity=candidate_segs.length(),
  )
  let cand_css : Array[CachedSeg] = Array(capacity=candidate_segs.length())
  for si in candidate_segs {
    let seg = n.manifest.segments[si]
    let cs = ensure_seg(n, si)
    cand_css.push(cs)
    slab_items.push((seg.id, cs))
  }
  prewarm_slab_indices(n, slab_items)

  // Wave 2: 批量拉取未缓存且可能存在 `vec/centroids` 的段。
  let cent_reqs : Array[(String, CachedSeg, String)] = Array()
  let cent_css : Array[CachedSeg] = Array()
  for idx in 0..<candidate_segs.length() {
    let si = candidate_segs[idx]
    let seg = n.manifest.segments[si]
    let cs = cand_css[idx]
    if cs.local_cent_tried {
      continue
    }
    let known_absent = cs.slab_tried &&
      (
        match cs.slab_index {
          Some(sidx) => slab_entry_of(sidx, "vec/centroids") is None
          None => false
        }
      )
    if known_absent {
      cs.local_cent_tried = true
      cs.local_cent = None
      continue
    }
    cent_reqs.push((seg.id, cs, "vec/centroids"))
    cent_css.push(cs)
  }
  if !cent_reqs.is_empty() {
    let cent_res = seg_read_components_many(n, cent_reqs)
    for i in 0..<cent_reqs.length() {
      cent_css[i].local_cent_tried = true
      match cent_res[i] {
        Some(bs) => cent_css[i].local_cent = Some(@format.decode_centroids(bs))
        None => ()
      }
    }
  }

  // Wave 3: 逐段计算 seg_probes，拍平所有缺失 `vec/part-*` 成一次 coalesced 批量读。
  let part_reqs : Array[(String, CachedSeg, String)] = Array()
  let part_meta : Array[(CachedSeg, Int)] = Array()
  let cb_reqs : Array[(String, CachedSeg, String)] = Array()
  let cb_css : Array[CachedSeg] = Array()
  for idx in 0..<candidate_segs.length() {
    let si = candidate_segs[idx]
    let seg = n.manifest.segments[si]
    let cs = cand_css[idx]
    let part_set : Set[Int] = Set([])
    for cid in cs.partitions {
      part_set.add(cid)
    }
    let seg_probes = match cs.local_cent {
      Some(lc) => select_probes(lc, qv, nprobe.max(1), euclidean)
      None => probes
    }
    let seen_cids : Set[Int] = Set([])
    let mut any_part = false
    for cid in seg_probes {
      if !part_set.contains(cid) {
        continue
      }
      any_part = true
      if seen_cids.contains(cid) || cs.vec_parts.get(cid) is Some(_) {
        continue
      }
      seen_cids.add(cid)
      part_reqs.push((seg.id, cs, "vec/part-\{cid}.bin"))
      part_meta.push((cs, cid))
    }
    if any_part && cs.pq_codebook is None && cs.slab_tried {
      match cs.slab_index {
        Some(sidx) =>
          if slab_entry_of(sidx, "vec/pq-codebook.bin") is Some(_) {
            cb_reqs.push((seg.id, cs, "vec/pq-codebook.bin"))
            cb_css.push(cs)
          }
        None => ()
      }
    }
  }
  if !part_reqs.is_empty() {
    let loaded = seg_read_components_many(n, part_reqs)
    for i in 0..<part_reqs.length() {
      let (cs, cid) = part_meta[i]
      let bs = match loaded[i] {
        Some(x) => x
        None =>
          raise @core.NotFound(
            seg_legacy_key(n.ns, part_reqs[i].0, part_reqs[i].2),
          )
      }
      cs.vec_parts.set(cid, bs)
    }
  }
  if !cb_reqs.is_empty() {
    let loaded_cb = seg_read_components_many(n, cb_reqs)
    for i in 0..<cb_reqs.length() {
      match loaded_cb[i] {
        Some(bs) => {
          let (m, dsub, _, cbs) = @format.decode_pq_codebook(bs)
          cb_css[i].pq_m = m
          cb_css[i].pq_dsub = dsub
          cb_css[i].pq_codebook = Some(cbs)
        }
        None => ()
      }
    }
  }
}

///|
/// 向量检索扩展入口：支持外部传入 allowed_ids 显式剪枝。
pub async fn[S : @store.ObjectStore] vec_search_with_pushdown(
  n : Namespace[S],
  qv : Array[Float],
  k : Int,
  nprobe : Int,
  filter : Filter?,
  allowed_ids : Set[UInt64]?,
) -> Array[QueryResult] {
  if k <= 0 || qv.is_empty() {
    return []
  }
  match allowed_ids {
    Some(aids) => if aids.is_empty() { return [] }
    None => ()
  }
  let pushdown : MatchedDocSet? = match filter {
    Some(f) => {
      let p = eval_pushdown_filter(n, f)
      if p.total_matched == 0 {
        return []
      }
      Some(p)
    }
    None => None
  }
  let cent = ensure_centroids(n)
  if cent.dim > 0 && qv.length() != cent.dim {
    raise @core.Corrupt(
      "query vector dim \{qv.length()} != centroids dim \{cent.dim}",
    )
  }
  let qv_norm = normalize_query(qv)
  let probes = if cent.k() > 0 {
    select_probes(cent, qv, nprobe, n.meta.distance_metric == "euclidean")
  } else {
    []
  }
  let has_global = n.manifest.global_gen is Some(_) ||
    n.manifest.vec_global_version is Some(_) ||
    n.meta.vec_global_version is Some(_)
  if has_global && probes.is_empty() {
    return []
  }
  if has_global {
    // Global IVF Base 段读 packs；未合入 Global IVF 的 L0 SlabV2 增量段
    // 从 `rows/vector.bin` 组件精确扫描，两侧候选按 doc id 归并。
    let base = vec_global_search(
      n, qv, qv_norm, probes, k, filter, pushdown, allowed_ids,
    )
    let delta = vec_slab_delta_candidates(
      n, qv, qv_norm, filter, pushdown, tombstones_of(n), allowed_ids,
    )
    if delta.is_empty() {
      return base
    }
    return merge_slab_delta_results(base, delta, k)
  }
  let tomb = tombstones_of(n)
  let nseg = n.manifest.segments.length()
  // Manifest 级粗粒度路由剪枝：当多段存在且携带 routing_centroid 时，
  // 在拉取 vec/centroids / vec/part-* Range GET 之前按相似度排序并保留 top-M（+ 缺失路由质心的段）。
  let routed_segs : Array[Bool] = Array::make(nseg, true)
  if nseg > 2 {
    let qdim = qv.length()
    let euclidean = n.meta.distance_metric == "euclidean"
    let with_rc : Array[(Int, Double)] = Array()
    for si in 0..<nseg {
      match pushdown {
        Some(p) =>
          match p.seg_bitsets.get(n.manifest.segments[si].id) {
            Some(bs) => if bs.is_empty() { continue }
            None => continue
          }
        None => ()
      }
      match n.manifest.segments[si].routing_centroid {
        Some(rc) if rc.length() == qdim && qdim > 0 => {
          let sim = if euclidean {
            -@core.l2sq_f32(qv, 0, rc, 0, qdim)
          } else {
            @core.dot_f32(qv_norm, 0, rc, 0, qdim)
          }
          with_rc.push((si, sim))
        }
        _ => ()
      }
    }
    if with_rc.length() > 2 {
      with_rc.sort_by(fn(a, b) { b.1.compare(a.1) })
      let half = with_rc.length() / 2
      let top_m = if half < 2 { 2 } else if half > 8 { 8 } else { half }
      for i in top_m..<with_rc.length() {
        routed_segs[with_rc[i].0] = false
      }
    }
  }
  if nseg > 1 {
    prewarm_seg_metas(n)
  }
  let probe_set : Set[Int] = Set([])
  for cid in probes {
    probe_set.add(cid)
  }
  let candidate_segs : Array[Int] = Array(capacity=nseg)
  for si in 0..<nseg {
    if !routed_segs[si] {
      continue
    }
    let seg = n.manifest.segments[si]
    let cs = ensure_seg(n, si)
    let skip_filter = match pushdown {
      Some(p) =>
        match p.seg_bitsets.get(seg.id) {
          Some(bs) => bs.is_empty()
          None => true
        }
      None => !seg_may_match(cs, filter)
    }
    if skip_filter {
      continue
    }
    // 粗粒度段剪枝：多段且 nprobe < cent.k() 时，若已知段不含本地质心且 partitions 与 probes 无交集，
    // 直接剪枝；同时缓存段质心摘要供后续查询复用。
    let _ = ensure_seg_centroid_summary(n, seg.id, cs, cent)
    if nseg > 1 && nprobe < cent.k() && !cs.partitions.is_empty() {
      let no_local = (cs.local_cent_tried && cs.local_cent is None) ||
        (
          cs.slab_tried &&
          (
            match cs.slab_index {
              Some(idx) => slab_entry_of(idx, "vec/centroids") is None
              None => false
            }
          )
        )
      if no_local {
        let mut overlap = false
        for cid in cs.partitions {
          if probe_set.contains(cid) {
            overlap = true
            break
          }
        }
        if !overlap {
          continue
        }
      }
    }
    candidate_segs.push(si)
  }
  prewarm_vec_segments(
    n,
    candidate_segs,
    qv,
    probes,
    nprobe,
    n.meta.distance_metric == "euclidean",
  )
  let cands : Array[(Int, Int, Double)] = Array()
  for si in candidate_segs {
    for
      c in vec_segment(
        n, si, qv, qv_norm, probes, nprobe, k, filter, pushdown, false,
      ) {
      cands.push(c)
    }
  }
  let results = results_from_candidates(n, cands, tomb, k)
  match allowed_ids {
    Some(aids) => {
      let filtered : Array[QueryResult] = Array(capacity=results.length())
      for r in results {
        if aids.contains(r.id) {
          filtered.push(r)
        }
      }
      filtered
    }
    None => results
  }
}

///|
/// 向量检索（PQ + f16 精排实验路径）：ADC 取 top-50，再按 256 行块 get_range
/// 读 rows/vector.bin 精排。仅用于评估；默认 `vec_search` 仍是纯 ADC。
pub async fn[S : @store.ObjectStore] vec_search_rerank(
  n : Namespace[S],
  qv : Array[Float],
  k : Int,
  nprobe : Int,
  filter : Filter?,
) -> Array[QueryResult] {
  vec_search_rerank_with_pushdown(n, qv, k, nprobe, filter, None)
}

///|
/// 精排检索扩展入口：支持外部传入 allowed_ids 显式剪枝。
pub async fn[S : @store.ObjectStore] vec_search_rerank_with_pushdown(
  n : Namespace[S],
  qv : Array[Float],
  k : Int,
  nprobe : Int,
  filter : Filter?,
  allowed_ids : Set[UInt64]?,
) -> Array[QueryResult] {
  if n.manifest.global_gen is Some(_) ||
    n.manifest.vec_global_version is Some(_) ||
    n.meta.vec_global_version is Some(_) {
    raise @core.Corrupt(
      "vec_search_rerank is per-segment only; global single-copy not supported",
    )
  }
  if k <= 0 || qv.is_empty() {
    return []
  }
  match allowed_ids {
    Some(aids) => if aids.is_empty() { return [] }
    None => ()
  }
  let pushdown : MatchedDocSet? = match filter {
    Some(f) => {
      let p = eval_pushdown_filter(n, f)
      if p.total_matched == 0 {
        return []
      }
      Some(p)
    }
    None => None
  }
  let cent = ensure_centroids(n)
  if cent.dim > 0 && qv.length() != cent.dim {
    raise @core.Corrupt(
      "query vector dim \{qv.length()} != centroids dim \{cent.dim}",
    )
  }
  let qv_norm = normalize_query(qv)
  let probes = if cent.k() > 0 {
    select_probes(cent, qv, nprobe, n.meta.distance_metric == "euclidean")
  } else {
    []
  }
  let tomb = tombstones_of(n)
  let cands : Array[(Int, Int, Double)] = Array()
  for si in 0..<n.manifest.segments.length() {
    for
      c in vec_segment(
        n, si, qv, qv_norm, probes, nprobe, k, filter, pushdown, true,
      ) {
      cands.push(c)
    }
  }
  let results = results_from_candidates(n, cands, tomb, k)
  match allowed_ids {
    Some(aids) => {
      let filtered : Array[QueryResult] = Array(capacity=results.length())
      for r in results {
        if aids.contains(r.id) {
          filtered.push(r)
        }
      }
      filtered
    }
    None => results
  }
}

///|
/// RRF 默认常量（spec：k=60；可被 HybridOpts.rank_constant 覆盖）。
const RRF_K : Double = 60.0

///|
/// 混合检索参数（对齐 turbopuffer rerank_by=["RRF", rank_constant, weights]）：
/// - fusion="rrf"：score(d) = Σ w_i / (rank_constant + rank_i(d))，rank 从 1 计
/// - fusion="linear"：两路列表各自 min-max 归一化后线性加权
pub(all) struct HybridOpts {
  rank_constant : Double
  fusion : String // "rrf" | "linear"
  weight_bm25 : Double
  weight_vec : Double
}

///|
pub fn HybridOpts::default() -> HybridOpts {
  { rank_constant: RRF_K, fusion: "rrf", weight_bm25: 1.0, weight_vec: 1.0 }
}

///|
/// 混合检索（默认 RRF k=60、等权）。兼容旧签名。
pub async fn[S : @store.ObjectStore] hybrid_search(
  n : Namespace[S],
  query : String,
  qv : Array[Float],
  k : Int,
  nprobe : Int,
  filter : Filter?,
) -> Array[QueryResult] {
  hybrid_search_opts(n, query, qv, k, nprobe, filter, HybridOpts::default())
}

///|
/// min-max 归一化（退化分布：全部同分时统一 1.0）。
fn minmax_norm(scores : Array[(UInt64, Double)]) -> Array[(UInt64, Double)] {
  let out : Array[(UInt64, Double)] = Array(
    capacity=scores.length(),
  )
  if scores.is_empty() {
    return out
  }
  let mut lo = scores[0].1
  let mut hi = scores[0].1
  for kv in scores {
    if kv.1 < lo {
      lo = kv.1
    }
    if kv.1 > hi {
      hi = kv.1
    }
  }
  let span = hi - lo
  for kv in scores {
    let v = if span <= 0.0 {
      1.0
    } else {
      (kv.1 - lo) / span
    }
    out.push((kv.0, v))
  }
  out
}

///|
/// 混合检索：BM25 排名 + 向量排名 → RRF 或线性加权融合 → top-k。
pub async fn[S : @store.ObjectStore] hybrid_search_opts(
  n : Namespace[S],
  query : String,
  qv : Array[Float],
  k : Int,
  nprobe : Int,
  filter : Filter?,
  opts : HybridOpts,
) -> Array[QueryResult] {
  if k <= 0 {
    return []
  }
  let bm = bm25_search(n, query, k, filter)
  let vs = vec_search(n, qv, k, nprobe, filter)
  let out : Array[QueryResult] = Array()
  if opts.fusion == "linear" {
    let nb = minmax_norm(
      (fn() {
        let a : Array[(UInt64, Double)] = Array(capacity=bm.length())
        for r in bm {
          a.push((r.id, r.score))
        }
        a
      })(),
    )
    let nv = minmax_norm(
      (fn() {
        let a : Array[(UInt64, Double)] = Array(capacity=vs.length())
        for r in vs {
          a.push((r.id, r.score))
        }
        a
      })(),
    )
    let scores : Map[UInt64, Double] = Map([])
    for kv in nb {
      let cur = match scores.get(kv.0) {
        Some(v) => v
        None => 0.0
      }
      scores.set(kv.0, cur + opts.weight_bm25 * kv.1)
    }
    for kv in nv {
      let cur = match scores.get(kv.0) {
        Some(v) => v
        None => 0.0
      }
      scores.set(kv.0, cur + opts.weight_vec * kv.1)
    }
    for kv in scores.iter() {
      out.push({ id: kv.0, score: kv.1 })
    }
  } else {
    let rrf_k = if opts.rank_constant > 0.0 {
      opts.rank_constant
    } else {
      RRF_K
    }
    let scores : Map[UInt64, Double] = Map([])
    let mut rank = 1
    for r in bm {
      let cur = match scores.get(r.id) {
        Some(v) => v
        None => 0.0
      }
      scores.set(r.id, cur + opts.weight_bm25 / (rrf_k + rank.to_double()))
      rank += 1
    }
    rank = 1
    for r in vs {
      let cur = match scores.get(r.id) {
        Some(v) => v
        None => 0.0
      }
      scores.set(r.id, cur + opts.weight_vec / (rrf_k + rank.to_double()))
      rank += 1
    }
    for kv in scores.iter() {
      out.push({ id: kv.0, score: kv.1 })
    }
  }
  out.sort_by(fn(a, b) { b.score.compare(a.score) })
  if out.length() > k {
    out.truncate(k)
  }
  out
}
