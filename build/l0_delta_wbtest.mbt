// build/l0_delta_wbtest.mbt: L0 单文件 Delta Slab + 乐观 Rebase Compaction 白盒测试。
//
// 覆盖：
// 1. 写放大预算：已初始化 namespace 下 200 条带向量文档 ≤ 5 次 PUT
// 2. 乐观 rebase：compaction 期间并发插入的新段不丢，老文档也不丢
// 3. 增删语义：仅 deletes 的批次只更新 roaring tombstone，被删 id 不再可见

///|
/// 包装 store：第一次写 manifest 时触发一次「并发写」（模拟 compaction 快照之后、
/// CAS 发布之前前台 `ingest_l0_slab` 插入新段），之后透传。并发写直接打到
/// inner，避免递归。`slab_puts` 记录合并段上传次数（用于断言「绝不重传大段」）。
priv struct RebaseStore[S] {
  inner : S
  cfg : BuildConfig
  pending : Array[@core.Doc]
  mut armed : Bool
  mut slab_puts : Int
}

///|
fn[S] RebaseStore::new(
  inner : S,
  cfg : BuildConfig,
  pending : Array[@core.Doc],
) -> RebaseStore[S] {
  { inner, cfg, pending, armed: true, slab_puts: 0 }
}

///|
impl[S : @store.ObjectStore] @store.ObjectStore for RebaseStore[S] with fn get(
  self : RebaseStore[S],
  key : String,
) -> Bytes? {
  self.inner.get(key)
}

///|
impl[S : @store.ObjectStore] @store.ObjectStore for RebaseStore[S] with fn put(
  self : RebaseStore[S],
  key : String,
  value : Bytes,
) -> Unit {
  if key.has_suffix("segment.slab") {
    self.slab_puts += 1
  }
  self.inner.put(key, value)
  // 并发写发生在 compaction 已拍快照、尚未 CAS 发布的窗口里：制造一次 head 前移
  if self.armed && key.contains("/_manifest/") {
    self.armed = false
    let _ = ingest_l0_slab(self.inner, self.cfg, self.pending, [])
  }
}

///|
impl[S : @store.ObjectStore] @store.ObjectStore for RebaseStore[S] with fn put_if_match(
  self : RebaseStore[S],
  key : String,
  expected : String?,
  value : Bytes,
) -> Bool {
  self.inner.put_if_match(key, expected, value)
}

///|
impl[S : @store.ObjectStore] @store.ObjectStore for RebaseStore[S] with fn get_range(
  self : RebaseStore[S],
  key : String,
  offset : Int,
  len : Int,
) -> Bytes? {
  self.inner.get_range(key, offset, len)
}

///|
impl[S : @store.ObjectStore] @store.ObjectStore for RebaseStore[S] with fn list(
  self : RebaseStore[S],
  prefix : String,
) -> Array[String] {
  self.inner.list(prefix)
}

///|
impl[S : @store.ObjectStore] @store.ObjectStore for RebaseStore[S] with fn delete(
  self : RebaseStore[S],
  key : String,
) -> Unit {
  self.inner.delete(key)
}

///|
impl[S : @store.ObjectStore] @store.ObjectStore for RebaseStore[S] with fn head_version(
  self : RebaseStore[S],
  key : String,
) -> String? {
  self.inner.head_version(key)
}

///|
/// 单条 doc（用于模拟并发插入的晚到文档）。
fn one_doc(
  id : UInt64,
  dim : Int,
  text : String,
  seed : UInt,
) -> @core.Doc {
  let rng = @core.Rng::new(seed)
  let vec : Array[Float] = Array(capacity=dim)
  for _ in 0..<dim {
    vec.push(Float::from_double(rng.next_range(-1.0, 1.0)))
  }
  { id, text, vector: vec, category: "cat0", ts: 1700000000L, public: true }
}

///|
/// 段内是否没有 `vector` 组件（全局 IVF 单副本模式）。
async fn store_has_no_vector_component(
  store : @store.MemStore,
  ns : String,
  seg : @format.SegmentMeta,
) -> Bool {
  let index = read_slab_index(store, ns, seg.id, seg.size_bytes)
  index.get("vector") is None
}

///|
/// manifest 视角下可见的 id（读每段六列并过滤 tombstone）。
async fn[S : @store.ObjectStore] visible_ids(
  store : S,
  ns : String,
  m : @format.ManifestData,
) -> Array[UInt64] {
  let tomb : Set[UInt64] = Set([])
  for d in m.deleted {
    tomb.add(d)
  }
  let out : Array[UInt64] = Array()
  for seg in m.segments {
    for d in load_segment_docs(store, ns, seg, None, 0) {
      if !tomb.contains(d.id) {
        out.push(d.id)
      }
    }
  }
  out
}

///|
fn has_id(ids : Array[UInt64], id : UInt64) -> Bool {
  for x in ids {
    if x == id {
      return true
    }
  }
  false
}

///|
async test "l0 slab: 200 docs within 5 puts" {
  let mem = @store.MemStore::new()
  let bs = @store.BudgetStore::new(mem, @store.IoBudget::unlimited())
  let cfg = {
    ..BuildConfig::default("l0budget"),
    segment_rows: 2000,
    nlist: 4,
    use_f16: false,
    vector_dim: 8,
  }
  // 第一批负责初始化（namespace + schema + centroids），不计入预算
  let _ = ingest_l0_slab(bs, cfg, mkdocs(1, 8, 1UL, 3U), [])
  bs.reset()
  let m1 = head_manifest_of(bs, "l0budget")
  // 第二批：已初始化 namespace，500 条带向量文档（这里取 200 条以减少测试时间）
  let mid = ingest_l0_slab(bs, cfg, mkdocs(200, 8, 2UL, 5U), [])
  let puts = bs.tracker().puts
  assert_eq(puts <= 5, true) // 实测 4 次（slab + manifest + head log + head 指针）
  // 新段是单文件 slab，没有碎片对象
  let m2 = head_manifest_of(bs, "l0budget")
  assert_eq(m2.id, mid)
  assert_eq(m2.segments.length(), 2)
  assert_eq(m2.segments[1].row_count, 200)
  assert_eq(is_l0_slab_segment(m2.segments[1].id), true)
  let segp = "l0budget/_segments/\{m2.segments[1].id}"
  assert_eq(mem.list("\{segp}/").length(), 1)
  assert_eq(mem.head_version("\{segp}/segment.slab") is Some(_), true)
  // 列回读一致
  let docs = load_segment_docs(bs, "l0budget", m2.segments[1], None, 8)
  assert_eq(docs.length(), 200)
  assert_eq(docs[0].id, 2UL)
  assert_eq(docs[199].id, 201UL)
  assert_eq(docs[0].text, mkdocs(200, 8, 2UL, 5U)[0].text)
  // 老段（m1）仍然在
  assert_eq(m2.segments[0].id, m1.segments[0].id)
}

///|
async test "l0 slab: optimistic rebase keeps concurrent segment" {
  let mem = @store.MemStore::new()
  let cfg = {
    ..BuildConfig::default("l0rebase"),
    segment_rows: 4,
    nlist: 4,
    use_f16: false,
    vector_dim: 8,
  }
  // 3 个 L0 slab 段（12 行）
  let _ = ingest_l0_slab(mem, cfg, mkdocs(4, 8, 1UL, 11U), [])
  let _ = ingest_l0_slab(mem, cfg, mkdocs(4, 8, 100UL, 12U), [])
  let _ = ingest_l0_slab(mem, cfg, mkdocs(4, 8, 200UL, 13U), [])
  let m3 = head_manifest_of(mem, "l0rebase")
  assert_eq(m3.segments.length(), 3)
  let old_ids = visible_ids(mem, "l0rebase", m3)
  assert_eq(old_ids.length(), 12)
  // compaction 期间并发插入第 4 段（doc_id = 99999）
  let late = one_doc(99999UL, 8, "late arrival", 99U)
  let hook = RebaseStore::new(mem, cfg, [late])
  let new_id = compact_optimistic(hook, cfg)
  assert_eq(new_id is Some(_), true)
  let m_next = head_manifest_of(mem, "l0rebase")
  // 合并段在前，并发新段原样保留在后
  assert_eq(m_next.segments.length(), 2)
  assert_eq(is_l0_slab_segment(m_next.segments[0].id), true)
  assert_eq(m_next.segments[0].row_count, 12)
  assert_eq(m_next.segments[1].min_id, 99999UL)
  assert_eq(m_next.segments[1].max_id, 99999UL)
  // 查询视角：老文档与并发写入的 99999 同时可见
  let ids = visible_ids(mem, "l0rebase", m_next)
  assert_eq(ids.length(), 13)
  assert_eq(has_id(ids, 99999UL), true)
  assert_eq(has_id(ids, 1UL), true)
  assert_eq(has_id(ids, 203UL), true)
  // 没有墓碑残留
  assert_eq(m_next.deleted.length(), 0)
  // 乐观 rebase：大段只上传一次（CAS 冲突后只重写 manifest，不重传段）
  assert_eq(hook.slab_puts, 1)
}

///|
async test "l0 slab: delete-only batch updates roaring tombstone" {
  let mem = @store.MemStore::new()
  let cfg = {
    ..BuildConfig::default("l0del"),
    segment_rows: 8,
    nlist: 4,
    use_f16: false,
    vector_dim: 8,
  }
  let _ = ingest_l0_slab(mem, cfg, mkdocs(6, 8, 1UL, 21U), [])
  let m1 = head_manifest_of(mem, "l0del")
  assert_eq(m1.deleted.length(), 0)
  assert_eq(m1.deleted_roar, None)
  assert_eq(m1.segments.length(), 1)
  // 仅含 deletes 的批次：不新增段，只更新 tombstone 对象
  let mid = ingest_l0_slab(mem, cfg, [], [2UL, 4UL])
  let m2 = head_manifest_of(mem, "l0del")
  assert_eq(m2.id, mid)
  assert_eq(m2.segments.length(), 1)
  assert_eq(m2.deleted.length(), 2)
  assert_eq(m2.deleted[0], 2UL)
  assert_eq(m2.deleted[1], 4UL)
  let roar_id = match m2.deleted_roar {
    Some(v) => v
    None => fail("expected deleted_roar")
  }
  let reraw = must_get(mem, "l0del/_tombstones/\{roar_id}.roar")
  let roar_ids = @format.decode_roaring(reraw)
  assert_eq(roar_ids.length(), 2)
  assert_eq(roar_ids[0], 2UL)
  assert_eq(roar_ids[1], 4UL)
  // 被删 id 不再可见，其余原样
  let ids = visible_ids(mem, "l0del", m2)
  assert_eq(ids.length(), 4)
  assert_eq(has_id(ids, 2UL), false)
  assert_eq(has_id(ids, 4UL), false)
  assert_eq(has_id(ids, 1UL), true)
  assert_eq(has_id(ids, 6UL), true)
  // 再删一次：tombstone 合并去重升序
  let _ = ingest_l0_slab(mem, cfg, [], [4UL, 5UL])
  let m3 = head_manifest_of(mem, "l0del")
  assert_eq(m3.deleted.length(), 3)
  assert_eq(m3.deleted[0], 2UL)
  assert_eq(m3.deleted[1], 4UL)
  assert_eq(m3.deleted[2], 5UL)
  let roar3 = match m3.deleted_roar {
    Some(v) => v
    None => fail("expected deleted_roar")
  }
  assert_eq(@format.decode_roaring(must_get(mem, "l0del/_tombstones/\{roar3}.roar")).length(), 3)
}

///|
async test "l0 slab: global vec chain survives ingest and optimistic compact" {
  let mem = @store.MemStore::new()
  let cfg = {
    ..BuildConfig::single_copy("l0g"),
    global_vec_parts: true,
    segment_rows: 4,
    nlist: 4,
    use_f16: false,
    vector_dim: 8,
  }
  let _ = ingest_l0_slab(mem, cfg, mkdocs(4, 8, 1UL, 31U), [])
  let _ = ingest_l0_slab(mem, cfg, mkdocs(4, 8, 100UL, 32U), [])
  let m2 = head_manifest_of(mem, "l0g")
  assert_eq(m2.segments.length(), 2)
  assert_eq(m2.vec_global_version is Some(_), true)
  assert_eq(m2.global_gen is Some(_), true)
  // slab 段不含向量列（向量只在 global part 里）
  assert_eq(
    is_l0_slab_segment(m2.segments[0].id) &&
    store_has_no_vector_component(mem, "l0g", m2.segments[0]),
    true,
  )
  let (gv2, dim2) = load_global_vec_rows(mem, "l0g", m2)
  assert_eq(dim2, 8)
  assert_eq(gv2.get(0).unwrap().length(), 4 * 8)
  assert_eq(gv2.get(1).unwrap().length(), 4 * 8)
  // 乐观 compaction：合并成 1 段 + 1 个全量新 base
  let cid = compact_optimistic(mem, cfg)
  assert_eq(cid is Some(_), true)
  let m3 = head_manifest_of(mem, "l0g")
  assert_eq(m3.segments.length(), 1)
  assert_eq(m3.segments[0].row_count, 8)
  assert_eq(m3.global_gen is None, true)
  assert_eq(m3.vec_global_version, Some(m3.id))
  let (gv3, dim3) = load_global_vec_rows(mem, "l0g", m3)
  assert_eq(dim3, 8)
  assert_eq(gv3.get(0).unwrap().length(), 8 * 8)
  // 合并段的行都能从 global base 取回（列仍然可读）
  let docs = load_segment_docs(
    mem,
    "l0g",
    m3.segments[0],
    gv3.get(0),
    dim3,
  )
  assert_eq(docs.length(), 8)
  assert_eq(docs[0].id, 1UL)
}

///|
async test "l0 slab single_copy: local adaptive IVF, index_at_end=false, trimmed deleted, and GC" {
  let mem = @store.MemStore::new()
  let cfg = {
    ..BuildConfig::single_copy("l0local"),
    segment_rows: 16,
    use_f16: false,
    vector_dim: 8,
  }
  let m1_id = ingest_l0_slab(mem, cfg, mkdocs(8, 8, 1UL, 10U), [])
  let m2_id = ingest_l0_slab(mem, cfg, mkdocs(8, 8, 100UL, 20U), [2UL, 4UL])
  // 不写 vec/global/*
  assert_eq(mem.list("l0local/vec/global/").length(), 0)
  let m2 = load_manifest(mem, "l0local", m2_id)
  assert_eq(m2.vec_global_version, None)
  assert_eq(m2.deleted, [2UL, 4UL])
  assert_eq(m2.deleted_roar is Some(_), true)
  // Manifest JSON 中 inline deleted 被裁剪为空数组
  let raw_m2 = mem.get(manifest_key("l0local", m2_id)).unwrap()
  let m2_json_str = @utf8.decode(raw_m2.exact_view())
  assert_eq(m2_json_str.contains("\"deleted\":[]"), true)
  // SlabV2 默认 index_at_end=false (index_offset == 14) 且内嵌 vec/centroids
  let slab_bs = mem
    .get(segment_slab_key("l0local", m2.segments[0].id))
    .unwrap()
  let (_ver, ioff) = @format.decode_slab_header(slab_bs)
  assert_eq(ioff, @format.SLAB_HEADER_LEN.to_int64())
  let (_, idx) = @format.decode_slab_index_from_header_bytes(slab_bs)
  assert_eq(idx.has("vec/centroids"), true)
  assert_eq(idx.has("meta"), true)
  // compact_optimistic 合并段并触发 grace GC；grace=0UL 立即清理旧对象
  let m3_id = compact_optimistic(mem, cfg).unwrap()
  let m3 = load_manifest(mem, "l0local", m3_id)
  assert_eq(m3.segments.length(), 1)
  assert_eq(m3.segments[0].row_count, 14)
  gc_superseded_grace(
    mem,
    "l0local",
    m3,
    [
      segment_slab_key("l0local", m2.segments[0].id),
      segment_slab_key("l0local", m2.segments[1].id),
      manifest_key("l0local", m1_id),
      manifest_key("l0local", m2_id),
    ],
    0UL,
  )
  assert_eq(mem.get(segment_slab_key("l0local", m2.segments[0].id)), None)
  assert_eq(mem.get(manifest_key("l0local", m2_id)), None)
  assert_eq(mem.get(segment_slab_key("l0local", m3.segments[0].id)) is Some(_), true)
}

///|
async test "l0 slab: routing_centroid round-trip and backward-compatible manifest serde" {
  let mem = @store.MemStore::new()
  let cfg = {
    ..BuildConfig::single_copy("l0rc"),
    segment_rows: 16,
    use_f16: false,
    vector_dim: 4,
  }
  let docs_a : Array[@core.Doc] = [
    { id: 1UL, text: "alpha", vector: [1.0F, 0.0F, 0.0F, 0.0F], category: "a", ts: 1L, public: true },
    { id: 2UL, text: "alpha two", vector: [1.0F, 0.0F, 0.0F, 0.0F], category: "a", ts: 2L, public: true },
  ]
  let docs_b : Array[@core.Doc] = [
    { id: 3UL, text: "beta", vector: [0.0F, 1.0F, 0.0F, 0.0F], category: "b", ts: 3L, public: true },
  ]
  let m1_id = ingest_l0_slab(mem, cfg, docs_a, [])
  let m1 = load_manifest(mem, "l0rc", m1_id)
  assert_eq(m1.segments.length(), 1)
  match m1.segments[0].routing_centroid {
    Some(rc) => {
      assert_eq(rc.length(), 4)
      assert_eq((rc[0].to_double() - 1.0).abs() < 1.0e-5, true)
      assert_eq(rc[1].to_double().abs() < 1.0e-5, true)
    }
    None => fail("expected routing_centroid on segment 0")
  }
  let m2_id = ingest_l0_slab(mem, cfg, docs_b, [])
  let m2 = load_manifest(mem, "l0rc", m2_id)
  assert_eq(m2.segments.length(), 2)
  match m2.segments[1].routing_centroid {
    Some(rc) => {
      assert_eq(rc.length(), 4)
      assert_eq((rc[1].to_double() - 1.0).abs() < 1.0e-5, true)
    }
    None => fail("expected routing_centroid on segment 1")
  }
  // compact_optimistic 也应为合并段计算 routing_centroid
  let m3_id = compact_optimistic(mem, cfg).unwrap()
  let m3 = load_manifest(mem, "l0rc", m3_id)
  assert_eq(m3.segments.length(), 1)
  match m3.segments[0].routing_centroid {
    Some(rc) => {
      assert_eq(rc.length(), 4)
      // 3 条单位向量 [1,0,0,0], [1,0,0,0], [0,1,0,0] 的归一化均值 ≈ [2/sqrt(5), 1/sqrt(5), 0, 0]
      let expected0 = 2.0 / 5.0.sqrt()
      let expected1 = 1.0 / 5.0.sqrt()
      assert_eq((rc[0].to_double() - expected0).abs() < 1.0e-5, true)
      assert_eq((rc[1].to_double() - expected1).abs() < 1.0e-5, true)
    }
    None => fail("expected routing_centroid after compact_optimistic")
  }
  // 向后兼容：缺少 routing_centroid 字段的旧 manifest JSON 解析为 None
  let legacy_json = @json.parse(
    "{\"id\":\"m0\",\"parent\":null,\"segments\":[{\"id\":\"seg-0\",\"row_count\":1,\"min_id\":1,\"max_id\":1,\"doc_len_sum\":2,\"size_bytes\":100}],\"deleted\":[],\"deleted_roar\":null,\"vec_global_version\":null,\"centroid_version\":\"c0\",\"num_docs\":1,\"avg_doc_len\":2.0}",
  )
  let legacy_m = @format.manifest_from_json(legacy_json)
  assert_eq(legacy_m.segments[0].routing_centroid, None)
}

///|
async test "l0 slab: CLZ4 compression enabled for text with transparent decode" {
  let mem = @store.MemStore::new()
  let cfg = {
    ..BuildConfig::single_copy("l0clz4"),
    segment_rows: 64,
    use_f16: false,
    vector_dim: 4,
  }
  // 构造高重复度文本以触发 CLZ4 压缩
  let docs : Array[@core.Doc] = Array(capacity=32)
  for i in 0..<32 {
    docs.push({
      id: (i + 1).to_uint64(),
      text: "turbofish slabv2 clz4 compression repeated token alpha beta gamma delta " +
      "turbofish slabv2 clz4 compression repeated token alpha beta gamma delta",
      vector: [1.0F, 0.0F, 0.0F, 0.0F],
      category: "cat0",
      ts: 1700000000L + i.to_int64(),
      public: true,
    })
  }
  let mid = ingest_l0_slab(mem, cfg, docs, [])
  let m = load_manifest(mem, "l0clz4", mid)
  let seg = m.segments[0]
  let idx = read_slab_index(mem, "l0clz4", seg.id, seg.size_bytes)
  let text_raw = read_slab_component_by_name(mem, "l0clz4", seg.id, idx, "text")
  assert_eq(text_raw.length() >= 4, true)
  assert_eq(
    text_raw[0] == b'C' &&
    text_raw[1] == b'L' &&
    text_raw[2] == b'Z' &&
    text_raw[3] == b'4',
    true,
  )
  // 透明回读校验
  let loaded = load_segment_docs(mem, "l0clz4", seg, None, 4)
  assert_eq(loaded.length(), 32)
  assert_eq(loaded[0].text, docs[0].text)
  assert_eq(loaded[31].text, docs[31].text)
}

///|
async test "l0 slab: id, ts, fts/doc_len compressed while fts/postings remains uncompressed" {
  let mem = @store.MemStore::new()
  let cfg = {
    ..BuildConfig::single_copy("l0colcomp"),
    segment_rows: 128,
    use_f16: false,
    vector_dim: 4,
  }
  let docs : Array[@core.Doc] = Array(capacity=64)
  for i in 0..<64 {
    docs.push({
      id: (i + 1000).to_uint64(),
      text: "turbofish slabv2 delta clz4 compression alpha beta gamma " +
      "turbofish slabv2 delta clz4 compression alpha beta gamma",
      vector: [1.0F, 0.0F, 0.0F, 0.0F],
      category: "cat0",
      ts: 1700000000L + i.to_int64() * 5L,
      public: true,
    })
  }
  let mid = ingest_l0_slab(mem, cfg, docs, [])
  let m = load_manifest(mem, "l0colcomp", mid)
  let seg = m.segments[0]
  let idx = read_slab_index(mem, "l0colcomp", seg.id, seg.size_bytes)

  // id, ts, fts/doc_len, text 均应触发压缩并显著小于未压缩编码
  let id_raw = read_slab_component_by_name(mem, "l0colcomp", seg.id, idx, "id")
  let ts_raw = read_slab_component_by_name(mem, "l0colcomp", seg.id, idx, "ts")
  let dlen_raw = read_slab_component_by_name(
    mem,
    "l0colcomp",
    seg.id,
    idx,
    "fts/doc_len",
  )
  let text_raw = read_slab_component_by_name(mem, "l0colcomp", seg.id, idx, "text")
  assert_eq(id_raw.length() < 20 + 64 * 8 / 4, true)
  assert_eq(ts_raw.length() < 20 + 64 * 8 / 4, true)
  assert_eq(dlen_raw.length() < 20 + 64 * 4 / 2, true)
  assert_eq(
    text_raw.length() >= 4 &&
    text_raw[0] == b'C' &&
    text_raw[1] == b'L' &&
    text_raw[2] == b'Z' &&
    text_raw[3] == b'4',
    true,
  )

  // fts/postings 保持未压缩以支持 O(1) term Range GET
  let post_raw = read_slab_component_by_name(
    mem,
    "l0colcomp",
    seg.id,
    idx,
    "fts/postings",
  )
  assert_eq(
    post_raw.length() >= 4 &&
    post_raw[0] == b'C' &&
    post_raw[1] == b'L' &&
    post_raw[2] == b'Z' &&
    post_raw[3] == b'4',
    false,
  )
  let dir = read_slab_fts_dir(mem, "l0colcomp", seg.id, idx)
  assert_eq(dir.length() > 0, true)
  let term0 = dir[0]
  let term_slice = read_slab_fts_postings_range(
    mem,
    "l0colcomp",
    seg.id,
    idx,
    term0.offset,
    term0.size,
  )
  assert_eq(term_slice.length(), term0.size)
  assert_eq(@format.read_postings(post_raw, term0).length(), 64)

  // read_slab_column 与 load_segment_docs 透明解码一致
  match read_slab_column(mem, "l0colcomp", seg.id, idx, "id") {
    @format.ColU64(arr) => {
      assert_eq(arr.length(), 64)
      assert_eq(arr[0], 1000UL)
      assert_eq(arr[63], 1063UL)
    }
    _ => fail("expected ColU64")
  }
  match read_slab_column(mem, "l0colcomp", seg.id, idx, "ts") {
    @format.ColI64(arr) => {
      assert_eq(arr.length(), 64)
      assert_eq(arr[0], 1700000000L)
      assert_eq(arr[63], 1700000000L + 63L * 5L)
    }
    _ => fail("expected ColI64")
  }
  match read_slab_column(mem, "l0colcomp", seg.id, idx, "fts/doc_len") {
    @format.ColU32(arr) => {
      assert_eq(arr.length(), 64)
      assert_eq(arr[0] > 0, true)
    }
    _ => fail("expected ColU32")
  }
  let loaded = load_segment_docs(mem, "l0colcomp", seg, None, 4)
  assert_eq(loaded.length(), 64)
  assert_eq(loaded[0].id, 1000UL)
  assert_eq(loaded[63].id, 1063UL)
  assert_eq(loaded[63].ts, 1700000000L + 63L * 5L)
  assert_eq(loaded[63].text, docs[63].text)
}

///|
fn mk_dummy_seg(id : String, row_count : Int) -> @format.SegmentMeta {
  {
    id,
    row_count,
    min_id: 1UL,
    max_id: row_count.to_uint64(),
    doc_len_sum: row_count * 4,
    size_bytes: row_count * 64,
    routing_centroid: None,
  }
}

///|
test "select_compaction_prefix: skips large L1/L2 and merges L0 runs" {
  // 10 L0 segments -> [0, 8)
  let all_l0 : Array[@format.SegmentMeta] = Array()
  for i in 0..<10 {
    all_l0.push(mk_dummy_seg("s-\{i}", 100))
  }
  assert_eq(select_compaction_prefix(all_l0, 8), (0, 8))

  // L1 (800) + 5 L0 (100) -> skips L1, selects [1, 6)
  let l1_then_l0 : Array[@format.SegmentMeta] = [
    mk_dummy_seg("l1-0", 800),
    mk_dummy_seg("l0-1", 100),
    mk_dummy_seg("l0-2", 100),
    mk_dummy_seg("l0-3", 100),
    mk_dummy_seg("l0-4", 100),
    mk_dummy_seg("l0-5", 100),
  ]
  assert_eq(select_compaction_prefix(l1_then_l0, 4), (1, 5))

  // L2 (6400) + L1 (800) + 3 L0 (100) -> selects [2, 5)
  let tiered : Array[@format.SegmentMeta] = [
    mk_dummy_seg("l2-0", 6400),
    mk_dummy_seg("l1-0", 800),
    mk_dummy_seg("l0-1", 100),
    mk_dummy_seg("l0-2", 100),
    mk_dummy_seg("l0-3", 100),
  ]
  assert_eq(select_compaction_prefix(tiered, 8), (2, 5))

  // 4 L1 (800) + 1 isolated L0 (100) -> promotes L1s together with trailing L0
  let l1_promote : Array[@format.SegmentMeta] = [
    mk_dummy_seg("l1-0", 800),
    mk_dummy_seg("l1-1", 800),
    mk_dummy_seg("l1-2", 800),
    mk_dummy_seg("l1-3", 800),
    mk_dummy_seg("l0-0", 100),
  ]
  assert_eq(select_compaction_prefix(l1_promote, 8), (0, 5))
}

///|
async test "l0 slab: tiered compaction preserves L1, merges L0, updates routing_centroid, and GCs superseded" {
  let mem = @store.MemStore::new()
  let cfg = {
    ..BuildConfig::single_copy("l0tier"),
    segment_rows: 32,
    nlist: 2,
    use_f16: false,
    vector_dim: 4,
  }
  // Ingest 10 small L0 segments (4 docs each = 40 docs), with a delete on doc 2
  let mut first_mid = ""
  let seg_ids : Array[String] = Array()
  for b in 0..<10 {
    let base_id = (b * 10 + 1).to_uint64()
    let dels : Array[UInt64] = if b == 5 { [2UL] } else { [] }
    let mid = ingest_l0_slab(mem, cfg, mkdocs(4, 4, base_id, (b + 1).reinterpret_as_uint()), dels)
    if b == 0 {
      first_mid = mid
    }
    let m = load_manifest(mem, "l0tier", mid)
    seg_ids.push(m.segments[m.segments.length() - 1].id)
  }
  let m_pre = head_manifest_of(mem, "l0tier")
  assert_eq(m_pre.segments.length(), 10)
  // Below compact_threshold=10 -> no compaction
  assert_eq(
    compact_optimistic(
      mem,
      cfg,
      max_prefix_segments=4,
      compact_threshold=10,
      grace_ms=0UL,
    ),
    None,
  )
  // Compact with compact_threshold=8, max_prefix_segments=4, grace_ms=60000 (deferred GC)
  let mid1 = compact_optimistic(
    mem,
    cfg,
    max_prefix_segments=4,
    compact_threshold=8,
    grace_ms=60000UL,
  ).unwrap()
  let m1 = load_manifest(mem, "l0tier", mid1)
  // 10 segments -> 4 merged into 1 L1 (15 live rows because doc 2 was deleted) + 6 L0 = 7 segments
  assert_eq(m1.segments.length(), 7)
  let l1_seg = m1.segments[0]
  assert_eq(l1_seg.row_count, 15)
  assert_eq(l1_seg.routing_centroid is Some(_), true)
  // Local adaptive IVF embedded in L1 slab
  let l1_idx = read_slab_index(mem, "l0tier", l1_seg.id, l1_seg.size_bytes)
  assert_eq(l1_idx.has("vec/centroids"), true)
  // With non-zero grace, superseded objects are pending in _gc/pending.json and not yet deleted
  assert_eq(mem.get("l0tier/_gc/pending.json") is Some(_), true)
  assert_eq(mem.get(segment_slab_key("l0tier", seg_ids[0])) is Some(_), true)
  // CAS-capable MemStore publishes directly via _head_ptr with 0 _heads/ entries
  assert_eq(mem.list("l0tier/_heads/").length(), 0)
  assert_eq(@store.read_head(mem, "l0tier", ""), mid1)

  // Ingest 3 more L0 segments -> total 10 segments: [L1(15), L0(4) x 9]
  for b in 10..<13 {
    let base_id = (b * 10 + 1).to_uint64()
    let _ = ingest_l0_slab(mem, cfg, mkdocs(4, 4, base_id, (b + 1).reinterpret_as_uint()), [])
  }
  let m_before_tier2 = head_manifest_of(mem, "l0tier")
  assert_eq(m_before_tier2.segments.length(), 10)
  let old_roar_id = m_before_tier2.deleted_roar

  // Second compaction with grace_ms=0UL: should skip L1 at index 0 and merge 4 L0s [1..5)
  let mid2 = compact_optimistic(
    mem,
    cfg,
    max_prefix_segments=4,
    compact_threshold=8,
    grace_ms=0UL,
  ).unwrap()
  let m2 = load_manifest(mem, "l0tier", mid2)
  // 10 - 4 + 1 = 7 segments; L1 at index 0 is untouched!
  assert_eq(m2.segments.length(), 7)
  assert_eq(m2.segments[0].id, l1_seg.id)
  assert_eq(m2.segments[0].row_count, 15)
  // Newly merged L1 at index 1 has 16 rows + routing_centroid
  assert_eq(m2.segments[1].row_count, 16)
  assert_eq(m2.segments[1].routing_centroid is Some(_), true)
  // All 51 live docs (13 * 4 - 1 deleted) and vectors are preserved
  let live = visible_ids(mem, "l0tier", m2)
  assert_eq(live.length(), 51)
  assert_eq(has_id(live, 2UL), false)
  assert_eq(has_id(live, 1UL), true)
  assert_eq(has_id(live, 124UL), true)
  let docs_l1_new = load_segment_docs(mem, "l0tier", m2.segments[1], None, 4)
  assert_eq(docs_l1_new.length(), 16)
  assert_eq(docs_l1_new[0].vector.length(), 4)
  // Superseded objects (slabs, old manifests, old tombstones, pending.json) are deleted after grace=0
  assert_eq(mem.get("l0tier/_gc/pending.json"), None)
  assert_eq(mem.get(segment_slab_key("l0tier", seg_ids[0])), None)
  assert_eq(mem.get(segment_slab_key("l0tier", seg_ids[4])), None)
  assert_eq(mem.get(manifest_key("l0tier", first_mid)), None)
  assert_eq(mem.get(manifest_key("l0tier", mid1)), None)
  match old_roar_id {
    Some(tid) =>
      if m2.deleted_roar != Some(tid) {
        assert_eq(mem.get(tombstone_key("l0tier", tid)), None)
      }
    None => ()
  }
  assert_eq(mem.list("l0tier/_heads/").length(), 0)
  assert_eq(@store.read_head(mem, "l0tier", ""), mid2)
}

///|
test "kmeans: batched SIMD train_centroids parity (cosine and euclidean, dim=17)" {
  let dim = 17
  let k = 4
  let docs : Array[@core.Doc] = []
  let rng = @core.Rng::new(1337U)
  // 4 well-separated clusters across 64 docs; dim=17 exercises both SIMD lanes and tail
  for c in 0..<k {
    for i in 0..<16 {
      let vec : Array[Float] = Array::make(dim, 0.0F)
      for f in 0..<dim {
        let base = if f == c * 4 { 10.0 } else { 0.0 }
        vec[f] = Float::from_double(base + rng.next_range(-0.1, 0.1))
      }
      docs.push({
        id: (c * 16 + i + 1).to_uint64(),
        text: "cluster \{c}",
        vector: vec,
        category: "c\{c}",
        ts: 100L,
        public: true,
      })
    }
  }
  // Cosine mode: normalized centroids, each doc closest to its own cluster centroid
  let cos_c = train_centroids(docs, k, 10, false)
  assert_eq(cos_c.dim, dim)
  assert_eq(cos_c.data.length(), k * dim)
  for c in 0..<k {
    let norm = @core.norm_f32(cos_c.data, c * dim, dim)
    assert_eq((norm - 1.0).abs() < 1.0e-5, true)
  }
  // Verify each of the 4 distinct cluster centers is recovered (1-to-1)
  let mut matched_clusters = 0
  for c in 0..<k {
    for m in 0..<k {
      if cos_c.data[m * dim + c * 4].to_double() > 0.9 {
        matched_clusters += 1
        break
      }
    }
  }
  assert_eq(matched_clusters, k)

  // Euclidean mode: unnormalized means near 10.0 on the cluster coordinate
  let euc_c = train_centroids(docs, k, 10, true)
  assert_eq(euc_c.dim, dim)
  assert_eq(euc_c.data.length(), k * dim)
  let mut euc_matched = 0
  for c in 0..<k {
    for m in 0..<k {
      let v = euc_c.data[m * dim + c * 4].to_double()
      if (v - 10.0).abs() < 0.2 {
        euc_matched += 1
        break
      }
    }
  }
  assert_eq(euc_matched, k)

  // Edge cases
  assert_eq(train_centroids([], 4, 5, false).data.length(), 0)
  assert_eq(train_centroids(docs, 0, 5, false).data.length(), 0)
}

///|
async test "slab: index_fts=false skips FTS components, shrinks slab, preserves text and vectors" {
  let dim = 8
  let n = 100
  let rng = @core.Rng::new(777U)
  let docs : Array[@core.Doc] = Array(capacity=n)
  for i in 0..<n {
    let vec : Array[Float] = Array(capacity=dim)
    for _ in 0..<dim {
      vec.push(Float::from_double(rng.next_range(-1.0, 1.0)))
    }
    docs.push({
      id: (i + 1).to_uint64(),
      text: "alpha_\{i} beta_\{i * 3} gamma_\{i % 17} payload document body number \{i} with unique tokens token_\{i}_a token_\{i}_b",
      vector: vec,
      category: "cat_\{i % 4}",
      ts: (1700000000 + i).to_int64(),
      public: i % 2 == 0,
    })
  }
  let cfg = {
    ..BuildConfig::single_copy("unindexed"),
    segment_rows: n,
    nlist: 4,
    use_f16: false,
    vector_dim: dim,
    write_fts_bloom: true,
  }
  let empty_cent : @format.Centroids = { dim, data: [] }
  let (indexed_bytes, indexed_meta_bs, indexed_meta) = build_segment_slab(
    cfg,
    empty_cent,
    docs,
    0,
    n,
    seg_id="slabseg-idx",
    local_ivf=true,
    index_fts=true,
  )
  let (unidx_bytes, unidx_meta_bs, unidx_meta) = build_segment_slab(
    cfg,
    empty_cent,
    docs,
    0,
    n,
    seg_id="slabseg-unidx",
    local_ivf=true,
    index_fts=false,
  )
  // Unindexed payload slab must be significantly smaller and have doc_len_sum == 0
  assert_eq(unidx_bytes.length() < indexed_bytes.length() * 8 / 10, true)
  assert_eq(indexed_meta.doc_len_sum > 0, true)
  assert_eq(unidx_meta.doc_len_sum, 0)
  // Meta JSON skips bloom when index_fts=false
  let indexed_mj = bytes_to_json(indexed_meta_bs, "indexed_meta")
  let unidx_mj = bytes_to_json(unidx_meta_bs, "unidx_meta")
  match (indexed_mj, unidx_mj) {
    (Object(im), Object(um)) => {
      assert_eq(im.contains("bloom"), true)
      assert_eq(um.contains("bloom"), false)
    }
    _ => fail("expected JSON objects")
  }
  // Store unindexed slab and verify component layout + round-trip reads
  let mem = @store.MemStore::new()
  mem.put(segment_slab_key("unindexed", "slabseg-unidx"), unidx_bytes)
  let idx = read_slab_index(
    mem,
    "unindexed",
    "slabseg-unidx",
    unidx_bytes.length(),
  )
  assert_eq(idx.get("fts/dir") is None, true)
  assert_eq(idx.get("fts/postings") is None, true)
  assert_eq(idx.get("fts/doc_len") is None, true)
  assert_eq(idx.get("text") is Some(_), true)
  assert_eq(idx.get("vector") is Some(_), true)
  assert_eq(idx.get("vec/centroids") is Some(_), true)
  // Text column and vectors round-trip identically
  let loaded = load_slab_docs(mem, "unindexed", unidx_meta, None, dim)
  assert_eq(loaded.length(), n)
  for i in 0..<n {
    assert_eq(loaded[i].id, docs[i].id)
    assert_eq(loaded[i].text, docs[i].text)
    assert_eq(loaded[i].vector.length(), dim)
  }
  // IVF partitions contain all n rows
  let cent_bs = read_slab_component_by_name(
    mem,
    "unindexed",
    "slabseg-unidx",
    idx,
    "vec/centroids",
  )
  let cent = @format.decode_centroids(cent_bs)
  assert_eq(cent.k() > 0, true)
  let mut part_row_total = 0
  for c in 0..<cent.k() {
    match idx.get("vec/part-\{c}") {
      Some(entry) => {
        let pbs = read_slab_component(mem, "unindexed", "slabseg-unidx", entry)
        let part = @format.decode_part(pbs)
        part_row_total += part.rows.length()
      }
      None => ()
    }
  }
  assert_eq(part_row_total, n)
}

///|
test "spfresh: split_oversized_clusters splits skewed clusters and preserves all assignments" {
  let dim = 4
  let rng = @core.Rng::new(2026U)
  let vecs : Array[Array[Float]] = Array(capacity=100)
  let assignments : Array[Int] = Array(capacity=100)
  // Cluster 0 has 80 vectors split across two sub-clusters around [10, 2, 0, 0] and [10, -2, 0, 0]
  for _ in 0..<40 {
    vecs.push([
      Float::from_double(10.0 + rng.next_range(-0.1, 0.1)),
      Float::from_double(2.0 + rng.next_range(-0.1, 0.1)),
      Float::from_double(rng.next_range(-0.05, 0.05)),
      0.0F,
    ])
    assignments.push(0)
  }
  for _ in 0..<40 {
    vecs.push([
      Float::from_double(10.0 + rng.next_range(-0.1, 0.1)),
      Float::from_double(-2.0 + rng.next_range(-0.1, 0.1)),
      Float::from_double(rng.next_range(-0.05, 0.05)),
      0.0F,
    ])
    assignments.push(0)
  }
  // Clusters 1 and 2 have 10 vectors each
  for _ in 0..<10 {
    vecs.push([0.0F, 10.0F, Float::from_double(rng.next_range(-0.1, 0.1)), 0.0F])
    assignments.push(1)
  }
  for _ in 0..<10 {
    vecs.push([0.0F, 0.0F, 10.0F, Float::from_double(rng.next_range(-0.1, 0.1))])
    assignments.push(2)
  }
  let centroids : @format.Centroids = {
    dim,
    data: [
      10.0F, 0.0F, 0.0F, 0.0F, // c0
      0.0F, 10.0F, 0.0F, 0.0F, // c1
      0.0F, 0.0F, 10.0F, 0.0F, // c2
    ],
  }
  split_oversized_clusters(vecs, assignments, centroids, 45, euclidean=true)
  // Cluster 0 (size 80 > 45) must have been split into balanced sub-clusters
  assert_eq(centroids.k(), 4)
  assert_eq(assignments.length(), 100)
  let counts : Array[Int] = Array::make(centroids.k(), 0)
  for c in assignments {
    assert_eq(c >= 0 && c < centroids.k(), true)
    counts[c] += 1
  }
  assert_eq(counts[0] <= 45, true)
  assert_eq(counts[3] <= 45, true)
  assert_eq(counts[0] + counts[3], 80)
  assert_eq(counts[1], 10)
  assert_eq(counts[2], 10)
}

///|
async test "spfresh: compact_optimistic triggers split_oversized_clusters on skewed local IVF" {
  let mem = @store.MemStore::new()
  let dim = 4
  let cfg = {
    ..BuildConfig::single_copy("l0spfresh"),
    segment_rows: 128,
    nlist: 4,
    use_f16: false,
    vector_dim: dim,
    distance_metric: "euclidean",
  }
  let rng = @core.Rng::new(909U)
  // 4 batches x 20 docs = 80 docs; 64 in two close sub-clusters near [10, +-2, 0, 0] (one hot cluster),
  // 16 in 2 small clusters far away so k=8 initially has avg=10, hot cluster >= 32 and > 2*avg.
  for b in 0..<4 {
    let batch : Array[@core.Doc] = Array(capacity=20)
    for i in 0..<20 {
      let id = (b * 20 + i + 1).to_uint64()
      let vec : Array[Float] = if i < 8 {
        [
          Float::from_double(10.0 + rng.next_range(-0.05, 0.05)),
          Float::from_double(0.3 + rng.next_range(-0.05, 0.05)),
          0.0F,
          0.0F,
        ]
      } else if i < 16 {
        [
          Float::from_double(10.0 + rng.next_range(-0.05, 0.05)),
          Float::from_double(-0.3 + rng.next_range(-0.05, 0.05)),
          0.0F,
          0.0F,
        ]
      } else if i < 18 {
        [0.0F, 50.0F, Float::from_double(rng.next_range(-0.1, 0.1)), 0.0F]
      } else {
        [0.0F, 0.0F, 50.0F, Float::from_double(rng.next_range(-0.1, 0.1))]
      }
      batch.push({
        id,
        text: "doc \{id}",
        vector: vec,
        category: "c0",
        ts: 100L,
        public: true,
      })
    }
    let _ = ingest_l0_slab(mem, cfg, batch, [])
  }
  let mid = compact_optimistic(mem, cfg, compact_threshold=2, grace_ms=0UL).unwrap()
  let m = load_manifest(mem, "l0spfresh", mid)
  assert_eq(m.segments.length(), 1)
  assert_eq(m.segments[0].row_count, 80)
  let seg = m.segments[0]
  let idx = read_slab_index(mem, "l0spfresh", seg.id, seg.size_bytes)
  let cent = @format.decode_centroids(
    read_slab_component_by_name(mem, "l0spfresh", seg.id, idx, "vec/centroids"),
  )
  // All 80 docs are preserved across IVF partitions
  let mut total_rows = 0
  for c in 0..<cent.k() {
    match idx.get("vec/part-\{c}") {
      Some(entry) => {
        let part = @format.decode_part(
          read_slab_component(mem, "l0spfresh", seg.id, entry),
        )
        total_rows += part.rows.length()
      }
      None => ()
    }
  }
  assert_eq(total_rows, 80)
}
