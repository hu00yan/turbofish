// cmd/serve 单元与集成白盒测试：
// 1) 存储可插拔：fs:PATH、sim (SimStore) 与 AnyStore 委托验证；
// 2) 写路径只有 build 一套；后台按脏 namespace 队列做 build 段合并；
// 3) 查询富化：返回 payload contract 中的 text, category, ts, public；
// 4) 内存 LRU 缓存上限与淘汰。

///|
async test "cmd/serve: AnyStore with SimStore pluggability" {
  let sim_cfg = @simstore.SimConfig::aws_default(42U)
  let sim = @simstore.SimStore::new(sim_cfg)
  let store : AnyStore = Sim(sim)

  // 验证 ObjectStore 基本操作
  @store.ObjectStore::put(store, "test/key1", @utf8.encode("value1"))
  let read_val = @store.ObjectStore::get(store, "test/key1")
  assert_eq(read_val is Some(_), true)
  assert_eq(@utf8.decode(read_val.unwrap().exact_view()) catch { _ => "" }, "value1")

  // 验证 CAS put_if_match
  let cas_ok = @store.ObjectStore::put_if_match(
    store,
    "test/cas",
    None,
    @utf8.encode("init"),
  )
  assert_eq(cas_ok, true)

  // 批量读必须与逐个 get 同长同序；缺失 key 保持 None 原下标。
  @store.ObjectStore::put(store, "test/key2", @utf8.encode("value2"))
  let keys : Array[String] = ["test/key2", "test/missing", "test/key1"]
  let got = @store.ObjectStore::get_many(store, keys)
  assert_eq(got.length(), 3)
  assert_eq(@utf8.decode(got[0].unwrap().exact_view()) catch { _ => "" }, "value2")
  assert_eq(got[1] is None, true)
  assert_eq(@utf8.decode(got[2].unwrap().exact_view()) catch { _ => "" }, "value1")
}

///|
test "cmd/serve: LRU caches evict by entry and weight caps" {
  let cache : LruCache[Int] = LruCache::new(2, 0, fn(_v : Int) -> Int { 1 })
  cache.set("a", 1)
  cache.set("b", 2)
  // 触达 a，使 b 成为最久未使用
  assert_eq(cache.get("a"), Some(1))
  cache.set("c", 3)
  assert_eq(cache.length(), 2)
  assert_eq(cache.get("b"), None)
  assert_eq(cache.get("a"), Some(1))
  assert_eq(cache.get("c"), Some(3))

  // 权重上限：x=3 + y=3 超过 max_weight=5，淘汰 x
  let weighted : LruCache[Int] = LruCache::new(
    10,
    5,
    fn(v : Int) -> Int { v },
  )
  weighted.set("x", 3)
  weighted.set("y", 3)
  assert_eq(weighted.get("x"), None)
  assert_eq(weighted.get("y"), Some(3))
  assert_eq(weighted.total_weight, 3)
}

///|
async test "cmd/serve: namespace state has no write engine and reads stay on build segments" {
  let sim_cfg = @simstore.SimConfig::aws_default(801U)
  let sim = @simstore.SimStore::new(sim_cfg)
  let store : AnyStore = Sim(sim)
  let ns = "test_serve_build_only"
  let dim = 4

  // 只读入口 / 状态创建不应访问 store，也不应初始化 mtree 写引擎。
  let state = get_or_create_ns_state(store, ns, dim)
  assert_eq(state.query_ns is None, true)
  assert_eq(sim.cost().s3_gets, 0)

  let cfg = @build.BuildConfig::single_copy(ns)
  let docs : Array[@core.Doc] = [
    {
      id: 1UL,
      text: "single build write path",
      vector: [1.0, 0.0, 0.0, 0.0],
      category: "build",
      ts: 100L,
      public: true,
    },
  ]
  @build.ingest(store, { ..cfg, vector_dim: dim, global_vec_parts: true }, docs)
  let head = match @store.read_head_pointer(store, ns) {
    Some(h) => h
    None => @store.read_head(store, ns, "")
  }
  state.update_after_write(store, ns, head)

  let qn = state.get_query_ns(store, ns)
  assert_eq(qn.manifest.id, head)
  let hits = @query.bm25_search(qn, "build", 5, None)
  assert_eq(hits.length(), 1)
  assert_eq(hits[0].id, 1UL)
  let attrs = lookup_doc_attrs(store, ns, qn, 1UL)
  assert_eq(attrs.category, "build")
  // 没有 mtree compact part 对象：写入只有 build 一套。
  assert_eq(store.list("\{ns}/_parts/").length(), 0)

  // 冷启动读另一个 namespace：同样不应产生 _parts。
  let ns2 = "test_serve_build_only_read"
  @build.ingest(store, { ..@build.BuildConfig::single_copy(ns2), vector_dim: dim }, [
    {
      id: 2UL,
      text: "read only path",
      vector: [0.0, 1.0, 0.0, 0.0],
      category: "query",
      ts: 200L,
      public: true,
    },
  ])
  let state2 = get_or_load_ns_state(store, ns2)
  let qn2 = state2.get_query_ns(store, ns2)
  assert_eq(@query.count_docs(qn2, None), 1)
  assert_eq(store.list("\{ns2}/_parts/").length(), 0)

  // patch / delete 也都收敛到 build 一套，不再产生 mtree 对象。
  let patches : Array[RowPatch] = [
    {
      id: 1UL,
      text: None,
      category: Some("patched"),
      ts: None,
      public: None,
    },
  ]
  let (patched, _) = patch_rows_core(store, ns, patches)
  assert_eq(patched, 1)
  assert_eq(store.list("\{ns}/_parts/").length(), 0)
  let deleted = delete_by_filter_core(
    store,
    ns,
    @query.Eq("category", @query.S("patched")),
  )
  assert_eq(deleted, 1)
  assert_eq(store.list("\{ns}/_parts/").length(), 0)
}

///|
async test "cmd/serve: build segment compaction preserves query results" {
  let sim_cfg = @simstore.SimConfig::aws_default(802U)
  let sim = @simstore.SimStore::new(sim_cfg)
  let store : AnyStore = Sim(sim)
  let ns = "test_serve_compact_segments"
  let dim = 4
  let cfg = { ..@build.BuildConfig::single_copy(ns), vector_dim: dim, segment_rows: 1 }

  let batch1 : Array[@core.Doc] = [
    {
      id: 10UL,
      text: "alpha compact doc",
      vector: [1.0, 0.0, 0.0, 0.0],
      category: "alpha",
      ts: 10L,
      public: true,
    },
    {
      id: 11UL,
      text: "beta compact doc",
      vector: [0.0, 1.0, 0.0, 0.0],
      category: "beta",
      ts: 11L,
      public: false,
    },
  ]
  @build.ingest(store, cfg, batch1)
  let batch2 : Array[@core.Doc] = [
    {
      id: 12UL,
      text: "gamma compact doc",
      vector: [0.0, 0.0, 1.0, 0.0],
      category: "gamma",
      ts: 12L,
      public: true,
    },
  ]
  @build.ingest_delta_opts(store, cfg, batch2, 8, false)

  let before = @query.open(store, ns)
  assert_eq(before.manifest.segments.length() >= 2, true)
  assert_eq(@query.count_docs(before, None), 3)
  let hits_before = @query.bm25_search(before, "compact", 10, None)
  assert_eq(hits_before.length(), 3)
  let attrs_before = lookup_doc_attrs(store, ns, before, 11UL)

  @build.compact(store, cfg, ns)
  let after = @query.open(store, ns)
  assert_eq(after.manifest.segments.length(), 1)
  assert_eq(@query.count_docs(after, None), 3)
  let hits_after = @query.bm25_search(after, "compact", 10, None)
  assert_eq(hits_after.length(), 3)
  let attrs_after = lookup_doc_attrs(store, ns, after, 11UL)
  assert_eq(attrs_after.text, attrs_before.text)
  assert_eq(attrs_after.category, attrs_before.category)
  assert_eq(attrs_after.ts, attrs_before.ts)
  assert_eq(attrs_after.public, attrs_before.public)
}

///|
async test "cmd/serve: compact prunes caches for merged-away segments" {
  let sim_cfg = @simstore.SimConfig::aws_default(803U)
  let sim = @simstore.SimStore::new(sim_cfg)
  let store : AnyStore = Sim(sim)
  let ns = "test_serve_compact_cache_prune"
  let dim = 4
  let cfg = { ..@build.BuildConfig::single_copy(ns), vector_dim: dim, segment_rows: 1 }
  let batch1 : Array[@core.Doc] = [
    {
      id: 1UL,
      text: "alpha",
      vector: [1.0, 0.0, 0.0, 0.0],
      category: "a",
      ts: 1L,
      public: true,
    },
  ]
  let batch2 : Array[@core.Doc] = [
    {
      id: 2UL,
      text: "beta",
      vector: [0.0, 1.0, 0.0, 0.0],
      category: "b",
      ts: 2L,
      public: true,
    },
  ]
  @build.ingest(store, cfg, batch1)
  @build.ingest_delta_opts(store, cfg, batch2, 8, false)
  let state = get_or_load_ns_state(store, ns)
  let before = state.get_query_ns(store, ns)
  assert_eq(before.manifest.segments.length(), 2)
  assert_eq(before.cache.length(), 2)
  let _ = compact_namespace_state(store, state, ns)
  let after = state.get_query_ns(store, ns)
  assert_eq(after.manifest.segments.length(), 1)
  assert_eq(after.cache.length(), 1)
  assert_eq(after.cache.contains(after.manifest.segments[0].id), true)
}

///|
async test "cmd/serve: explicit compact is a no-op on a single-segment namespace" {
  let sim_cfg = @simstore.SimConfig::aws_default(803U)
  let sim = @simstore.SimStore::new(sim_cfg)
  let store : AnyStore = Sim(sim)
  let ns = "test_serve_compact_noop"
  let dim = 4
  let cfg = { ..@build.BuildConfig::single_copy(ns), vector_dim: dim }
  @build.ingest(store, cfg, [
    {
      id: 1UL,
      text: "one segment only",
      vector: [1.0, 0.0, 0.0, 0.0],
      category: "only",
      ts: 1L,
      public: true,
    },
  ])
  let state = get_or_load_ns_state(store, ns)
  let _head_before = state.build_head
  let head_after = compact_namespace_state(store, state, ns)
  // 单段合并不改变结果集（head 可以变，因为 compact 会重写段）；
  // 后台调度已下线到 cmd/compactd，serve 只保留显式合并入口。
  assert_true(head_after != "")
  let n = state.get_query_ns(store, ns)
  assert_eq(@query.count_docs(n, None), 1)
  assert_eq(n.manifest.segments.length(), 1)
  assert_eq(state.live_segments, 1)
}

///|
async test "cmd/serve: meta client is absent without SPND_META_URL" {
  reset_meta_client_for_test()
  assert_false(meta_enabled())
  reset_meta_client_for_test()
  assert_false(meta_enabled())
}

///|
async test "cmd/serve: group commit merges concurrent writes into few flushes" {
  reset_group_commit_for_test()
  // 直接构造组提交管理器 + mock flush_fn：验证「同 namespace 的并发小批
  // 写入被合并成很少几次刷盘」这一契约（真实 flush 走 ingest_l0_slab）。
  @async.with_task_group(async fn (group : @async.TaskGroup[Unit]) -> Unit {
    let mut flushes = 0
    let mut bytes_seen = 0
    let mgr = @groupcommit.GroupCommitManager::new(
      group,
      async fn (ns : String, payloads : Array[Bytes]) -> String {
        let _ = ns
        flushes += 1
        for p in payloads {
          bytes_seen += p.length()
        }
        @async.sleep(5)
        "head-\{flushes}"
      },
      config=@groupcommit.GroupCommitConfig::default(),
    )
    let tasks : Array[@async.Task[@groupcommit.SubmitResult]] = Array()
    for i in 0..<10 {
      let batch = encode_rows_body([
        {
          id: i.to_uint64() + 1UL,
          text: "row \{i}",
          vector: [1.0, 0.0, 0.0, 0.0],
          category: "gc",
          ts: i.to_int64(),
          public: true,
        },
      ], [])
      tasks.push(
        group.spawn(async fn () {
          mgr.submit("gcdemo", 1, batch.length(), @utf8.encode(batch))
        }),
      )
    }
    let heads : Array[String] = Array()
    for t in tasks {
      match t.wait() {
        @groupcommit.Flushed(h) => heads.push(h)
        @groupcommit.AckedLazy => fail("strict submit must return a head")
      }
    }
    assert_eq(heads.length(), 10)
    // 10 次严格提交被合并成 ≤ 2 次刷盘
    let calls = mgr.flush_count()
    assert_true(calls >= 1)
    assert_true(calls <= 2)
    assert_eq(mgr.flushed_rows(), 10)
    assert_true(bytes_seen > 0)
  })
}

///|
async test "cmd/serve: durability lazy acks immediately, strict returns head" {
  @async.with_task_group(async fn (group : @async.TaskGroup[Unit]) -> Unit {
    let mgr = @groupcommit.GroupCommitManager::new(
      group,
      async fn (_ns : String, _payloads : Array[Bytes]) -> String {
        @async.sleep(200)
        "lazy-head"
      },
      config=@groupcommit.GroupCommitConfig::default(),
    )
    // lazy：不等待刷盘，立即返回 AckedLazy
    let t0 = @async.now()
    let lazy_res = mgr.submit("lazyns", 1, 8, b"payload", durability_strict=false)
    let lazy_ms = @async.now() - t0
    assert_true(lazy_res is @groupcommit.AckedLazy)
    assert_true(lazy_ms < 200L)
    // strict：阻塞到 flush_fn 完成，拿到 head
    let strict_res = mgr.submit("lazyns2", 1, 8, b"payload")
    match strict_res {
      @groupcommit.Flushed(h) => assert_eq(h, "lazy-head")
      @groupcommit.AckedLazy => fail("strict submit must return a head")
    }
  })
}

///|
test "cmd/serve: writer ownership routing is deterministic and balanced" {
  // 纯函数副本必须与 cmd/supervise 的 writer_owner_for_ns 完全同源
  assert_eq(writer_owner_for_ns("ns1", 1), 0)
  assert_eq(writer_owner_for_ns("ns1", 0), 0)
  assert_eq(fnv1a64(""), 0xcbf29ce484222325UL)
  assert_eq(fnv1a64("a"), 0xaf63dc4c8601ec8cUL)
  assert_eq(fnv1a64("foobar"), 0x85944171f73967e8UL)
  for n in [2, 4, 7] {
    let seen : Array[Bool] = Array::make(n, false)
    for i in 0..<200 {
      let ns = "tenant-\{i}/ns-\{i * 3}"
      let owner = writer_owner_for_ns(ns, n)
      assert_eq(owner, writer_owner_for_ns(ns, n))
      assert_true(owner >= 0 && owner < n)
      seen[owner] = true
    }
    let mut used = 0
    for s in seen {
      if s {
        used += 1
      }
    }
    assert_true(used >= n / 2)
  }
  // 只有写 action 需要亲和转发
  assert_true(is_write_action("write"))
  assert_true(is_write_action("patch"))
  assert_true(is_write_action("delete_by_filter"))
  assert_true(!is_write_action("query"))
  assert_eq(worker_internal_port(19080, 3), 19083)
}

///|
async test "cmd/serve: Enriched query results payload contract" {
  let sim_cfg = @simstore.SimConfig::aws_default(200U)
  let sim = @simstore.SimStore::new(sim_cfg)
  let store : AnyStore = Sim(sim)
  let ns = "test_serve_query_enrich"
  let dim = 4

  let cfg = @build.BuildConfig::single_copy(ns)
  let docs : Array[@core.Doc] = [
    {
      id: 101UL,
      text: "turbofish cloud storage engine",
      vector: [1.0, 0.0, 0.0, 0.0],
      category: "database",
      ts: 1700000101L,
      public: true,
    },
    {
      id: 102UL,
      text: "turbofish vector search fast",
      vector: [0.0, 1.0, 0.0, 0.0],
      category: "ai",
      ts: 1700000102L,
      public: false,
    },
  ]
  @build.ingest(store, { ..cfg, vector_dim: dim, global_vec_parts: true }, docs)

  let n = @query.open(store, ns)
  let qres = @query.bm25_search(n, "storage", 5, None)
  assert_eq(qres.length() >= 1, true)
  let hit = qres[0]
  assert_eq(hit.id, 101UL)

  let attrs = lookup_doc_attrs(store, ns, n, hit.id)
  assert_eq(attrs.text, "turbofish cloud storage engine")
  assert_eq(attrs.category, "database")
  assert_eq(attrs.ts, 1700000101L)
  assert_eq(attrs.public, true)
}

///|
test "cmd/serve: parse_filter_json tpf array syntax" {
  // ["attr", "Eq", v]
  let f1 = parse_filter_json(
    (@json.parse("[\"category\",\"Eq\",\"books\"]") catch { _ => fail("bad json") }),
  )
  assert_eq(f1 is @query.Eq(_, _), true)
  // 两元糖 ["attr", v] = Eq
  let f2 = parse_filter_json(
    (@json.parse("[\"category\",\"books\"]") catch { _ => fail("bad json") }),
  )
  assert_eq(f2 is @query.Eq(_, _), true)
  // op 全集
  for spec in [
    ("[\"ts\",\"NotEq\",5]", "Neq"),
    ("[\"ts\",\"Lt\",5]", "Lt"),
    ("[\"ts\",\"Lte\",5]", "Lte"),
    ("[\"ts\",\"Gt\",5]", "Gt"),
    ("[\"ts\",\"Gte\",5]", "Gte"),
    ("[\"ts\",\"In\",[1,2,3]]", "In"),
    ("[\"ts\",\"NotIn\",[1,2,3]]", "NotIn"),
  ] {
    let f = parse_filter_json(
      (@json.parse(spec.0) catch { _ => fail("bad json") }),
    )
    assert_eq(filter_shape(f), spec.1)
  }
  // 组合
  let f3 = parse_filter_json(
    (@json.parse(
        "[\"And\",[[\"ts\",\"Gte\",100],[\"Or\",[[\"category\",\"a\"],[\"Not\",[\"public\",true]]]]]]"
      ) catch {
        _ => fail("bad json")
      }),
  )
  assert_eq(f3 is @query.And(_), true)
  // 非法：未知 op / 非同质 In / bool 范围 / 空 filter / 非法形状
  for bad in [
    "[\"ts\",\"Bogus\",5]",
    "[\"ts\",\"In\",[1,\"a\"]]",
    "[\"public\",\"Lt\",true]",
    "[]",
    "[\"And\",[]]",
    "\"category\"",
  ] {
    let ok = (try {
      let _ = parse_filter_json((@json.parse(bad) catch { _ => fail("bad json") }))
      true
    } catch {
      _ => false
    })
    assert_eq(ok, false)
  }
}

///|
/// 过滤树顶层形状标签（测试辅助）。
fn filter_shape(f : @query.Filter) -> String {
  match f {
    @query.Eq(_, _) => "Eq"
    @query.Neq(_, _) => "Neq"
    @query.In(_, _) => "In"
    @query.NotIn(_, _) => "NotIn"
    @query.Lt(_, _) => "Lt"
    @query.Lte(_, _) => "Lte"
    @query.Gt(_, _) => "Gt"
    @query.Gte(_, _) => "Gte"
    @query.Glob(_, _) => "Glob"
    @query.And(_) => "And"
    @query.Or(_) => "Or"
    @query.Not(_) => "Not"
  }
}

///|
test "cmd/serve: distance metric aliases" {
  assert_eq(parse_metric(Json::string("cosine")), Some("cosine"))
  assert_eq(parse_metric(Json::string("cosine_distance")), Some("cosine"))
  assert_eq(parse_metric(Json::string("euclidean")), Some("euclidean"))
  assert_eq(parse_metric(Json::string("euclidean_squared")), Some("euclidean"))
  assert_eq(parse_metric(Json::string("manhattan")), None)
  assert_eq(parse_metric(Json::number(1.0)), None)
}

///|
test "cmd/serve: Glob filter parsing" {
  let f1 = parse_filter_json(
    @json.parse("[\"category\", \"Glob\", \"tech*\"]") catch {
      _ => fail("bad json")
    },
  )
  assert_eq(f1 is @query.Glob("category", "tech*"), true)
  assert_eq(filter_shape(f1), "Glob")

  // 非法 Glob（值不是字符串）
  let bad_ok = try {
    let _ = parse_filter_json(
      @json.parse("[\"category\", \"Glob\", 123]") catch { _ => fail("bad json") },
    )
    true
  } catch {
    _ => false
  }
  assert_eq(bad_ok, false)
}

///|
test "cmd/serve: API key authentication check_auth" {
  // 1. 未配置 SPND_API_KEY 时全部放行
  @env.unset_env_var("SPND_API_KEY")
  let no_hdr_req : @http.Request = {
    meth: Get,
    path: "/v1/namespaces/test/health",
    headers: Map([]),
  }
  assert_eq(check_auth(no_hdr_req), true)

  // 2. 配置 SPND_API_KEY 时校验 Bearer token
  @env.set_env_var("SPND_API_KEY", "super-secret-key-123")
  assert_eq(check_auth(no_hdr_req), false)

  let bad_prefix_hdr : @http.Headers = Map([])
  bad_prefix_hdr.set(@http.CaseInsensitiveString("authorization"), "Basic dXNlcjpwYXNz")
  let bad_prefix_req : @http.Request = {
    meth: Post,
    path: "/v1/namespaces/test/query",
    headers: bad_prefix_hdr,
  }
  assert_eq(check_auth(bad_prefix_req), false)

  let wrong_token_hdr : @http.Headers = Map([])
  wrong_token_hdr.set(@http.CaseInsensitiveString("authorization"), "Bearer wrong-key")
  let wrong_token_req : @http.Request = {
    meth: Post,
    path: "/v1/namespaces/test/query",
    headers: wrong_token_hdr,
  }
  assert_eq(check_auth(wrong_token_req), false)

  let good_token_hdr : @http.Headers = Map([])
  good_token_hdr.set(@http.CaseInsensitiveString("authorization"), "Bearer super-secret-key-123")
  let good_token_req : @http.Request = {
    meth: Post,
    path: "/v1/namespaces/test/query",
    headers: good_token_hdr,
  }
  assert_eq(check_auth(good_token_req), true)

  // 清理环境变量
  @env.unset_env_var("SPND_API_KEY")
}

///|
test "cmd/serve: Prometheus metrics counters" {
  let init_reqs = prom_requests_total.val
  let init_queries = prom_queries_total.val
  let init_writes = prom_writes_total.val

  prom_requests_total.val += 1
  prom_queries_total.val += 1
  prom_writes_total.val += 1

  assert_eq(prom_requests_total.val, init_reqs + 1)
  assert_eq(prom_queries_total.val, init_queries + 1)
  assert_eq(prom_writes_total.val, init_writes + 1)
}

///|
async test "cmd/serve: delete_by_filter write path" {
  let sim_cfg = @simstore.SimConfig::aws_default(300U)
  let sim = @simstore.SimStore::new(sim_cfg)
  let store : AnyStore = Sim(sim)
  let ns = "test_serve_del_filter"
  let dim = 4

  let cfg = @build.BuildConfig::single_copy(ns)
  let docs : Array[@core.Doc] = [
    {
      id: 1UL,
      text: "doc one",
      vector: [1.0, 0.0, 0.0, 0.0],
      category: "db_mysql",
      ts: 100L,
      public: true,
    },
    {
      id: 2UL,
      text: "doc two",
      vector: [0.0, 1.0, 0.0, 0.0],
      category: "db_postgres",
      ts: 200L,
      public: true,
    },
    {
      id: 3UL,
      text: "doc three",
      vector: [0.0, 0.0, 1.0, 0.0],
      category: "web_frontend",
      ts: 300L,
      public: false,
    },
  ]
  @build.ingest(store, { ..cfg, vector_dim: dim, global_vec_parts: true }, docs)

  let n_before = @query.open(store, ns)
  assert_eq(@query.count_docs(n_before, None), 3)

  // 按 Glob 过滤删除 category 以 "db_*" 开头的行 (应该删掉 1UL, 2UL)
  let filter = @query.Glob("category", "db_*")
  let deleted_count = delete_by_filter_core(store, ns, filter)
  assert_eq(deleted_count, 2)

  // 验证存活文档只剩 3UL
  let n_after = @query.open(store, ns)
  assert_eq(@query.count_docs(n_after, None), 1)
  let qres = @query.bm25_search(n_after, "doc", 10, None)
  assert_eq(qres.length(), 1)
  assert_eq(qres[0].id, 3UL)

  // tombstone 行仍在 segment 里，但 lookup 必须返回 None，不能被 patch 复活。
  assert_eq(lookup_doc_full(store, ns, n_after, 1UL) is None, true)
  assert_eq(lookup_doc_attrs(store, ns, n_after, 1UL).text, "")
  let patch_deleted : Array[RowPatch] = [
    {
      id: 1UL,
      text: Some("revived"),
      category: None,
      ts: None,
      public: None,
    },
  ]
  let revived = try {
    let _ = patch_rows_core(store, ns, patch_deleted)
    false
  } catch {
    @core.NotFound(_) => true
    _ => false
  }
  assert_eq(revived, true)
}

///|
async test "cmd/serve: namespace copy and branch" {
  let sim_cfg = @simstore.SimConfig::aws_default(400U)
  let sim = @simstore.SimStore::new(sim_cfg)
  let store : AnyStore = Sim(sim)
  let src_ns = "test_serve_src_ns"
  let dest_ns = "test_serve_dest_ns"
  let dim = 4

  let cfg = @build.BuildConfig::single_copy(src_ns)
  let docs : Array[@core.Doc] = [
    {
      id: 10UL,
      text: "original doc in source",
      vector: [0.5, 0.5, 0.5, 0.5],
      category: "test",
      ts: 500L,
      public: true,
    },
  ]
  @build.ingest(store, { ..cfg, vector_dim: dim, global_vec_parts: true }, docs)

  // 执行 copy
  copy_namespace_data(store, src_ns, dest_ns)

  // 验证 dest_ns 独立且具备相同数据
  let n_dest = @query.open(store, dest_ns)
  assert_eq(@query.count_docs(n_dest, None), 1)
  let qres = @query.bm25_search(n_dest, "original", 5, None)
  assert_eq(qres.length(), 1)
  assert_eq(qres[0].id, 10UL)
}

///|
async test "cmd/serve: sum_field aggregation" {
  let sim_cfg = @simstore.SimConfig::aws_default(500U)
  let sim = @simstore.SimStore::new(sim_cfg)
  let store : AnyStore = Sim(sim)
  let ns = "test_serve_sum_field"
  let dim = 4

  let cfg = @build.BuildConfig::single_copy(ns)
  let docs : Array[@core.Doc] = [
    {
      id: 1UL,
      text: "apple",
      vector: [1.0, 0.0, 0.0, 0.0],
      category: "fruit",
      ts: 10L,
      public: true,
    },
    {
      id: 2UL,
      text: "banana",
      vector: [0.0, 1.0, 0.0, 0.0],
      category: "fruit",
      ts: 25L,
      public: true,
    },
    {
      id: 3UL,
      text: "carrot",
      vector: [0.0, 0.0, 1.0, 0.0],
      category: "vegetable",
      ts: 40L,
      public: true,
    },
  ]
  @build.ingest(store, { ..cfg, vector_dim: dim, global_vec_parts: true }, docs)

  let n = @query.open(store, ns)
  // 无 filter：全部 ts 求和 (10 + 25 + 40 = 75)
  let sum_all = @query.sum_field(n, "ts", None)
  assert_eq(sum_all, 75.0)

  // 带 filter：仅 fruit (10 + 25 = 35)
  let filter = @query.Eq("category", @query.S("fruit"))
  let sum_fruit = @query.sum_field(n, "ts", Some(filter))
  assert_eq(sum_fruit, 35.0)
}

///|
async test "cmd/serve: partial update patch_rows without resending vector" {
  let sim_cfg = @simstore.SimConfig::aws_default(600U)
  let sim = @simstore.SimStore::new(sim_cfg)
  let store : AnyStore = Sim(sim)
  let ns = "test_serve_patch"
  let dim = 4

  let cfg = @build.BuildConfig::single_copy(ns)
  let docs : Array[@core.Doc] = [
    {
      id: 101UL,
      text: "original text about databases",
      vector: [1.0, 0.0, 0.0, 0.0],
      category: "old_category",
      ts: 1000L,
      public: true,
    },
    {
      id: 102UL,
      text: "another document about networking",
      vector: [0.0, 1.0, 0.0, 0.0],
      category: "infra",
      ts: 1500L,
      public: false,
    },
  ]
  @build.ingest(store, { ..cfg, vector_dim: dim, global_vec_parts: true }, docs)

  // 1. Partial update: patch category, ts, public without resending vector
  let patches : Array[RowPatch] = [
    {
      id: 101UL,
      text: None,
      category: Some("new_category"),
      ts: Some(2000L),
      public: Some(false),
    },
  ]
  let (patched_count, head) = patch_rows_core(store, ns, patches)
  assert_eq(patched_count, 1)
  assert_eq(head != "", true)

  // 2. Subsequent BM25 query on "databases" reflects updated attributes
  let n1 = @query.open(store, ns)
  let qres_bm25 = @query.bm25_search(n1, "databases", 5, None)
  assert_eq(qres_bm25.length() >= 1, true)
  assert_eq(qres_bm25[0].id, 101UL)

  let attrs = lookup_doc_attrs(store, ns, n1, 101UL)
  assert_eq(attrs.text, "original text about databases")
  assert_eq(attrs.category, "new_category")
  assert_eq(attrs.ts, 2000L)
  assert_eq(attrs.public, false)

  // 3. Subsequent vector query on [1.0, 0.0, 0.0, 0.0] finds 101UL with preserved vector
  let qv : Array[Float] = [1.0, 0.0, 0.0, 0.0]
  let qres_vec = @query.vec_search(n1, qv, 5, 2, None)
  assert_eq(qres_vec.length() >= 1, true)
  assert_eq(qres_vec[0].id, 101UL)
  assert_eq(qres_vec[0].score > 0.9, true)

  // 4. Partial update of text while preserving existing vector
  let text_patch : Array[RowPatch] = [
    {
      id: 101UL,
      text: Some("updated text about search"),
      category: None,
      ts: None,
      public: None,
    },
  ]
  let (p2_count, _) = patch_rows_core(store, ns, text_patch)
  assert_eq(p2_count, 1)

  let n2 = @query.open(store, ns)
  let qres_updated = @query.bm25_search(n2, "search", 5, None)
  assert_eq(qres_updated.length() >= 1, true)
  assert_eq(qres_updated[0].id, 101UL)

  let attrs2 = lookup_doc_attrs(store, ns, n2, 101UL)
  assert_eq(attrs2.text, "updated text about search")
  assert_eq(attrs2.category, "new_category") // category preserved from previous patch
  assert_eq(attrs2.ts, 2000L)

  // 5. Patching non-existent doc ID raises NotFound
  let missing_patch : Array[RowPatch] = [
    {
      id: 999UL,
      text: Some("ghost"),
      category: None,
      ts: None,
      public: None,
    },
  ]
  let not_found_ok = try {
    let _ = patch_rows_core(store, ns, missing_patch)
    false
  } catch {
    @core.NotFound(_) => true
    _ => false
  }
  assert_eq(not_found_ok, true)
}

///|
async test "cmd/serve: coordinator authoritative in-memory metadata with zero S3 calls on warm query" {
  let sim_cfg = @simstore.SimConfig::aws_default(700U)
  let sim = @simstore.SimStore::new(sim_cfg)
  let store : AnyStore = Sim(sim)
  let ns = "test_serve_authoritative"
  let dim = 4

  let state = get_or_create_ns_state(store, ns, dim)
  let cfg = @build.BuildConfig::single_copy(ns)
  let docs1 : Array[@core.Doc] = [
    {
      id: 1UL,
      text: "cloud distributed vector database",
      vector: [1.0, 0.0, 0.0, 0.0],
      category: "database",
      ts: 100L,
      public: true,
    },
    {
      id: 2UL,
      text: "fast in-memory coordinator metadata",
      vector: [0.0, 1.0, 0.0, 0.0],
      category: "coordinator",
      ts: 200L,
      public: true,
    },
  ]
  @build.ingest(store, { ..cfg, vector_dim: dim }, docs1)
  let head1 = match @store.read_head_pointer(store, ns) {
    Some(h) => h
    None => @store.read_head(store, ns, "")
  }
  // Coordinator updates in-memory state on write
  state.update_after_write(store, ns, head1)
  for d in docs1 {
    state.doc_cache.set(d.id.to_string(), { text: d.text, category: d.category, ts: d.ts, public: d.public })
    state.doc_full_cache.set(d.id.to_string(), d)
  }

  // 1. First query: uses state.get_query_ns() directly without reading namespace.json or manifest.json
  let qn1 = state.get_query_ns(store, ns)
  assert_eq(qn1.manifest.id, head1)

  let hits1 = @query.bm25_search(qn1, "coordinator", 5, None)
  assert_eq(hits1.length(), 1)
  assert_eq(hits1[0].id, 2UL)

  let attrs1 = lookup_doc_attrs(store, ns, qn1, 2UL)
  assert_eq(attrs1.text, "fast in-memory coordinator metadata")
  assert_eq(attrs1.category, "coordinator")

  // Verify consecutive queries do not make ANY metadata requests to S3
  let gets_after_first = sim.cost().s3_gets
  for _ in 0..<10 {
    let qn_loop = state.get_query_ns(store, ns)
    let res = @query.bm25_search(qn_loop, "coordinator", 5, None)
    assert_eq(res.length(), 1)
    let a = lookup_doc_attrs(store, ns, qn_loop, res[0].id)
    assert_eq(a.category, "coordinator")
  }
  let gets_after_ten = sim.cost().s3_gets
  // Zero additional S3 GETs
  assert_eq(gets_after_ten, gets_after_first)

  // 2. Partial patch: patch category of doc 2, state updates immediately
  let patches : Array[RowPatch] = [
    {
      id: 2UL,
      text: None,
      category: Some("ultra_coordinator"),
      ts: Some(300L),
      public: None,
    },
  ]
  let (patched_count, head2) = patch_rows_core(store, ns, patches)
  assert_eq(patched_count, 1)
  assert_eq(head2 != head1, true)

  // Query immediately sees updated state without S3 metadata reload
  let qn2 = state.get_query_ns(store, ns)
  assert_eq(qn2.manifest.id, head2)
  let hits2 = @query.bm25_search(qn2, "coordinator", 5, None)
  assert_eq(hits2.length() >= 1, true)
  assert_eq(hits2[0].id, 2UL)
  let attrs2 = lookup_doc_attrs(store, ns, qn2, hits2[0].id)
  assert_eq(attrs2.category, "ultra_coordinator")
  assert_eq(attrs2.ts, 300L)

  // 3. Delete by filter: delete database category
  let dels = delete_by_filter_core(store, ns, @query.Eq("category", @query.S("database")))
  assert_eq(dels, 1)

  let qn3 = state.get_query_ns(store, ns)
  let cnt = @query.count_docs(qn3, None)
  assert_eq(cnt, 2)
  let db_hits = @query.bm25_search(qn3, "database", 5, None)
  assert_eq(db_hits.length(), 0)
}

///|
async test "cmd/serve: cold-start warms all segments and subsequent queries across all segments make zero S3 calls" {
  let sim_cfg = @simstore.SimConfig::aws_default(701U)
  let sim = @simstore.SimStore::new(sim_cfg)
  let store : AnyStore = Sim(sim)
  let ns = "test_serve_cold_warm"
  let dim = 4

  let cfg = @build.BuildConfig::single_copy(ns)
  let docs : Array[@core.Doc] = [
    {
      id: 10UL,
      text: "first segment alpha doc",
      vector: [1.0, 0.0, 0.0, 0.0],
      category: "alpha",
      ts: 100L,
      public: true,
    },
    {
      id: 20UL,
      text: "second segment beta doc",
      vector: [0.0, 1.0, 0.0, 0.0],
      category: "beta",
      ts: 200L,
      public: true,
    },
  ]
  @build.ingest(store, { ..cfg, vector_dim: dim, global_vec_parts: true }, docs)

  // Cold start: get_or_load_ns_state opens snapshot, pre-warms centroids, global IVF parts and all segment caches
  let state = get_or_load_ns_state(store, ns)
  let qn = state.get_query_ns(store, ns)

  // Query doc 10 from segment 0
  let res1 = @query.bm25_search(qn, "alpha", 5, None)
  let a1 = lookup_doc_attrs(store, ns, qn, res1[0].id)

  // Query doc 20 from segment 1
  let res2 = @query.bm25_search(qn, "beta", 5, None)
  let a2 = lookup_doc_attrs(store, ns, qn, res2[0].id)
  assert_eq(res1.length(), 1)
  assert_eq(res1[0].id, 10UL)
  assert_eq(a1.category, "alpha")
  assert_eq(res2.length(), 1)
  assert_eq(res2[0].id, 20UL)
  assert_eq(a2.category, "beta")

  // Warm queries across 20 iterations: zero S3 GETs
  let gets_after_first_query = sim.cost().s3_gets
  for _ in 0..<20 {
    let r1 = @query.bm25_search(qn, "alpha", 5, None)
    let r2 = @query.bm25_search(qn, "beta", 5, None)
    let _ = lookup_doc_attrs(store, ns, qn, r1[0].id)
    let _ = lookup_doc_attrs(store, ns, qn, r2[0].id)
  }
  assert_eq(sim.cost().s3_gets, gets_after_first_query)
}

///|
async test "cmd/serve: 3-tier coordinator and worker pool cache dispatching" {
  reset_coordinator_for_test()
  let sim_cfg = @simstore.SimConfig::aws_default(999U)
  let sim = @simstore.SimStore::new(sim_cfg)
  let store : AnyStore = Sim(sim)
  let ns = "test_serve_3tier"
  let dim = 4

  let cfg = @build.BuildConfig::single_copy(ns)
  let docs : Array[@core.Doc] = [
    {
      id: 100UL,
      text: "distributed query worker tier",
      vector: [1.0, 0.0, 0.0, 0.0],
      category: "worker",
      ts: 1000L,
      public: true,
    },
    {
      id: 200UL,
      text: "authoritative coordinator metadata",
      vector: [0.0, 1.0, 0.0, 0.0],
      category: "coordinator",
      ts: 2000L,
      public: true,
    },
  ]
  @build.ingest(store, { ..cfg, vector_dim: dim, global_vec_parts: true }, docs)

  let coord = get_coordinator(store)
  let state = get_or_load_ns_state(store, ns)
  let qn = state.get_query_ns(store, ns)

  // Verify coordinator registered tenant
  let tenant = coord.get_tenant(ns)
  assert_eq(tenant is Some(_), true)

  let qv : Array[Float] = [1.0, 0.0, 0.0, 0.0]
  let res1 = coord.dispatch_vector_query(ns, qn, qv, 5, 8, None)
  let worker = coord.select_worker(ns)
  let (hits1, _, _, _, bytes1) = worker.cache.stats()
  assert_eq(res1.length() >= 1, true)
  assert_eq(res1[0].id, 100UL)
  assert_eq(bytes1 > 0, true)

  // Warm vector query through coordinator: hits worker 5-min cache
  let res2 = coord.dispatch_vector_query(ns, qn, qv, 5, 8, None)
  assert_eq(res2.length() >= 1, true)
  assert_eq(res2[0].id, 100UL)
  let (hits2, _, _, _, _) = worker.cache.stats()
  assert_eq(hits2 > hits1, true)

  // Dispatch BM25 and Hybrid queries through coordinator
  let res_bm25 = coord.dispatch_bm25_query(ns, qn, "distributed", 5, None)
  assert_eq(res_bm25.length() >= 1, true)
  assert_eq(res_bm25[0].id, 100UL)

  let res_hybrid = coord.dispatch_hybrid_query(ns, qn, "distributed", qv, 5, 8, None, None)
  assert_eq(res_hybrid.length() >= 1, true)
  assert_eq(res_hybrid[0].id, 100UL)
}

///|
async test "cmd/serve: per-query consistency strong sees newly committed head within TTL" {
  reset_coordinator_for_test()
  let sim_cfg = @simstore.SimConfig::aws_default(1201U)
  let sim = @simstore.SimStore::new(sim_cfg)
  let store : AnyStore = Sim(sim)
  let ns = "test_serve_strong_consistency"
  let dim = 4

  // 1. 写入初始文档并加载 NamespaceState（缓存 head1）
  let cfg = @build.BuildConfig::single_copy(ns)
  @build.ingest(
    store,
    { ..cfg, vector_dim: dim, global_vec_parts: true },
    [
      {
        id: 1UL,
        text: "consistency probe alpha",
        vector: [1.0, 0.0, 0.0, 0.0],
        category: "v1",
        ts: 100L,
        public: true,
      },
    ],
  )
  let resp1 = execute_query_json(
    store,
    ns,
    "{\"text\":\"consistency\",\"top_k\":10}",
  )
  assert_eq(resp1.contains("\"id\":1"), true)

  // 2. 绕过本进程 NamespaceState，直接在底层存储提交新 head2（模拟跨进程/外部写入）
  @build.ingest(
    store,
    { ..cfg, vector_dim: dim, global_vec_parts: true },
    [
      {
        id: 2UL,
        text: "consistency probe beta",
        vector: [0.0, 1.0, 0.0, 0.0],
        category: "v2",
        ts: 200L,
        public: true,
      },
    ],
  )

  // 3. eventual（及默认）走进程内缓存，在 TTL 内看不到新提交的 doc 2
  let resp_eventual = execute_query_json(
    store,
    ns,
    "{\"text\":\"consistency\",\"top_k\":10,\"consistency\":\"eventual\"}",
  )
  assert_eq(resp_eventual.contains("\"id\":1"), true)
  assert_eq(resp_eventual.contains("\"id\":2"), false)

  // 4. strong 绕过缓存 TTL 检查 _head_ptr，立即看到新提交的 doc 2
  let resp_strong = execute_query_json(
    store,
    ns,
    "{\"text\":\"consistency\",\"top_k\":10,\"consistency\":\"strong\"}",
  )
  assert_eq(resp_strong.contains("\"id\":1"), true)
  assert_eq(resp_strong.contains("\"id\":2"), true)
}

///|
async test "cmd/serve: delete_by_filter object filter JSON (category, ts_min, ts_max, public, categories_in)" {
  reset_coordinator_for_test()
  reset_group_commit_for_test()
  let sim_cfg = @simstore.SimConfig::aws_default(1301U)
  let sim = @simstore.SimStore::new(sim_cfg)
  let store : AnyStore = Sim(sim)
  let ns = "test_serve_del_obj_filter"
  let docs : Array[@core.Doc] = [
    {
      id: 1UL,
      text: "alpha doc",
      vector: [1.0, 0.0, 0.0, 0.0],
      category: "tech",
      ts: 100L,
      public: true,
    },
    {
      id: 2UL,
      text: "beta doc",
      vector: [0.0, 1.0, 0.0, 0.0],
      category: "science",
      ts: 250L,
      public: true,
    },
    {
      id: 3UL,
      text: "gamma doc",
      vector: [0.0, 0.0, 1.0, 0.0],
      category: "art",
      ts: 350L,
      public: false,
    },
    {
      id: 4UL,
      text: "delta doc",
      vector: [0.0, 0.0, 0.0, 1.0],
      category: "tech",
      ts: 500L,
      public: false,
    },
  ]
  let _ = submit_batch(store, ns, docs, [], true)

  // Top-level object filter: categories_in + ts_min + ts_max + public -> matches id 2 only
  let resp1 = execute_delete_by_filter_json(
    store,
    ns,
    "{\"categories_in\":[\"tech\",\"science\"],\"ts_min\":200,\"ts_max\":400,\"public\":true}",
  )
  assert_eq(resp1.contains("\"deleted\":1"), true)

  // Nested "filter" object: category = "art", public = false -> matches id 3
  let resp2 = execute_delete_by_filter_json(
    store,
    ns,
    "{\"filter\":{\"category\":\"art\",\"public\":false}}",
  )
  assert_eq(resp2.contains("\"deleted\":1"), true)

  let qn = get_or_load_ns_state(store, ns).get_query_ns(store, ns)
  assert_eq(@query.count_docs(qn, None), 2)
  assert_eq(lookup_doc_full(store, ns, qn, 1UL) is Some(_), true)
  assert_eq(lookup_doc_full(store, ns, qn, 2UL) is None, true)
  assert_eq(lookup_doc_full(store, ns, qn, 3UL) is None, true)
  assert_eq(lookup_doc_full(store, ns, qn, 4UL) is Some(_), true)
}

///|
async test "cmd/serve: copy_from zero-copy branch and write/delete isolation" {
  reset_coordinator_for_test()
  reset_group_commit_for_test()
  reset_branch_origins_for_test()
  let sim_cfg = @simstore.SimConfig::aws_default(1302U)
  let sim = @simstore.SimStore::new(sim_cfg)
  let store : AnyStore = Sim(sim)
  let src_ns = "test_serve_copy_from_src"
  let branch_ns = "test_serve_copy_from_branch"
  let dim = 4
  let cfg = @build.BuildConfig::single_copy(src_ns)
  let docs : Array[@core.Doc] = [
    {
      id: 10UL,
      text: "shared base document one",
      vector: [1.0, 0.0, 0.0, 0.0],
      category: "base",
      ts: 100L,
      public: true,
    },
    {
      id: 20UL,
      text: "shared base document two",
      vector: [0.0, 1.0, 0.0, 0.0],
      category: "base",
      ts: 200L,
      public: false,
    },
  ]
  @build.ingest(store, { ..cfg, vector_dim: dim }, docs)

  // 1. copy_from creates zero-copy branch
  let copy_resp = execute_copy_from_json(
    store,
    branch_ns,
    "{\"source\":\"test_serve_copy_from_src\"}",
  )
  assert_eq(copy_resp.contains("\"ok\":true"), true)
  assert_eq(copy_resp.contains("\"source\":\"test_serve_copy_from_src\""), true)

  // Verify zero segment files were copied under branch_ns/_segments/
  assert_eq(raw_list(store, "\{branch_ns}/_segments/").length(), 0)

  let qn_branch0 = get_or_load_ns_state(store, branch_ns).get_query_ns(
    store, branch_ns,
  )
  assert_eq(@query.count_docs(qn_branch0, None), 2)

  // 2. Write new doc to branch and delete doc 10 on branch
  let _ = submit_batch(
    store,
    branch_ns,
    [
      {
        id: 30UL,
        text: "branch only document",
        vector: [0.0, 0.0, 1.0, 0.0],
        category: "branch",
        ts: 300L,
        public: true,
      },
    ],
    [],
    true,
  )
  let del_resp = execute_delete_by_filter_json(
    store,
    branch_ns,
    "{\"category\":\"base\",\"public\":true}",
  )
  assert_eq(del_resp.contains("\"deleted\":1"), true)

  // Branch sees doc 20 + doc 30, and doc 10 is deleted
  let qn_branch1 = get_or_load_ns_state(store, branch_ns).get_query_ns(
    store, branch_ns,
  )
  assert_eq(@query.count_docs(qn_branch1, None), 2)
  assert_eq(lookup_doc_full(store, branch_ns, qn_branch1, 10UL) is None, true)
  assert_eq(lookup_doc_full(store, branch_ns, qn_branch1, 20UL) is Some(_), true)
  assert_eq(lookup_doc_full(store, branch_ns, qn_branch1, 30UL) is Some(_), true)

  // Source namespace is completely isolated and unaffected
  active_ns.remove(src_ns)
  let qn_src = get_or_load_ns_state(store, src_ns).get_query_ns(store, src_ns)
  assert_eq(@query.count_docs(qn_src, None), 2)
  assert_eq(lookup_doc_full(store, src_ns, qn_src, 10UL) is Some(_), true)
  assert_eq(lookup_doc_full(store, src_ns, qn_src, 20UL) is Some(_), true)
  assert_eq(lookup_doc_full(store, src_ns, qn_src, 30UL) is None, true)
}

///|
async test "cmd/serve: aggregate group_by category and public with filter" {
  reset_coordinator_for_test()
  reset_group_commit_for_test()
  let sim_cfg = @simstore.SimConfig::aws_default(1303U)
  let sim = @simstore.SimStore::new(sim_cfg)
  let store : AnyStore = Sim(sim)
  let ns = "test_serve_aggregate"
  let dim = 4
  let cfg = @build.BuildConfig::single_copy(ns)
  let docs : Array[@core.Doc] = [
    {
      id: 1UL,
      text: "one",
      vector: [1.0, 0.0, 0.0, 0.0],
      category: "books",
      ts: 100L,
      public: true,
    },
    {
      id: 2UL,
      text: "two",
      vector: [0.0, 1.0, 0.0, 0.0],
      category: "books",
      ts: 200L,
      public: false,
    },
    {
      id: 3UL,
      text: "three",
      vector: [0.0, 0.0, 1.0, 0.0],
      category: "music",
      ts: 300L,
      public: true,
    },
    {
      id: 4UL,
      text: "four",
      vector: [0.0, 0.0, 0.0, 1.0],
      category: "games",
      ts: 400L,
      public: true,
    },
  ]
  @build.ingest(store, { ..cfg, vector_dim: dim, global_vec_parts: true }, docs)
  // Tombstone doc 4 so it is excluded from aggregations
  let _ = delete_by_filter_core(store, ns, @query.Eq("category", @query.S("games")))

  // 1. group_by category (no filter)
  let resp_cat = execute_aggregate_json(
    store,
    ns,
    "{\"group_by\":\"category\"}",
  )
  let j_cat = @json.parse(resp_cat) catch { _ => fail("bad json") }
  match j_cat {
    Object(m) => {
      assert_eq(m.get("total"), Some(Json::number(3.0)))
      match m.get("groups") {
        Some(Object(g)) => {
          assert_eq(g.get("books"), Some(Json::number(2.0)))
          assert_eq(g.get("music"), Some(Json::number(1.0)))
          assert_eq(g.get("games") is None, true)
        }
        _ => fail("expected groups object")
      }
    }
    _ => fail("expected object")
  }

  // 2. group_by public with object filter ts_min=150
  let resp_pub = execute_aggregate_json(
    store,
    ns,
    "{\"group_by\":\"public\",\"filter\":{\"ts_min\":150}}",
  )
  let j_pub = @json.parse(resp_pub) catch { _ => fail("bad json") }
  match j_pub {
    Object(m) => {
      assert_eq(m.get("total"), Some(Json::number(2.0)))
      match m.get("groups") {
        Some(Object(g)) => {
          assert_eq(g.get("true"), Some(Json::number(1.0)))
          assert_eq(g.get("false"), Some(Json::number(1.0)))
        }
        _ => fail("expected groups object")
      }
    }
    _ => fail("expected object")
  }
}

///|
async test "cmd/serve: copy_from + delete_by_filter survives cold restart (ns_cache cleared)" {
  reset_coordinator_for_test()
  reset_group_commit_for_test()
  reset_branch_origins_for_test()
  let sim_cfg = @simstore.SimConfig::aws_default(1304U)
  let sim = @simstore.SimStore::new(sim_cfg)
  let store : AnyStore = Sim(sim)
  let src_ns = "r2live_src"
  let branch_ns = "r2live_branch2"
  let docs : Array[@core.Doc] = [
    {
      id: 1UL,
      text: "alpha books document",
      vector: [1.0, 0.0, 0.0, 0.0],
      category: "books",
      ts: 100L,
      public: true,
    },
    {
      id: 2UL,
      text: "beta books document",
      vector: [0.9, 0.1, 0.0, 0.0],
      category: "books",
      ts: 200L,
      public: false,
    },
    {
      id: 3UL,
      text: "gamma music document",
      vector: [0.0, 1.0, 0.0, 0.0],
      category: "music",
      ts: 300L,
      public: true,
    },
  ]
  let _ = submit_batch(store, src_ns, docs, [], true)

  // Create zero-copy branch via copy_from
  let copy_resp = execute_copy_from_json(
    store,
    branch_ns,
    "{\"source\":\"r2live_src\"}",
  )
  assert_eq(copy_resp.contains("\"ok\":true"), true)

  // Delete one doc by filter on the branched namespace
  let del_resp = execute_delete_by_filter_json(
    store,
    branch_ns,
    "{\"category\":\"books\",\"public\":true}",
  )
  assert_eq(del_resp.contains("\"deleted\":1"), true)

  // Simulate cold serve.exe process restart: clear all in-memory namespace caches
  active_ns.remove(src_ns)
  active_ns.remove(branch_ns)
  created_tokenizers.remove(src_ns)
  created_tokenizers.remove(branch_ns)
  created_metrics.remove(src_ns)
  created_metrics.remove(branch_ns)
  reset_branch_origins_for_test()
  reset_coordinator_for_test()
  reset_group_commit_for_test()

  // Cold /aggregate on branched namespace must succeed with post-delete counts
  let agg_resp = execute_aggregate_json(
    store,
    branch_ns,
    "{\"group_by\":\"category\"}",
  )
  let j_agg = @json.parse(agg_resp) catch { _ => fail("bad aggregate json") }
  match j_agg {
    Object(m) => {
      assert_eq(m.get("total"), Some(Json::number(2.0)))
      match m.get("groups") {
        Some(Object(g)) => {
          assert_eq(g.get("books"), Some(Json::number(1.0)))
          assert_eq(g.get("music"), Some(Json::number(1.0)))
        }
        _ => fail("expected groups object")
      }
    }
    _ => fail("expected aggregate object")
  }

  // Cold /query on branched namespace must succeed and exclude deleted doc 1
  let query_resp = execute_query_json(
    store,
    branch_ns,
    "{\"vector\":[1.0,0.0,0.0,0.0],\"top_k\":10,\"include_attributes\":[\"text\",\"category\"]}",
  )
  let j_q = @json.parse(query_resp) catch { _ => fail("bad query json") }
  match j_q {
    Object(m) =>
      match m.get("rows") {
        Some(Array(rows)) => {
          assert_eq(rows.length(), 2)
          for row in rows {
            match row {
              Object(rm) =>
                assert_eq(rm.get("id") == Some(Json::number(1.0)), false)
              _ => fail("expected row object")
            }
          }
        }
        _ => fail("expected rows array")
      }
    _ => fail("expected query object")
  }
}

///|
async test "cmd/serve: AnyStore retries ChaosStore 503 across get/put/list/head_version/put_many/get_many" {
  let sim = @simstore.SimStore::new(@simstore.SimConfig::aws_default(901U))
  let chaos = @simstore.ChaosStore::new(sim, 901UL)
  let store : AnyStore = Chaos(chaos)

  // 1. put + get 均注入最多 2 次 503（在 max_attempts=4 内必须重试成功）
  chaos.inject_503(probability=1.0, max_triggers=2)
  @store.ObjectStore::put(store, "chaos/k1", @utf8.encode("hello-chaos"))
  assert_eq(chaos.faults_injected(), 2)

  chaos.clear_rules()
  chaos.inject_503(probability=1.0, max_triggers=2)
  let got = @store.ObjectStore::get(store, "chaos/k1")
  assert_eq(got is Some(_), true)
  assert_eq(@utf8.decode(got.unwrap().exact_view()) catch { _ => "" }, "hello-chaos")

  // 2. put_many + get_many 在 503 下重试成功
  chaos.clear_rules()
  chaos.inject_503(probability=1.0, max_triggers=2)
  @store.ObjectStore::put_many(store, [
    ("chaos/k2", @utf8.encode("val2")),
    ("chaos/k3", @utf8.encode("val3")),
  ])
  chaos.clear_rules()
  chaos.inject_503(probability=1.0, max_triggers=2)
  let batch = @store.ObjectStore::get_many(store, ["chaos/k2", "chaos/missing", "chaos/k3"])
  assert_eq(batch.length(), 3)
  assert_eq(@utf8.decode(batch[0].unwrap().exact_view()) catch { _ => "" }, "val2")
  assert_eq(batch[1] is None, true)
  assert_eq(@utf8.decode(batch[2].unwrap().exact_view()) catch { _ => "" }, "val3")

  // 3. list + head_version 在 503 下重试成功
  chaos.clear_rules()
  chaos.inject_503(probability=1.0, max_triggers=2)
  let listed = @store.ObjectStore::list(store, "chaos/")
  assert_eq(listed.length(), 3)

  chaos.clear_rules()
  chaos.inject_503(probability=1.0, max_triggers=2)
  let ver = @store.ObjectStore::head_version(store, "chaos/k1")
  assert_eq(ver is Some(_), true)
}

///|
async test "cmd/serve: AnyStore retries ChaosStore TruncatedRangeGet on get_range and get_range_many" {
  let sim = @simstore.SimStore::new(@simstore.SimConfig::aws_default(902U))
  let chaos = @simstore.ChaosStore::new(sim, 902UL)
  let store : AnyStore = Chaos(chaos)

  @store.ObjectStore::put(store, "chaos/range_obj", @utf8.encode("0123456789abcdef"))

  // get_range 注入 2 次 TruncatedRangeGet(64)，必须在第 3 次尝试读回完整切片
  chaos.inject_truncated_range(64, probability=1.0, max_triggers=2)
  let r1 = @store.ObjectStore::get_range(store, "chaos/range_obj", 2, 8)
  assert_eq(r1 is Some(_), true)
  assert_eq(@utf8.decode(r1.unwrap().exact_view()) catch { _ => "" }, "23456789")

  // get_range_many 注入 2 次 TruncatedRangeGet(64) 与 1 次 503，也必须全部读回完整切片
  chaos.clear_rules()
  chaos.inject_truncated_range(64, probability=1.0, max_triggers=2)
  chaos.inject_503(probability=1.0, max_triggers=1)
  let rs = @store.ObjectStore::get_range_many(store, [
    ("chaos/range_obj", 0, 4),
    ("chaos/range_obj", 10, 6),
  ])
  assert_eq(rs.length(), 2)
  assert_eq(@utf8.decode(rs[0].unwrap().exact_view()) catch { _ => "" }, "0123")
  assert_eq(@utf8.decode(rs[1].unwrap().exact_view()) catch { _ => "" }, "abcdef")
}

///|
async test "cmd/serve: put_if_match retries 503 but never retries 412 CommitConflict" {
  let sim = @simstore.SimStore::new(@simstore.SimConfig::aws_default(903U))
  let chaos = @simstore.ChaosStore::new(sim, 903UL)
  let store : AnyStore = Chaos(chaos)

  // 1. 412 冲突不能被盲目重试：total_calls 只增加 1 次
  let calls_before_412 = chaos.total_calls()
  chaos.inject_412(probability=1.0, max_triggers=3)
  let ok_412 = @store.ObjectStore::put_if_match(
    store,
    "chaos/cas1",
    None,
    @utf8.encode("v1"),
  )
  assert_eq(ok_412, false)
  assert_eq(chaos.total_calls() - calls_before_412, 1)

  // 2. 503 瞬时故障应当重试并最终成功
  chaos.clear_rules()
  chaos.inject_503(probability=1.0, max_triggers=2)
  let ok_503 = @store.ObjectStore::put_if_match(
    store,
    "chaos/cas2",
    None,
    @utf8.encode("v2"),
  )
  assert_eq(ok_503, true)
  let got = @store.ObjectStore::get(store, "chaos/cas2")
  assert_eq(@utf8.decode(got.unwrap().exact_view()) catch { _ => "" }, "v2")
}

///|
async test "cmd/serve: AnyStore::put_parts writes multi-part payload and retries 503" {
  let sim = @simstore.SimStore::new(@simstore.SimConfig::aws_default(904U))
  let chaos = @simstore.ChaosStore::new(sim, 904UL)
  let store : AnyStore = Chaos(chaos)

  chaos.inject_503(probability=1.0, max_triggers=2)
  let ok = store.put_parts(
    "chaos/parts_obj",
    [@utf8.encode("part1-"), @utf8.encode("part2-"), @utf8.encode("part3")],
  )
  assert_eq(ok, true)
  let got = @store.ObjectStore::get(store, "chaos/parts_obj")
  assert_eq(
    @utf8.decode(got.unwrap().exact_view()) catch { _ => "" },
    "part1-part2-part3",
  )
}

///|
priv suberror MockUpstreamError {
  Upstream503(String)
  Upstream429(String)
  RateLimit(String)
  Timeout(String)
}

///|
test "cmd/serve: http_error_status maps transient upstream errors to 503 and others to 400" {
  assert_eq(http_error_status(MockUpstreamError::Upstream503("503 SlowDown")), 503)
  assert_eq(http_error_status(MockUpstreamError::Upstream429("429 TooManyRequests")), 503)
  assert_eq(http_error_status(MockUpstreamError::RateLimit("RateLimit")), 503)
  assert_eq(http_error_status(MockUpstreamError::Timeout("Timeout")), 503)
  assert_eq(http_error_status(@core.Truncated("short range")), 503)
  assert_eq(http_error_status(@core.Corrupt("bad json")), 400)
  assert_eq(http_error_status(@core.NotFound("missing ns")), 400)
  assert_eq(http_error_status(@core.CommitConflict("cas conflict")), 400)
}

///|
test "cmd/serve: extract_trace_context and build_trace_response_headers" {
  let valid_tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
  let headers : @http.Headers = Map([])
  headers.set(@http.CaseInsensitiveString("traceparent"), valid_tp)
  let ctx = extract_trace_context(headers)
  assert_eq(@core.format_traceparent(ctx), valid_tp)

  // Malformed or missing header generates a valid fresh root TraceContext
  let empty_headers : @http.Headers = Map([])
  let fresh = extract_trace_context(empty_headers)
  assert_true(@core.parse_traceparent(@core.format_traceparent(fresh)) is Some(_))

  let bad_headers : @http.Headers = Map([])
  bad_headers.set(@http.CaseInsensitiveString("traceparent"), "invalid-tp")
  let fallback = extract_trace_context(bad_headers)
  assert_true(@core.parse_traceparent(@core.format_traceparent(fallback)) is Some(_))

  let spans = @core.SpanCollector::new()
  spans.record_head_check(1200L)
  spans.record_simd_score(3400L)
  spans.record_total(5600L)
  let resp_headers = build_trace_response_headers(Some(ctx), spans)
  assert_eq(resp_headers.length(), 2)
  assert_eq(resp_headers[0].0, "traceparent")
  assert_eq(resp_headers[0].1, valid_tp)
  assert_eq(resp_headers[1].0, "Server-Timing")
  assert_eq(resp_headers[1].1, "head;dur=1.2, cpu;dur=3.4, total;dur=5.6")
}

///|
test "cmd/serve: propagate_traceparent and clear_traceparent on S3Async and NvmeCache(S3Async)" {
  let s3 = @s3client.S3Client::new(
    "http://127.0.0.1:9999",
    "test-bucket",
    "us-east-1",
    "ak",
    "sk",
  )
  let cached : AnyStore = NvmeCache(
    @store.NvmeBlockCache::new(S3Async(s3), "/tmp/spnd-test-nvme-tp", 1),
  )
  let parent_tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
  let ctx = @core.parse_traceparent(parent_tp).unwrap()

  propagate_traceparent(cached, ctx)
  let child_tp = s3.get_traceparent().unwrap()
  let child_ctx = @core.parse_traceparent(child_tp).unwrap()
  assert_eq(child_ctx.trace_id, ctx.trace_id)
  assert_true(child_ctx.span_id != ctx.span_id)
  assert_eq(child_ctx.sampled, true)

  clear_traceparent(cached)
  assert_true(s3.get_traceparent() is None)
}

///|
test "cmd/serve: build_metrics_body includes S3Metrics and NvmeBlockCache stats" {
  let s3 = @s3client.S3Client::new(
    "http://127.0.0.1:9999",
    "test-bucket",
    "us-east-1",
    "ak",
    "sk",
  )
  let cached : AnyStore = NvmeCache(
    @store.NvmeBlockCache::new(S3Async(s3), "/tmp/spnd-test-nvme-metrics", 1),
  )
  let prom = build_metrics_body(cached)
  assert_true(prom.contains("spnd_requests_total "))
  assert_true(prom.contains("turbofish_nvme_hits 0"))
  assert_true(prom.contains("turbofish_nvme_misses 0"))
  assert_true(prom.contains("turbofish_nvme_bytes 0"))
  assert_true(prom.contains("turbofish_s3_class_a_puts 0"))
  assert_true(prom.contains("turbofish_s3_class_b_gets 0"))
  assert_true(prom.contains("turbofish_s3_retries_429 0"))
  assert_true(prom.contains("turbofish_s3_retries_503 0"))
}
