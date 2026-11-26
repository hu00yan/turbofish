// Store conformance tests: parity across MemStore, SimStore, ChaosStore, and FsStore.
// Verifies:
// 1. 416 / OOB range semantics (SimStore/ChaosStore match S3Client 416 -> None; in-bounds & zero-len parity)
// 2. put_if_match CAS semantics + interleaved CasRace recovery
// 3. LIST prefix/sort parity, continuation-token pagination (>1000 keys), and PaginationFault recovery
// 4. TruncatedRangeGet detection and retry_get_range recovery

///|
async fn reset_fs_dir(name : String) -> @fsstore.FsStore {
  let fs = @fsstore.FsStore::new("/tmp/" + name)
  for k in fs.list("") {
    fs.delete(k)
  }
  fs
}

///|
async fn cleanup_fs(fs : @fsstore.FsStore) -> Unit {
  for k in fs.list("") {
    fs.delete(k)
  }
}

///|
async fn[S : @store.ObjectStore] verify_range_and_cas_parity(s : S) -> Unit {
  let key = "ns/_segments/seg0/rows/id.bin"
  let payload = b"0123456789"
  s.put(key, payload)
  // In-bounds range
  assert_eq(s.get_range(key, 2, 4), Some(b"2345"))
  // Partial tail clamp
  assert_eq(s.get_range(key, 7, 10), Some(b"789"))
  // Degenerate zero-len range
  assert_eq(s.get_range(key, 2, 0), Some(Bytes::make(0, b'\x00')))
  // Missing key
  assert_eq(s.get_range("ns/missing.bin", 0, 5), None)
  // CAS lifecycle
  let cas_key = "ns/_manifest/head.json"
  assert_eq(s.put_if_match(cas_key, None, b"v1"), true)
  assert_eq(s.put_if_match(cas_key, None, b"v2"), false)
  let ver1 = s.head_version(cas_key)
  assert_true(ver1 is Some(_))
  assert_eq(s.put_if_match(cas_key, Some("wrong-etag"), b"v2"), false)
  assert_eq(s.get(cas_key), Some(b"v1"))
  assert_eq(s.put_if_match(cas_key, ver1, b"v2"), true)
  assert_eq(s.get(cas_key), Some(b"v2"))
  let ver2 = s.head_version(cas_key)
  assert_true(ver2 != ver1)
}

///|
async test "conformance: MemStore, SimStore, ChaosStore, FsStore parity on range & CAS" {
  let mem = @store.MemStore::new()
  let sim = @simstore.SimStore::new(@simstore.SimConfig::aws_default(101U))
  let chaos = @simstore.ChaosStore::new(
    @simstore.SimStore::new(@simstore.SimConfig::aws_default(102U)),
    202UL,
  )
  let fs = reset_fs_dir("tf_conf_parity")
  verify_range_and_cas_parity(mem)
  verify_range_and_cas_parity(sim)
  verify_range_and_cas_parity(chaos)
  verify_range_and_cas_parity(fs)
  // 416 OOB range: SimStore and ChaosStore[SimStore] return None (matching S3Client::get_range)
  let k = "ns/_segments/seg0/rows/id.bin"
  assert_eq(sim.get_range(k, 10, 5), None)
  assert_eq(sim.get_range(k, 100, 5), None)
  assert_eq(chaos.get_range(k, 10, 5), None)
  // Resident key OOB also returns None in SimStore
  let rk = "ns/_meta/namespace.json"
  sim.put(rk, b"abc")
  assert_eq(sim.get_range(rk, 3, 4), None)
  // MemStore / FsStore return empty bytes on OOB
  assert_eq(mem.get_range(k, 10, 5), Some(Bytes::make(0, b'\x00')))
  assert_eq(fs.get_range(k, 10, 5), Some(Bytes::make(0, b'\x00')))
  cleanup_fs(fs)
}

///|
async test "conformance: CasRace across ChaosStore(MemStore/SimStore/FsStore)" {
  let mem_chaos = @simstore.ChaosStore::new(@store.MemStore::new(), 11UL)
  let sim_chaos = @simstore.ChaosStore::new(
    @simstore.SimStore::new(@simstore.SimConfig::aws_default(12U)),
    13UL,
  )
  let fs_raw = reset_fs_dir("tf_conf_cas")
  let fs_chaos = @simstore.ChaosStore::new(fs_raw, 14UL)
  // MemStore + CasRace
  assert_eq(mem_chaos.put_if_match("k", None, b"init"), true)
  let v0 = mem_chaos.head_version("k")
  mem_chaos.inject_cas_race(max_triggers=1, msg="writer-B")
  assert_eq(mem_chaos.put_if_match("k", v0, b"writer-A"), false)
  assert_eq(mem_chaos.last_http_status(), 412)
  assert_true(mem_chaos.head_version("k") != v0)
  assert_eq(
    mem_chaos.retry_cas("k", 3, fn(_) { b"writer-A-retried" }),
    true,
  )
  assert_eq(mem_chaos.get("k"), Some(b"writer-A-retried"))
  // SimStore + CasRace
  assert_eq(sim_chaos.put_if_match("k", None, b"init"), true)
  let sv0 = sim_chaos.head_version("k")
  sim_chaos.inject_cas_race(max_triggers=1, msg="writer-B")
  assert_eq(sim_chaos.put_if_match("k", sv0, b"writer-A"), false)
  assert_true(sim_chaos.head_version("k") != sv0)
  assert_eq(
    sim_chaos.retry_cas("k", 3, fn(_) { b"writer-A-retried" }),
    true,
  )
  // FsStore + CasRace
  assert_eq(fs_chaos.put_if_match("k", None, b"init"), true)
  let fv0 = fs_chaos.head_version("k")
  fs_chaos.inject_cas_race(max_triggers=1, msg="writer-B")
  assert_eq(fs_chaos.put_if_match("k", fv0, b"writer-A"), false)
  assert_true(fs_chaos.head_version("k") != fv0)
  assert_eq(
    fs_chaos.retry_cas("k", 3, fn(_) { b"writer-A-retried" }),
    true,
  )
  cleanup_fs(fs_raw)
}

///|
async test "conformance: LIST pagination & PaginationFault across stores" {
  let mem = @store.MemStore::new()
  let sim = @simstore.SimStore::new(@simstore.SimConfig::aws_default(31U))
  let fs = reset_fs_dir("tf_conf_list")
  let keys = ["p/c", "p/a", "p/b", "q/x"]
  for k in keys {
    mem.put(k, b"1")
    sim.put(k, b"1")
    fs.put(k, b"1")
  }
  let expected = ["p/a", "p/b", "p/c"]
  assert_eq(mem.list("p/"), expected)
  assert_eq(sim.list("p/"), expected)
  assert_eq(fs.list("p/"), expected)
  // SimStore multi-page continuation-token loop (>1000 keys)
  let sim_big = @simstore.SimStore::new(@simstore.SimConfig::aws_default(32U))
  for i in 0..<1500 {
    let k = "big/k-\{i}"
    sim_big.put(k, b"x")
  }
  sim_big.reset_cost()
  let listed = sim_big.list("big/")
  assert_eq(listed.length(), 1500)
  assert_eq(sim_big.cost().lists, 2)
  // ChaosStore PaginationFault + retry_list
  let chaos = @simstore.ChaosStore::new(sim, 33UL)
  chaos.inject_pagination_fault(max_triggers=1)
  assert_eq(chaos.list("p/"), [])
  assert_eq(
    chaos.last_fault(),
    Some(@simstore.InjectedFault::PaginationFault("InvalidContinuationToken")),
  )
  assert_eq(chaos.retry_list("p/", 3), expected)
  cleanup_fs(fs)
}

///|
async test "conformance: TruncatedRangeGet detection & recovery across stores" {
  let mem_chaos = @simstore.ChaosStore::new(@store.MemStore::new(), 41UL)
  let sim_chaos = @simstore.ChaosStore::new(
    @simstore.SimStore::new(@simstore.SimConfig::aws_default(42U)),
    43UL,
  )
  let fs_raw2 = reset_fs_dir("tf_conf_trunc")
  let fs_chaos = @simstore.ChaosStore::new(fs_raw2, 44UL)
  let payload = b"0123456789abcdef"
  mem_chaos.put("blob", payload)
  sim_chaos.put("blob", payload)
  fs_chaos.put("blob", payload)
  // MemStore
  mem_chaos.inject_truncated_range(4, max_triggers=1)
  let m_res = mem_chaos.get_range("blob", 0, 10)
  assert_true(m_res is Some(bs) && bs.length() == 6)
  assert_eq(mem_chaos.retry_get_range("blob", 0, 10, 3), Some(b"0123456789"))
  // SimStore
  sim_chaos.inject_truncated_range(4, max_triggers=1)
  let s_res = sim_chaos.get_range("blob", 0, 10)
  assert_true(s_res is Some(bs) && bs.length() == 6)
  assert_eq(sim_chaos.retry_get_range("blob", 0, 10, 3), Some(b"0123456789"))
  // FsStore
  fs_chaos.inject_truncated_range(4, max_triggers=1)
  let mut caught = false
  try {
    let _ = fs_chaos.get_range_or_raise("blob", 0, 10)
  } catch {
    @core.Truncated(_) => caught = true
    _ => ()
  }
  assert_true(caught)
  assert_eq(fs_chaos.retry_get_range("blob", 0, 10, 3), Some(b"0123456789"))
  cleanup_fs(fs_raw2)
}
