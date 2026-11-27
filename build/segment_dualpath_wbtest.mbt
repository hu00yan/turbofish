///|
/// Whitebox tests for probe-and-fallback dual-path head publishing.

///|
/// Wrapper around `@store.MemStore` that simulates a legacy MinIO backend
/// rejecting conditional `put_if_match` (either by raising 501/unsupported
/// or returning `false` without modifying state).
priv struct LegacyNoCasStore {
  inner : @store.MemStore
  raise_on_cas : Bool
  mut cas_attempts : Int
}

///|
fn LegacyNoCasStore::new(raise_on_cas : Bool) -> LegacyNoCasStore {
  { inner: @store.MemStore::new(), raise_on_cas, cas_attempts: 0 }
}

///|
impl @store.ObjectStore for LegacyNoCasStore with fn get(
  self : LegacyNoCasStore,
  key : String,
) -> Bytes? {
  self.inner.get(key)
}

///|
impl @store.ObjectStore for LegacyNoCasStore with fn put(
  self : LegacyNoCasStore,
  key : String,
  value : Bytes,
) -> Unit {
  self.inner.put(key, value)
}

///|
impl @store.ObjectStore for LegacyNoCasStore with fn put_if_match(
  self : LegacyNoCasStore,
  key : String,
  expected : String?,
  value : Bytes,
) -> Bool {
  let _ = (key, expected, value)
  self.cas_attempts += 1
  if self.raise_on_cas {
    raise @core.Corrupt("501 Not Implemented: conditional put unsupported")
  }
  false
}

///|
impl @store.ObjectStore for LegacyNoCasStore with fn get_range(
  self : LegacyNoCasStore,
  key : String,
  offset : Int,
  len : Int,
) -> Bytes? {
  self.inner.get_range(key, offset, len)
}

///|
impl @store.ObjectStore for LegacyNoCasStore with fn list(
  self : LegacyNoCasStore,
  prefix : String,
) -> Array[String] {
  self.inner.list(prefix)
}

///|
impl @store.ObjectStore for LegacyNoCasStore with fn delete(
  self : LegacyNoCasStore,
  key : String,
) -> Unit {
  self.inner.delete(key)
}

///|
impl @store.ObjectStore for LegacyNoCasStore with fn head_version(
  self : LegacyNoCasStore,
  key : String,
) -> String? {
  self.inner.head_version(key)
}

///|
async test "dualpath: CAS-capable MemStore publishes with 0 LISTs and detects conflicts" {
  let ns = "dp_cas_ok"
  @store.set_cas_fallback(ns, false)
  let mem = @store.MemStore::new()

  // Initial commit: If-None-Match: * on _head_ptr (1 PUT, 0 LISTs)
  publish_head_expect(mem, ns, "", "manifest-0001")
  let s1 = mem.cost()
  assert_eq(s1.lists, 0)
  assert_eq(s1.cas_ok, 1)
  assert_eq(@store.is_cas_fallback(ns), false)

  // Second commit: If-Match on _head_ptr (0 LISTs)
  publish_head_expect(mem, ns, "manifest-0001", "manifest-0002")
  let s2 = mem.cost()
  assert_eq(s2.lists, 0)
  assert_eq(s2.cas_ok, 2)

  // Read head uses _head_ptr directly (0 LISTs)
  assert_eq(@store.read_head(mem, ns, ""), "manifest-0002")
  assert_eq(mem.cost().lists, 0)

  // Concurrent CAS conflict with stale expected_head -> CommitConflict, 0 LISTs
  let mut stale_conflict = false
  try {
    publish_head_expect(mem, ns, "manifest-0001", "manifest-stale")
  } catch {
    @core.CommitConflict(_) => stale_conflict = true
    _ => fail("expected CommitConflict for stale expected_head")
  }
  assert_eq(stale_conflict, true)
  assert_eq(mem.cost().lists, 0)

  // Concurrent initial commit race (expected_head == "" when _head_ptr exists) -> CommitConflict, 0 LISTs
  let mut init_conflict = false
  try {
    publish_head_expect(mem, ns, "", "manifest-race")
  } catch {
    @core.CommitConflict(_) => init_conflict = true
    _ => fail("expected CommitConflict for initial commit race")
  }
  assert_eq(init_conflict, true)
  assert_eq(mem.cost().lists, 0)
  assert_eq(@store.read_head(mem, ns, ""), "manifest-0002")
}

///|
async test "dualpath: legacy store raising 501 on put_if_match falls back to _heads/ + LIST" {
  let ns = "dp_legacy_501"
  @store.set_cas_fallback(ns, false)
  let store = LegacyNoCasStore::new(true)

  // First publish probes put_if_match -> 501 -> records fallback flag & uses _heads/ + LIST
  publish_head_expect(store, ns, "", "manifest-0001")
  assert_eq(@store.is_cas_fallback(ns), true)
  assert_eq(store.cas_attempts >= 1, true)
  assert_eq(store.inner.cost().lists > 0, true)
  assert_eq(@store.read_head(store, ns, ""), "manifest-0001")

  // Subsequent publish skips _head_ptr CAS probe (write_head still calls put_if_match once for _heads/{id})
  let prev_attempts = store.cas_attempts
  publish_head_expect(store, ns, "manifest-0001", "manifest-0002")
  // Only write_head's put_if_match call (1 attempt), no _head_ptr CAS probe
  assert_eq(store.cas_attempts - prev_attempts, 1)
  assert_eq(@store.read_head(store, ns, ""), "manifest-0002")

  // Simulate a fallback writer that wrote _heads/manifest-0003 before updating _head_ptr
  store.inner.put(@store.head_key(ns, "manifest-0003"), b"")
  assert_eq(@store.resolve_head(store, ns, ""), "manifest-0003")
  assert_eq(@store.read_head(store, ns, ""), "manifest-0003")
}

///|
async test "dualpath: legacy store returning false on put_if_match falls back seamlessly" {
  let ns = "dp_legacy_false"
  @store.set_cas_fallback(ns, false)
  let store = LegacyNoCasStore::new(false)
  let cfg = {
    ..BuildConfig::single_copy(ns),
    segment_rows: 4,
    nlist: 2,
    use_f16: false,
  }
  ingest(store, cfg, mkdocs(4, 4, 1UL, 11U))
  assert_eq(@store.is_cas_fallback(ns), true)
  assert_eq(store.inner.cost().lists > 0, true)
  let m1 = head_manifest_of(store, ns)
  assert_eq(m1.num_docs, 4)

  // Second ingest works with fallback flag already set
  ingest(store, cfg, mkdocs(4, 4, 5UL, 12U))
  let m2 = head_manifest_of(store, ns)
  assert_eq(m2.num_docs, 8)
}
