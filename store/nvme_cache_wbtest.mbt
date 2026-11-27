// NvmeBlockCache 白盒测试：命中/未命中、range key 隔离、LRU 淘汰与写/删失效。

///|
extern "C" fn nvme_test_getpid() -> Int = "getpid"

///|
let nvme_test_seq : Ref[Int] = { val: 0 }

///|
fn nvme_temp_dir(tag : String) -> String {
  nvme_test_seq.val += 1
  "/tmp/tf_nvme_cache_\{nvme_test_getpid()}_\{nvme_test_seq.val}_\{tag}"
}

///|
async test "nvme_cache: get hit/miss and range key isolation" {
  let mem = MemStore::new()
  let cache = NvmeBlockCache::new(mem, nvme_temp_dir("hit_range"), 16)
  let payload = @utf8.encode("0123456789abcdef")
  mem.put("ns/seg/0.slab", payload)

  let c0 = mem.cost()
  assert_eq(c0.gets, 0)
  assert_eq(c0.ranged_gets, 0)

  // First get: miss -> fetches from inner and caches on disk
  let g1 = cache.get("ns/seg/0.slab")
  assert_eq(g1, Some(payload))
  assert_eq(mem.cost().gets, 1)

  // Second get: hit -> 0 inner gets
  let g2 = cache.get("ns/seg/0.slab")
  assert_eq(g2, Some(payload))
  assert_eq(mem.cost().gets, 1)

  // Range reads with distinct (offset, len) are isolated from full get and each other
  let r1 = cache.get_range("ns/seg/0.slab", 0, 4)
  let r2 = cache.get_range("ns/seg/0.slab", 4, 4)
  assert_eq(r1, Some(b"0123"))
  assert_eq(r2, Some(b"4567"))
  assert_eq(mem.cost().ranged_gets, 2)

  // Repeat range reads via get_range_many: both hit disk cache -> 0 new ranged_gets
  let rm = cache.get_range_many([
    ("ns/seg/0.slab", 0, 4),
    ("ns/seg/0.slab", 4, 4),
  ])
  assert_eq(rm.length(), 2)
  assert_eq(rm[0], Some(b"0123"))
  assert_eq(rm[1], Some(b"4567"))
  assert_eq(mem.cost().ranged_gets, 2)

  let (hits, misses, _, _, count) = cache.stats()
  assert_eq(hits, 3)
  assert_eq(misses, 3)
  assert_eq(count, 3)
}

///|
async test "nvme_cache: LRU eviction under max_bytes cap" {
  let mem = MemStore::new()
  // Cap at 10 bytes: each 6-byte block fits, two (12B) forces eviction of LRU
  let cache = NvmeBlockCache::new_with_max_bytes(
    mem,
    nvme_temp_dir("evict"),
    10L,
  )
  mem.put("k1", b"aaaaaa")
  mem.put("k2", b"bbbbbb")
  mem.put("k3", b"cccccc")

  // Load k1, then k2 (k1 evicted), then touch k2, then load k3 (k2 evicted)
  assert_eq(cache.get("k1"), Some(b"aaaaaa"))
  assert_eq(cache.get("k2"), Some(b"bbbbbb"))
  // k1 was evicted when k2 was inserted
  let (_, _, ev1, cur1, cnt1) = cache.stats()
  assert_eq(ev1, 1)
  assert_eq(cur1, 6L)
  assert_eq(cnt1, 1)

  // Re-fetch k1 -> evicts k2, misses increases
  assert_eq(cache.get("k1"), Some(b"aaaaaa"))
  assert_eq(mem.cost().gets, 3)
  // k1 is now in cache (hit)
  assert_eq(cache.get("k1"), Some(b"aaaaaa"))
  assert_eq(mem.cost().gets, 3)

  // Touch k3 -> evicts k1
  assert_eq(cache.get("k3"), Some(b"cccccc"))
  assert_eq(mem.cost().gets, 4)
  assert_eq(cache.get("k1"), Some(b"aaaaaa"))
  assert_eq(mem.cost().gets, 5)
}

///|
async test "nvme_cache: put, put_if_match, and delete invalidate cached blocks" {
  let mem = MemStore::new()
  let cache = NvmeBlockCache::new(mem, nvme_temp_dir("invalidate"), 16)
  cache.put("ns/obj", b"v1_payload")

  // Populate both full get and range cache entries
  assert_eq(cache.get("ns/obj"), Some(b"v1_payload"))
  assert_eq(cache.get_range("ns/obj", 0, 2), Some(b"v1"))
  assert_eq(mem.cost().gets, 1)
  assert_eq(mem.cost().ranged_gets, 1)

  // put invalidates both full and range entries
  cache.put("ns/obj", b"v2_payload")
  assert_eq(cache.get("ns/obj"), Some(b"v2_payload"))
  assert_eq(cache.get_range("ns/obj", 0, 2), Some(b"v2"))
  assert_eq(mem.cost().gets, 2)
  assert_eq(mem.cost().ranged_gets, 2)

  // put_if_match invalidates on success
  let ver = cache.head_version("ns/obj")
  let ok = cache.put_if_match("ns/obj", ver, b"v3_payload")
  assert_eq(ok, true)
  assert_eq(cache.get("ns/obj"), Some(b"v3_payload"))
  assert_eq(cache.get_range("ns/obj", 0, 2), Some(b"v3"))
  assert_eq(mem.cost().gets, 3)
  assert_eq(mem.cost().ranged_gets, 3)

  // delete invalidates
  cache.delete("ns/obj")
  assert_eq(cache.get("ns/obj"), None)
  assert_eq(cache.get_range("ns/obj", 0, 2), None)
}

///|
async test "nvme_cache: get_range_many partial hit only forwards misses and merges in order" {
  let mem = MemStore::new()
  let cache = NvmeBlockCache::new(mem, nvme_temp_dir("partial_range"), 16)
  mem.put("seg/a", @utf8.encode("0123456789abcdef"))
  mem.put("seg/b", @utf8.encode("ABCDEFGHIJKLMNOP"))

  // Pre-warm two ranges: (seg/a, 0, 4) and (seg/b, 8, 4)
  assert_eq(cache.get_range("seg/a", 0, 4), Some(b"0123"))
  assert_eq(cache.get_range("seg/b", 8, 4), Some(b"IJKL"))
  assert_eq(mem.cost().ranged_gets, 2)

  // Batch with 2 hits + 2 misses + 1 missing key, interleaved
  let res = cache.get_range_many([
    ("seg/a", 0, 4),
    ("seg/a", 4, 4),
    ("seg/missing", 0, 4),
    ("seg/b", 8, 4),
    ("seg/b", 0, 4),
  ])
  assert_eq(res.length(), 5)
  assert_eq(res[0], Some(b"0123"))
  assert_eq(res[1], Some(b"4567"))
  assert_eq(res[2], None)
  assert_eq(res[3], Some(b"IJKL"))
  assert_eq(res[4], Some(b"ABCD"))

  // Only the 3 misses should have been forwarded to inner.get_range_many
  assert_eq(mem.cost().ranged_gets, 5)

  // Repeating the 4 existing ranges now hits NVMe cache completely -> 0 new ranged_gets
  let res2 = cache.get_range_many([
    ("seg/a", 0, 4),
    ("seg/a", 4, 4),
    ("seg/b", 8, 4),
    ("seg/b", 0, 4),
  ])
  assert_eq(res2, [Some(b"0123"), Some(b"4567"), Some(b"IJKL"), Some(b"ABCD")])
  assert_eq(mem.cost().ranged_gets, 5)
}
