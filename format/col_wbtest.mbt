// CLZ4 块压缩与压缩列编解码单元测试。

///|
test "clz4 compressed block roundtrip and ratio" {
  let buf = Buffer()
  for i in 0..<200 {
    buf.write_string_utf8(
      "turbofish vector search cold s3 block compression payload row=\{i % 7}\n",
    )
  }
  let raw = buf.to_bytes()
  let comp = encode_compressed_block(raw)
  // 应触发 CLZ4 压缩且显著减小体积
  assert_eq(comp.length() < raw.length() / 2, true)
  assert_eq(comp[0], b'C')
  assert_eq(comp[1], b'L')
  assert_eq(comp[2], b'Z')
  assert_eq(comp[3], b'4')
  let dec = decode_compressed_block(comp)
  assert_eq(dec, raw)
}

///|
test "clz4 incompressible data falls back to raw" {
  // 伪随机字节流不可压缩，应回退为原始字节
  let mut state : UInt = 0x12345678U
  let raw = Bytes::makei(256, fn(_i) {
    state = state * 1664525U + 1013904223U
    ((state >> 24) & 0xFFU).to_byte()
  })
  let out = encode_compressed_block(raw)
  assert_eq(out, raw)
  let dec = decode_compressed_block(out)
  assert_eq(dec, raw)
}

///|
test "clz4 corrupt and truncated payloads rejected" {
  // 1. 截断的 CLZ4 头（< 8 字节）
  let trunc_hdr = b"CLZ4\x10\x00"
  let mut got_err = false
  try {
    let _ = decode_compressed_block(trunc_hdr)
  } catch {
    @core.Truncated(_) => got_err = true
    _ => ()
  }
  assert_eq(got_err, true)

  // 2. 截断的 LZ4 负载（声明 orig_len=100 但负载被截断）
  let buf = Buffer()
  for _ in 0..<100 {
    buf.write_string_utf8("abcdefghij")
  }
  let comp = encode_compressed_block(buf.to_bytes())
  let trunc_payload = Bytes::makei(comp.length() / 2, fn(i) { comp[i] })
  let mut got_corrupt = false
  try {
    let _ = decode_compressed_block(trunc_payload)
  } catch {
    @core.Corrupt(_) => got_corrupt = true
    _ => ()
  }
  assert_eq(got_corrupt, true)

  // 3. 损坏的偏移量（offset = 0）
  let bad_off = b"CLZ4\x08\x00\x00\x00\x10a\x00\x00"
  let mut got_bad_off = false
  try {
    let _ = decode_compressed_block(bad_off)
  } catch {
    @core.Corrupt(_) => got_bad_off = true
    _ => ()
  }
  assert_eq(got_bad_off, true)

  // 4. 负 orig_len（> 0x7FFFFFFF）
  let bad_len = b"CLZ4\xFF\xFF\xFF\xFF\x00"
  let mut got_bad_len = false
  try {
    let _ = decode_compressed_block(bad_len)
  } catch {
    @core.Corrupt(_) => got_bad_len = true
    _ => ()
  }
  assert_eq(got_bad_len, true)
}

///|
test "compressed text column roundtrip and backward compatibility" {
  let texts : Array[String] = []
  for i in 0..<120 {
    texts.push("repeated-document-body-chunk-\{i % 5}-with-utf8-中文内容")
  }
  let plain_raw = encode_col_str_plain(texts)
  let plain_comp = encode_col_str_plain(texts, compress=true)
  assert_eq(plain_comp.length() < plain_raw.length(), true)
  match decode_col(plain_comp) {
    ColStr(arr) => assert_eq(arr, texts)
    _ => fail("expected ColStr from compressed plain col")
  }
  // 未压缩旧格式仍可正常解码
  match decode_col(plain_raw) {
    ColStr(arr) => assert_eq(arr, texts)
    _ => fail("expected ColStr from uncompressed plain col")
  }

  // encode_col(..., compress=true) 与 decode_col / decode_col_dict 兼容
  let col_comp = encode_col(ColStr(texts), compress=true)
  match decode_col(col_comp) {
    ColStr(arr) => assert_eq(arr, texts)
    _ => fail("expected ColStr from compressed dict col")
  }
  let (dict, codes) = decode_col_dict(col_comp)
  assert_eq(dict.length(), 5)
  assert_eq(codes.length(), 120)
}

///|
test "compressed u64 column delta+clz4 roundtrip, ratio, and backward compatibility" {
  let ids : Array[UInt64] = Array(capacity=500)
  for i in 0..<500 {
    ids.push((i + 1).to_uint64())
  }
  let raw = encode_col_u64(ids)
  let comp = encode_col_u64(ids, compress=true)
  // 顺序 ID 经 delta+CLZ4 压缩后应显著小于原始大小（>10x 压缩率）
  assert_eq(comp.length() < raw.length() / 10, true)
  match decode_col(comp) {
    ColU64(arr) => assert_eq(arr, ids)
    _ => fail("expected ColU64 from compressed col")
  }
  // 向后兼容：未压缩旧格式仍可正常解码
  match decode_col(raw) {
    ColU64(arr) => assert_eq(arr, ids)
    _ => fail("expected ColU64 from uncompressed col")
  }
  // 边界情况：空列、单值、极大值跳变、递减与伪随机不可压缩值
  let edge_cases : Array[Array[UInt64]] = [
    [],
    [42UL],
    [0UL, 0xFFFFFFFFFFFFFFFFUL, 1UL, 0x8000000000000000UL, 0UL],
    [1000UL, 999UL, 998UL, 500UL, 0UL],
  ]
  for tc in edge_cases {
    let enc = encode_col_u64(tc, compress=true)
    match decode_col(enc) {
      ColU64(arr) => assert_eq(arr, tc)
      _ => fail("expected ColU64 on edge case")
    }
  }
  let mut state : UInt64 = 0x9E3779B97F4A7C15UL
  let rand_ids : Array[UInt64] = Array(capacity=64)
  for _ in 0..<64 {
    state = state * 6364136223846793005UL + 1442695040888963407UL
    rand_ids.push(state)
  }
  let rand_raw = encode_col_u64(rand_ids)
  let rand_comp = encode_col_u64(rand_ids, compress=true)
  assert_eq(rand_comp.length() <= rand_raw.length(), true)
  match decode_col(rand_comp) {
    ColU64(arr) => assert_eq(arr, rand_ids)
    _ => fail("expected ColU64 on random ids")
  }
}

///|
test "compressed i64 column delta+clz4 roundtrip, ratio, and backward compatibility" {
  let tss : Array[Int64] = Array(capacity=500)
  for i in 0..<500 {
    tss.push(1700000000L + i.to_int64() * 10L)
  }
  let raw = encode_col_i64(tss)
  let comp = encode_col_i64(tss, compress=true)
  assert_eq(comp.length() < raw.length() / 10, true)
  match decode_col(comp) {
    ColI64(arr) => assert_eq(arr, tss)
    _ => fail("expected ColI64 from compressed col")
  }
  match decode_col(raw) {
    ColI64(arr) => assert_eq(arr, tss)
    _ => fail("expected ColI64 from uncompressed col")
  }
  // 边界情况：空列、负数、极值跳变
  let edge_cases : Array[Array[Int64]] = [
    [],
    [-1L],
    [-9223372036854775808L, 9223372036854775807L, 0L, -123456789L],
    [1700000100L, 1700000090L, 1700000095L, 1700000000L],
  ]
  for tc in edge_cases {
    let enc = encode_col_i64(tc, compress=true)
    match decode_col(enc) {
      ColI64(arr) => assert_eq(arr, tc)
      _ => fail("expected ColI64 on edge case")
    }
  }
}

///|
test "compressed u32 column clz4 roundtrip and ratio" {
  let dlens : Array[Int] = Array(capacity=200)
  for i in 0..<200 {
    dlens.push(10 + i % 4)
  }
  let raw = encode_col(ColU32(dlens))
  let comp = encode_col(ColU32(dlens), compress=true)
  assert_eq(comp.length() < raw.length() / 2, true)
  match decode_col(comp) {
    ColU32(arr) => assert_eq(arr, dlens)
    _ => fail("expected ColU32 from compressed col")
  }
  match decode_col(raw) {
    ColU32(arr) => assert_eq(arr, dlens)
    _ => fail("expected ColU32 from uncompressed col")
  }
}
