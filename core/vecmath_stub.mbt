// 非 native 后端（js/wasm/wasm-gc）的纯 MoonBit 批量向量评分桩。

///|
fn read_f32_le_stub(b : Bytes, off : Int) -> Double {
  let u = b[off].to_uint() |
    (b[off + 1].to_uint() << 8) |
    (b[off + 2].to_uint() << 16) |
    (b[off + 3].to_uint() << 24)
  Float::reinterpret_from_uint(u).to_double()
}

///|
fn dot_f32_batch_impl(
  query : Bytes,
  query_off_bytes : Int,
  vecs : Bytes,
  vecs_off_bytes : Int,
  dim : Int,
  n : Int,
  out : FixedArray[Double],
) -> Unit {
  if n <= 0 {
    return
  }
  if dim <= 0 {
    for i in 0..<n {
      out[i] = 0.0
    }
    return
  }
  let stride = dim * 4
  for i in 0..<n {
    let base = vecs_off_bytes + i * stride
    let mut s = 0.0
    for k in 0..<dim {
      s = s +
        read_f32_le_stub(query, query_off_bytes + k * 4) *
        read_f32_le_stub(vecs, base + k * 4)
    }
    out[i] = s
  }
}

///|
fn l2sq_f32_batch_impl(
  query : Bytes,
  query_off_bytes : Int,
  vecs : Bytes,
  vecs_off_bytes : Int,
  dim : Int,
  n : Int,
  out : FixedArray[Double],
) -> Unit {
  if n <= 0 {
    return
  }
  if dim <= 0 {
    for i in 0..<n {
      out[i] = 0.0
    }
    return
  }
  let stride = dim * 4
  for i in 0..<n {
    let base = vecs_off_bytes + i * stride
    let mut s = 0.0
    for k in 0..<dim {
      let d = read_f32_le_stub(query, query_off_bytes + k * 4) -
        read_f32_le_stub(vecs, base + k * 4)
      s = s + d * d
    }
    out[i] = s
  }
}

///|
fn cosine_f32_batch_impl(
  query : Bytes,
  query_off_bytes : Int,
  vecs : Bytes,
  vecs_off_bytes : Int,
  dim : Int,
  n : Int,
  out : FixedArray[Double],
) -> Unit {
  if n <= 0 {
    return
  }
  if dim <= 0 {
    for i in 0..<n {
      out[i] = 1.0
    }
    return
  }
  let mut qn2 = 0.0
  for k in 0..<dim {
    let qv = read_f32_le_stub(query, query_off_bytes + k * 4)
    qn2 = qn2 + qv * qv
  }
  let qn = qn2.sqrt()
  if qn == 0.0 {
    for i in 0..<n {
      out[i] = 1.0
    }
    return
  }
  let stride = dim * 4
  for i in 0..<n {
    let base = vecs_off_bytes + i * stride
    let mut dot = 0.0
    let mut vn2 = 0.0
    for k in 0..<dim {
      let qv = read_f32_le_stub(query, query_off_bytes + k * 4)
      let vv = read_f32_le_stub(vecs, base + k * 4)
      dot = dot + qv * vv
      vn2 = vn2 + vv * vv
    }
    let vn = vn2.sqrt()
    out[i] = if vn == 0.0 { 1.0 } else { 1.0 - dot / (qn * vn) }
  }
}
