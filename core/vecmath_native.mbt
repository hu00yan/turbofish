// 批量向量评分的 native/llvm 后端：通过 C FFI 调用 NEON/AVX2 SIMD 内核。

///|
#borrow(query, vecs, out)
extern "C" fn tf_dot_f32_batch_raw(
  query : Bytes,
  query_off_bytes : Int,
  vecs : Bytes,
  vecs_off_bytes : Int,
  dim : Int,
  n : Int,
  out : FixedArray[Double],
) -> Unit = "tf_dot_f32_batch"

///|
#borrow(query, vecs, out)
extern "C" fn tf_l2sq_f32_batch_raw(
  query : Bytes,
  query_off_bytes : Int,
  vecs : Bytes,
  vecs_off_bytes : Int,
  dim : Int,
  n : Int,
  out : FixedArray[Double],
) -> Unit = "tf_l2sq_f32_batch"

///|
#borrow(query, vecs, out)
extern "C" fn tf_cosine_f32_batch_raw(
  query : Bytes,
  query_off_bytes : Int,
  vecs : Bytes,
  vecs_off_bytes : Int,
  dim : Int,
  n : Int,
  out : FixedArray[Double],
) -> Unit = "tf_cosine_f32_batch"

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
  tf_dot_f32_batch_raw(query, query_off_bytes, vecs, vecs_off_bytes, dim, n, out)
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
  tf_l2sq_f32_batch_raw(
    query,
    query_off_bytes,
    vecs,
    vecs_off_bytes,
    dim,
    n,
    out,
  )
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
  tf_cosine_f32_batch_raw(
    query,
    query_off_bytes,
    vecs,
    vecs_off_bytes,
    dim,
    n,
    out,
  )
}
