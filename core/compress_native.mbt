// LZ4 块压缩/解压的 native/llvm 后端：通过 C FFI 调用零依赖 C 实现。

///|
extern "C" fn tf_lz4_compress_bound_raw(input_size : Int) -> Int = "tf_lz4_compress_bound"

///|
#borrow(src, dst)
extern "C" fn tf_lz4_compress_raw(
  src : Bytes,
  src_len : Int,
  dst : FixedArray[Byte],
  dst_cap : Int,
) -> Int = "tf_lz4_compress"

///|
#borrow(src, dst)
extern "C" fn tf_lz4_decompress_raw(
  src : Bytes,
  src_len : Int,
  dst : FixedArray[Byte],
  dst_cap : Int,
) -> Int = "tf_lz4_decompress"

///|
pub fn lz4_compress(src : Bytes) -> Bytes {
  let src_len = src.length()
  if src_len == 0 {
    return b""
  }
  let bound = tf_lz4_compress_bound_raw(src_len)
  if bound <= 0 {
    return src
  }
  let dst = FixedArray::make(bound, b'\x00')
  let n = tf_lz4_compress_raw(src, src_len, dst, bound)
  if n < 0 || n > bound {
    return src
  }
  Bytes::makei(n, fn(i) { dst[i] })
}

///|
pub fn lz4_decompress(src : Bytes, orig_len : Int) -> Bytes? {
  if orig_len < 0 {
    return None
  }
  if orig_len == 0 {
    return if src.length() == 0 { Some(b"") } else { None }
  }
  if src.length() == 0 {
    return None
  }
  let dst = FixedArray::make(orig_len, b'\x00')
  let n = tf_lz4_decompress_raw(src, src.length(), dst, orig_len)
  if n != orig_len {
    return None
  }
  Some(Bytes::makei(orig_len, fn(i) { dst[i] }))
}
