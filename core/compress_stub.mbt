///|
/// 非 native 后端暂不提供 LZ4 C FFI；compress 回退原样返回，decompress 返回 None。
pub fn lz4_compress(src : Bytes) -> Bytes {
  src
}

///|
pub fn lz4_decompress(_src : Bytes, _orig_len : Int) -> Bytes? {
  None
}
