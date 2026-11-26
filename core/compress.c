/* core/compress.c -- Zero-dependency LZ4-compatible block compressor/decompressor. */

#include <stddef.h>
#include <stdint.h>
#include <string.h>

#define TF_LZ4_MINMATCH 4
#define TF_LZ4_MFLIMIT 12
#define TF_LZ4_LASTLITERALS 5
#define TF_LZ4_MIN_LENGTH (TF_LZ4_MFLIMIT + 1)
#define TF_LZ4_MAX_DISTANCE 65535
#define TF_LZ4_HASH_LOG 12
#define TF_LZ4_HASH_SIZE (1 << TF_LZ4_HASH_LOG)
#define TF_LZ4_MAX_INPUT_SIZE 0x7E000000

static inline uint32_t tf_read_u32(const uint8_t *p) {
  uint32_t v;
  memcpy(&v, p, sizeof(v));
  return v;
}

static inline uint32_t tf_lz4_hash(const uint8_t *p) {
  return (tf_read_u32(p) * 2654435761U) >> (32 - TF_LZ4_HASH_LOG);
}

static inline int tf_write_len(uint8_t **op_ptr, const uint8_t *oend, int32_t len) {
  uint8_t *op = *op_ptr;
  while (len >= 255) {
    if (op >= oend) return -1;
    *op++ = 255;
    len -= 255;
  }
  if (op >= oend) return -1;
  *op++ = (uint8_t)len;
  *op_ptr = op;
  return 0;
}

int32_t tf_lz4_compress_bound(int32_t input_size) {
  if (input_size < 0 || input_size > TF_LZ4_MAX_INPUT_SIZE) {
    return 0;
  }
  return input_size + (input_size / 255) + 16;
}

int32_t tf_lz4_compress(
  const uint8_t *src,
  int32_t src_len,
  uint8_t *dst,
  int32_t dst_cap
) {
  if (src_len == 0) {
    return 0;
  }
  if (src == NULL || dst == NULL || src_len < 0 || dst_cap < 0) {
    return -1;
  }
  if (src_len > TF_LZ4_MAX_INPUT_SIZE) {
    return -1;
  }

  uint8_t *op = dst;
  const uint8_t *const oend = dst + dst_cap;
  int32_t anchor = 0;

  if (src_len >= TF_LZ4_MIN_LENGTH) {
    int32_t htable[TF_LZ4_HASH_SIZE];
    for (int i = 0; i < TF_LZ4_HASH_SIZE; i++) {
      htable[i] = -1;
    }

    const int32_t mflimit = src_len - TF_LZ4_MFLIMIT;
    const int32_t matchlimit = src_len - TF_LZ4_LASTLITERALS;

    htable[tf_lz4_hash(src)] = 0;
    int32_t pos = 1;

    while (pos <= mflimit) {
      int32_t ref = -1;
      uint32_t search_nb = 64;
      int32_t step = 1;

      while (1) {
        if (pos > mflimit) {
          goto emit_last_literals;
        }
        uint32_t h = tf_lz4_hash(src + pos);
        ref = htable[h];
        htable[h] = pos;
        if (ref >= 0 && (pos - ref) <= TF_LZ4_MAX_DISTANCE &&
            tf_read_u32(src + ref) == tf_read_u32(src + pos)) {
          break;
        }
        pos += step;
        step = (int32_t)(search_nb >> 6);
        search_nb++;
      }

      while (pos > anchor && ref > 0 && src[pos - 1] == src[ref - 1]) {
        pos--;
        ref--;
      }

      int32_t lit_len = pos - anchor;
      if (op >= oend) return -1;
      uint8_t *token_ptr = op++;
      if (lit_len >= 15) {
        *token_ptr = (uint8_t)(15 << 4);
        if (tf_write_len(&op, oend, lit_len - 15) < 0) return -1;
      } else {
        *token_ptr = (uint8_t)(lit_len << 4);
      }
      if (lit_len > 0) {
        if (lit_len > (int32_t)(oend - op)) return -1;
        memcpy(op, src + anchor, (size_t)lit_len);
        op += lit_len;
      }

      while (1) {
        uint32_t offset = (uint32_t)(pos - ref);
        if ((int32_t)(oend - op) < 2) return -1;
        op[0] = (uint8_t)(offset & 0xFF);
        op[1] = (uint8_t)((offset >> 8) & 0xFF);
        op += 2;

        int32_t mlen = 0;
        while (pos + TF_LZ4_MINMATCH + mlen < matchlimit &&
               src[pos + TF_LZ4_MINMATCH + mlen] == src[ref + TF_LZ4_MINMATCH + mlen]) {
          mlen++;
        }
        pos += TF_LZ4_MINMATCH + mlen;

        if (mlen >= 15) {
          *token_ptr |= 15;
          if (tf_write_len(&op, oend, mlen - 15) < 0) return -1;
        } else {
          *token_ptr |= (uint8_t)mlen;
        }

        anchor = pos;
        if (pos > mflimit) {
          goto emit_last_literals;
        }

        htable[tf_lz4_hash(src + pos - 2)] = pos - 2;
        uint32_t h = tf_lz4_hash(src + pos);
        ref = htable[h];
        htable[h] = pos;
        if (ref >= 0 && (pos - ref) <= TF_LZ4_MAX_DISTANCE &&
            tf_read_u32(src + ref) == tf_read_u32(src + pos)) {
          if (op >= oend) return -1;
          token_ptr = op++;
          *token_ptr = 0;
          continue;
        }
        pos++;
        break;
      }
    }
  }

emit_last_literals:
  {
    int32_t last_run = src_len - anchor;
    if (op >= oend) return -1;
    uint8_t *token_ptr = op++;
    if (last_run >= 15) {
      *token_ptr = (uint8_t)(15 << 4);
      if (tf_write_len(&op, oend, last_run - 15) < 0) return -1;
    } else {
      *token_ptr = (uint8_t)(last_run << 4);
    }
    if (last_run > 0) {
      if (last_run > (int32_t)(oend - op)) return -1;
      memcpy(op, src + anchor, (size_t)last_run);
      op += last_run;
    }
  }

  return (int32_t)(op - dst);
}

int32_t tf_lz4_decompress(
  const uint8_t *src,
  int32_t src_len,
  uint8_t *dst,
  int32_t dst_cap
) {
  if (src_len < 0 || dst_cap < 0) {
    return -1;
  }
  if (src_len == 0) {
    return 0;
  }
  if (src == NULL || dst == NULL) {
    return -1;
  }

  const uint8_t *ip = src;
  const uint8_t *const iend = src + src_len;
  uint8_t *op = dst;
  const uint8_t *const oend = dst + dst_cap;

  while (ip < iend) {
    uint8_t token = *ip++;
    size_t lit_len = (size_t)(token >> 4);

    if (lit_len == 15) {
      uint8_t s;
      do {
        if (ip >= iend) return -1;
        s = *ip++;
        if (lit_len > (size_t)(oend - op)) return -1;
        lit_len += s;
      } while (s == 255);
    }

    if (lit_len > (size_t)(iend - ip) || lit_len > (size_t)(oend - op)) {
      return -1;
    }
    if (lit_len > 0) {
      memcpy(op, ip, lit_len);
      ip += lit_len;
      op += lit_len;
    }

    if (ip >= iend) {
      break;
    }

    if ((size_t)(iend - ip) < 2) {
      return -1;
    }
    size_t offset = (size_t)ip[0] | ((size_t)ip[1] << 8);
    ip += 2;
    if (offset == 0 || offset > (size_t)(op - dst)) {
      return -1;
    }

    size_t match_len = (size_t)(token & 0x0F) + TF_LZ4_MINMATCH;
    if ((token & 0x0F) == 15) {
      uint8_t s;
      do {
        if (ip >= iend) return -1;
        s = *ip++;
        if (match_len > (size_t)(oend - op)) return -1;
        match_len += s;
      } while (s == 255);
    }

    if (match_len > (size_t)(oend - op)) {
      return -1;
    }

    const uint8_t *match = op - offset;
    if (offset >= match_len) {
      memcpy(op, match, match_len);
      op += match_len;
    } else {
      for (size_t i = 0; i < match_len; i++) {
        op[i] = match[i];
      }
      op += match_len;
    }
  }

  return (int32_t)(op - dst);
}
