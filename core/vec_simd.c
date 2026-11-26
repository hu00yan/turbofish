/* core/vec_simd.c —— 批量向量评分 SIMD C 内核（NEON / AVX2+FMA / 标量回退）。
 *
 * 所有输入均为小端 IEEE-754 float32 的扁平字节缓冲（Bytes / FixedArray[Byte]），
 * offset 以字节为单位，不要求 16/32 字节对齐。一次 FFI 调用评分 N 个候选向量。
 */

#include <math.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>

static inline float tf_read_f32(const uint8_t *p) {
  float v;
  memcpy(&v, p, sizeof(float));
  return v;
}

#if defined(__ARM_NEON) || defined(__ARM_NEON__)
#include <arm_neon.h>

static inline float tf_neon_hsum_f32(float32x4_t v) {
#if defined(__aarch64__)
  return vaddvq_f32(v);
#else
  float32x2_t low = vget_low_f32(v);
  float32x2_t high = vget_high_f32(v);
  float32x2_t sum = vadd_f32(low, high);
  sum = vpadd_f32(sum, sum);
  return vget_lane_f32(sum, 0);
#endif
}

static inline double tf_dot_f32_one(
  const uint8_t *a,
  const uint8_t *b,
  int32_t dim
) {
  float32x4_t acc0 = vdupq_n_f32(0.0f);
  float32x4_t acc1 = vdupq_n_f32(0.0f);
  float32x4_t acc2 = vdupq_n_f32(0.0f);
  float32x4_t acc3 = vdupq_n_f32(0.0f);
  int32_t i = 0;
  for (; i + 16 <= dim; i += 16) {
    const float *pa = (const float *)(const void *)(a + (size_t)i * 4);
    const float *pb = (const float *)(const void *)(b + (size_t)i * 4);
    float32x4_t a0 = vld1q_f32(pa);
    float32x4_t b0 = vld1q_f32(pb);
    float32x4_t a1 = vld1q_f32(pa + 4);
    float32x4_t b1 = vld1q_f32(pb + 4);
    float32x4_t a2 = vld1q_f32(pa + 8);
    float32x4_t b2 = vld1q_f32(pb + 8);
    float32x4_t a3 = vld1q_f32(pa + 12);
    float32x4_t b3 = vld1q_f32(pb + 12);
#if defined(__aarch64__)
    acc0 = vfmaq_f32(acc0, a0, b0);
    acc1 = vfmaq_f32(acc1, a1, b1);
    acc2 = vfmaq_f32(acc2, a2, b2);
    acc3 = vfmaq_f32(acc3, a3, b3);
#else
    acc0 = vmlaq_f32(acc0, a0, b0);
    acc1 = vmlaq_f32(acc1, a1, b1);
    acc2 = vmlaq_f32(acc2, a2, b2);
    acc3 = vmlaq_f32(acc3, a3, b3);
#endif
  }
  float32x4_t acc = vaddq_f32(vaddq_f32(acc0, acc1), vaddq_f32(acc2, acc3));
  for (; i + 4 <= dim; i += 4) {
    float32x4_t va = vld1q_f32((const float *)(const void *)(a + (size_t)i * 4));
    float32x4_t vb = vld1q_f32((const float *)(const void *)(b + (size_t)i * 4));
#if defined(__aarch64__)
    acc = vfmaq_f32(acc, va, vb);
#else
    acc = vmlaq_f32(acc, va, vb);
#endif
  }
  double sum = (double)tf_neon_hsum_f32(acc);
  for (; i < dim; i++) {
    sum += (double)tf_read_f32(a + (size_t)i * 4) *
           (double)tf_read_f32(b + (size_t)i * 4);
  }
  return sum;
}

static inline double tf_l2sq_f32_one(
  const uint8_t *a,
  const uint8_t *b,
  int32_t dim
) {
  float32x4_t acc0 = vdupq_n_f32(0.0f);
  float32x4_t acc1 = vdupq_n_f32(0.0f);
  float32x4_t acc2 = vdupq_n_f32(0.0f);
  float32x4_t acc3 = vdupq_n_f32(0.0f);
  int32_t i = 0;
  for (; i + 16 <= dim; i += 16) {
    const float *pa = (const float *)(const void *)(a + (size_t)i * 4);
    const float *pb = (const float *)(const void *)(b + (size_t)i * 4);
    float32x4_t d0 = vsubq_f32(vld1q_f32(pa), vld1q_f32(pb));
    float32x4_t d1 = vsubq_f32(vld1q_f32(pa + 4), vld1q_f32(pb + 4));
    float32x4_t d2 = vsubq_f32(vld1q_f32(pa + 8), vld1q_f32(pb + 8));
    float32x4_t d3 = vsubq_f32(vld1q_f32(pa + 12), vld1q_f32(pb + 12));
#if defined(__aarch64__)
    acc0 = vfmaq_f32(acc0, d0, d0);
    acc1 = vfmaq_f32(acc1, d1, d1);
    acc2 = vfmaq_f32(acc2, d2, d2);
    acc3 = vfmaq_f32(acc3, d3, d3);
#else
    acc0 = vmlaq_f32(acc0, d0, d0);
    acc1 = vmlaq_f32(acc1, d1, d1);
    acc2 = vmlaq_f32(acc2, d2, d2);
    acc3 = vmlaq_f32(acc3, d3, d3);
#endif
  }
  float32x4_t acc = vaddq_f32(vaddq_f32(acc0, acc1), vaddq_f32(acc2, acc3));
  for (; i + 4 <= dim; i += 4) {
    float32x4_t d = vsubq_f32(
      vld1q_f32((const float *)(const void *)(a + (size_t)i * 4)),
      vld1q_f32((const float *)(const void *)(b + (size_t)i * 4))
    );
#if defined(__aarch64__)
    acc = vfmaq_f32(acc, d, d);
#else
    acc = vmlaq_f32(acc, d, d);
#endif
  }
  double sum = (double)tf_neon_hsum_f32(acc);
  for (; i < dim; i++) {
    double d = (double)tf_read_f32(a + (size_t)i * 4) -
               (double)tf_read_f32(b + (size_t)i * 4);
    sum += d * d;
  }
  return sum;
}

static inline void tf_dot_and_normsq_f32_one(
  const uint8_t *a,
  const uint8_t *b,
  int32_t dim,
  double *out_dot,
  double *out_nb2
) {
  float32x4_t d0 = vdupq_n_f32(0.0f);
  float32x4_t d1 = vdupq_n_f32(0.0f);
  float32x4_t n0 = vdupq_n_f32(0.0f);
  float32x4_t n1 = vdupq_n_f32(0.0f);
  int32_t i = 0;
  for (; i + 8 <= dim; i += 8) {
    const float *pa = (const float *)(const void *)(a + (size_t)i * 4);
    const float *pb = (const float *)(const void *)(b + (size_t)i * 4);
    float32x4_t a0 = vld1q_f32(pa);
    float32x4_t b0 = vld1q_f32(pb);
    float32x4_t a1 = vld1q_f32(pa + 4);
    float32x4_t b1 = vld1q_f32(pb + 4);
#if defined(__aarch64__)
    d0 = vfmaq_f32(d0, a0, b0);
    d1 = vfmaq_f32(d1, a1, b1);
    n0 = vfmaq_f32(n0, b0, b0);
    n1 = vfmaq_f32(n1, b1, b1);
#else
    d0 = vmlaq_f32(d0, a0, b0);
    d1 = vmlaq_f32(d1, a1, b1);
    n0 = vmlaq_f32(n0, b0, b0);
    n1 = vmlaq_f32(n1, b1, b1);
#endif
  }
  float32x4_t dacc = vaddq_f32(d0, d1);
  float32x4_t nacc = vaddq_f32(n0, n1);
  for (; i + 4 <= dim; i += 4) {
    float32x4_t va = vld1q_f32((const float *)(const void *)(a + (size_t)i * 4));
    float32x4_t vb = vld1q_f32((const float *)(const void *)(b + (size_t)i * 4));
#if defined(__aarch64__)
    dacc = vfmaq_f32(dacc, va, vb);
    nacc = vfmaq_f32(nacc, vb, vb);
#else
    dacc = vmlaq_f32(dacc, va, vb);
    nacc = vmlaq_f32(nacc, vb, vb);
#endif
  }
  double dot = (double)tf_neon_hsum_f32(dacc);
  double nb2 = (double)tf_neon_hsum_f32(nacc);
  for (; i < dim; i++) {
    double av = (double)tf_read_f32(a + (size_t)i * 4);
    double bv = (double)tf_read_f32(b + (size_t)i * 4);
    dot += av * bv;
    nb2 += bv * bv;
  }
  *out_dot = dot;
  *out_nb2 = nb2;
}

#elif defined(__AVX2__)
#include <immintrin.h>

static inline float tf_avx2_hsum_f32(__m256 v) {
  __m128 lo = _mm256_castps256_ps128(v);
  __m128 hi = _mm256_extractf128_ps(v, 1);
  __m128 sum = _mm_add_ps(lo, hi);
  sum = _mm_hadd_ps(sum, sum);
  sum = _mm_hadd_ps(sum, sum);
  return _mm_cvtss_f32(sum);
}

static inline double tf_dot_f32_one(
  const uint8_t *a,
  const uint8_t *b,
  int32_t dim
) {
  __m256 acc0 = _mm256_setzero_ps();
  __m256 acc1 = _mm256_setzero_ps();
  __m256 acc2 = _mm256_setzero_ps();
  __m256 acc3 = _mm256_setzero_ps();
  int32_t i = 0;
  for (; i + 32 <= dim; i += 32) {
    const float *pa = (const float *)(const void *)(a + (size_t)i * 4);
    const float *pb = (const float *)(const void *)(b + (size_t)i * 4);
    __m256 a0 = _mm256_loadu_ps(pa);
    __m256 b0 = _mm256_loadu_ps(pb);
    __m256 a1 = _mm256_loadu_ps(pa + 8);
    __m256 b1 = _mm256_loadu_ps(pb + 8);
    __m256 a2 = _mm256_loadu_ps(pa + 16);
    __m256 b2 = _mm256_loadu_ps(pb + 16);
    __m256 a3 = _mm256_loadu_ps(pa + 24);
    __m256 b3 = _mm256_loadu_ps(pb + 24);
#ifdef __FMA__
    acc0 = _mm256_fmadd_ps(a0, b0, acc0);
    acc1 = _mm256_fmadd_ps(a1, b1, acc1);
    acc2 = _mm256_fmadd_ps(a2, b2, acc2);
    acc3 = _mm256_fmadd_ps(a3, b3, acc3);
#else
    acc0 = _mm256_add_ps(acc0, _mm256_mul_ps(a0, b0));
    acc1 = _mm256_add_ps(acc1, _mm256_mul_ps(a1, b1));
    acc2 = _mm256_add_ps(acc2, _mm256_mul_ps(a2, b2));
    acc3 = _mm256_add_ps(acc3, _mm256_mul_ps(a3, b3));
#endif
  }
  __m256 acc = _mm256_add_ps(_mm256_add_ps(acc0, acc1), _mm256_add_ps(acc2, acc3));
  for (; i + 8 <= dim; i += 8) {
    __m256 va = _mm256_loadu_ps((const float *)(const void *)(a + (size_t)i * 4));
    __m256 vb = _mm256_loadu_ps((const float *)(const void *)(b + (size_t)i * 4));
#ifdef __FMA__
    acc = _mm256_fmadd_ps(va, vb, acc);
#else
    acc = _mm256_add_ps(acc, _mm256_mul_ps(va, vb));
#endif
  }
  double sum = (double)tf_avx2_hsum_f32(acc);
  for (; i < dim; i++) {
    sum += (double)tf_read_f32(a + (size_t)i * 4) *
           (double)tf_read_f32(b + (size_t)i * 4);
  }
  return sum;
}

static inline double tf_l2sq_f32_one(
  const uint8_t *a,
  const uint8_t *b,
  int32_t dim
) {
  __m256 acc0 = _mm256_setzero_ps();
  __m256 acc1 = _mm256_setzero_ps();
  __m256 acc2 = _mm256_setzero_ps();
  __m256 acc3 = _mm256_setzero_ps();
  int32_t i = 0;
  for (; i + 32 <= dim; i += 32) {
    const float *pa = (const float *)(const void *)(a + (size_t)i * 4);
    const float *pb = (const float *)(const void *)(b + (size_t)i * 4);
    __m256 d0 = _mm256_sub_ps(_mm256_loadu_ps(pa), _mm256_loadu_ps(pb));
    __m256 d1 = _mm256_sub_ps(_mm256_loadu_ps(pa + 8), _mm256_loadu_ps(pb + 8));
    __m256 d2 = _mm256_sub_ps(_mm256_loadu_ps(pa + 16), _mm256_loadu_ps(pb + 16));
    __m256 d3 = _mm256_sub_ps(_mm256_loadu_ps(pa + 24), _mm256_loadu_ps(pb + 24));
#ifdef __FMA__
    acc0 = _mm256_fmadd_ps(d0, d0, acc0);
    acc1 = _mm256_fmadd_ps(d1, d1, acc1);
    acc2 = _mm256_fmadd_ps(d2, d2, acc2);
    acc3 = _mm256_fmadd_ps(d3, d3, acc3);
#else
    acc0 = _mm256_add_ps(acc0, _mm256_mul_ps(d0, d0));
    acc1 = _mm256_add_ps(acc1, _mm256_mul_ps(d1, d1));
    acc2 = _mm256_add_ps(acc2, _mm256_mul_ps(d2, d2));
    acc3 = _mm256_add_ps(acc3, _mm256_mul_ps(d3, d3));
#endif
  }
  __m256 acc = _mm256_add_ps(_mm256_add_ps(acc0, acc1), _mm256_add_ps(acc2, acc3));
  for (; i + 8 <= dim; i += 8) {
    __m256 d = _mm256_sub_ps(
      _mm256_loadu_ps((const float *)(const void *)(a + (size_t)i * 4)),
      _mm256_loadu_ps((const float *)(const void *)(b + (size_t)i * 4))
    );
#ifdef __FMA__
    acc = _mm256_fmadd_ps(d, d, acc);
#else
    acc = _mm256_add_ps(acc, _mm256_mul_ps(d, d));
#endif
  }
  double sum = (double)tf_avx2_hsum_f32(acc);
  for (; i < dim; i++) {
    double d = (double)tf_read_f32(a + (size_t)i * 4) -
               (double)tf_read_f32(b + (size_t)i * 4);
    sum += d * d;
  }
  return sum;
}

static inline void tf_dot_and_normsq_f32_one(
  const uint8_t *a,
  const uint8_t *b,
  int32_t dim,
  double *out_dot,
  double *out_nb2
) {
  __m256 d0 = _mm256_setzero_ps();
  __m256 d1 = _mm256_setzero_ps();
  __m256 n0 = _mm256_setzero_ps();
  __m256 n1 = _mm256_setzero_ps();
  int32_t i = 0;
  for (; i + 16 <= dim; i += 16) {
    const float *pa = (const float *)(const void *)(a + (size_t)i * 4);
    const float *pb = (const float *)(const void *)(b + (size_t)i * 4);
    __m256 a0 = _mm256_loadu_ps(pa);
    __m256 b0 = _mm256_loadu_ps(pb);
    __m256 a1 = _mm256_loadu_ps(pa + 8);
    __m256 b1 = _mm256_loadu_ps(pb + 8);
#ifdef __FMA__
    d0 = _mm256_fmadd_ps(a0, b0, d0);
    d1 = _mm256_fmadd_ps(a1, b1, d1);
    n0 = _mm256_fmadd_ps(b0, b0, n0);
    n1 = _mm256_fmadd_ps(b1, b1, n1);
#else
    d0 = _mm256_add_ps(d0, _mm256_mul_ps(a0, b0));
    d1 = _mm256_add_ps(d1, _mm256_mul_ps(a1, b1));
    n0 = _mm256_add_ps(n0, _mm256_mul_ps(b0, b0));
    n1 = _mm256_add_ps(n1, _mm256_mul_ps(b1, b1));
#endif
  }
  __m256 dacc = _mm256_add_ps(d0, d1);
  __m256 nacc = _mm256_add_ps(n0, n1);
  for (; i + 8 <= dim; i += 8) {
    __m256 va = _mm256_loadu_ps((const float *)(const void *)(a + (size_t)i * 4));
    __m256 vb = _mm256_loadu_ps((const float *)(const void *)(b + (size_t)i * 4));
#ifdef __FMA__
    dacc = _mm256_fmadd_ps(va, vb, dacc);
    nacc = _mm256_fmadd_ps(vb, vb, nacc);
#else
    dacc = _mm256_add_ps(dacc, _mm256_mul_ps(va, vb));
    nacc = _mm256_add_ps(nacc, _mm256_mul_ps(vb, vb));
#endif
  }
  double dot = (double)tf_avx2_hsum_f32(dacc);
  double nb2 = (double)tf_avx2_hsum_f32(nacc);
  for (; i < dim; i++) {
    double av = (double)tf_read_f32(a + (size_t)i * 4);
    double bv = (double)tf_read_f32(b + (size_t)i * 4);
    dot += av * bv;
    nb2 += bv * bv;
  }
  *out_dot = dot;
  *out_nb2 = nb2;
}

#else

static inline double tf_dot_f32_one(
  const uint8_t *a,
  const uint8_t *b,
  int32_t dim
) {
  double s0 = 0.0, s1 = 0.0, s2 = 0.0, s3 = 0.0;
  int32_t i = 0;
  for (; i + 4 <= dim; i += 4) {
    s0 += (double)tf_read_f32(a + (size_t)(i + 0) * 4) *
          (double)tf_read_f32(b + (size_t)(i + 0) * 4);
    s1 += (double)tf_read_f32(a + (size_t)(i + 1) * 4) *
          (double)tf_read_f32(b + (size_t)(i + 1) * 4);
    s2 += (double)tf_read_f32(a + (size_t)(i + 2) * 4) *
          (double)tf_read_f32(b + (size_t)(i + 2) * 4);
    s3 += (double)tf_read_f32(a + (size_t)(i + 3) * 4) *
          (double)tf_read_f32(b + (size_t)(i + 3) * 4);
  }
  double sum = (s0 + s1) + (s2 + s3);
  for (; i < dim; i++) {
    sum += (double)tf_read_f32(a + (size_t)i * 4) *
           (double)tf_read_f32(b + (size_t)i * 4);
  }
  return sum;
}

static inline double tf_l2sq_f32_one(
  const uint8_t *a,
  const uint8_t *b,
  int32_t dim
) {
  double s0 = 0.0, s1 = 0.0, s2 = 0.0, s3 = 0.0;
  int32_t i = 0;
  for (; i + 4 <= dim; i += 4) {
    double d0 = (double)tf_read_f32(a + (size_t)(i + 0) * 4) -
                (double)tf_read_f32(b + (size_t)(i + 0) * 4);
    double d1 = (double)tf_read_f32(a + (size_t)(i + 1) * 4) -
                (double)tf_read_f32(b + (size_t)(i + 1) * 4);
    double d2 = (double)tf_read_f32(a + (size_t)(i + 2) * 4) -
                (double)tf_read_f32(b + (size_t)(i + 2) * 4);
    double d3 = (double)tf_read_f32(a + (size_t)(i + 3) * 4) -
                (double)tf_read_f32(b + (size_t)(i + 3) * 4);
    s0 += d0 * d0;
    s1 += d1 * d1;
    s2 += d2 * d2;
    s3 += d3 * d3;
  }
  double sum = (s0 + s1) + (s2 + s3);
  for (; i < dim; i++) {
    double d = (double)tf_read_f32(a + (size_t)i * 4) -
               (double)tf_read_f32(b + (size_t)i * 4);
    sum += d * d;
  }
  return sum;
}

static inline void tf_dot_and_normsq_f32_one(
  const uint8_t *a,
  const uint8_t *b,
  int32_t dim,
  double *out_dot,
  double *out_nb2
) {
  double dot = 0.0, nb2 = 0.0;
  for (int32_t i = 0; i < dim; i++) {
    double av = (double)tf_read_f32(a + (size_t)i * 4);
    double bv = (double)tf_read_f32(b + (size_t)i * 4);
    dot += av * bv;
    nb2 += bv * bv;
  }
  *out_dot = dot;
  *out_nb2 = nb2;
}

#endif

void tf_dot_f32_batch(
  const uint8_t *query,
  int32_t query_off_bytes,
  const uint8_t *vecs,
  int32_t vecs_off_bytes,
  int32_t dim,
  int32_t n,
  double *out
) {
  if (n <= 0) return;
  if (dim <= 0) {
    for (int32_t i = 0; i < n; i++) out[i] = 0.0;
    return;
  }
  const uint8_t *q = query + (size_t)query_off_bytes;
  const uint8_t *v = vecs + (size_t)vecs_off_bytes;
  size_t stride = (size_t)dim * 4;
  for (int32_t i = 0; i < n; i++) {
    out[i] = tf_dot_f32_one(q, v + (size_t)i * stride, dim);
  }
}

void tf_l2sq_f32_batch(
  const uint8_t *query,
  int32_t query_off_bytes,
  const uint8_t *vecs,
  int32_t vecs_off_bytes,
  int32_t dim,
  int32_t n,
  double *out
) {
  if (n <= 0) return;
  if (dim <= 0) {
    for (int32_t i = 0; i < n; i++) out[i] = 0.0;
    return;
  }
  const uint8_t *q = query + (size_t)query_off_bytes;
  const uint8_t *v = vecs + (size_t)vecs_off_bytes;
  size_t stride = (size_t)dim * 4;
  for (int32_t i = 0; i < n; i++) {
    out[i] = tf_l2sq_f32_one(q, v + (size_t)i * stride, dim);
  }
}

void tf_cosine_f32_batch(
  const uint8_t *query,
  int32_t query_off_bytes,
  const uint8_t *vecs,
  int32_t vecs_off_bytes,
  int32_t dim,
  int32_t n,
  double *out
) {
  if (n <= 0) return;
  if (dim <= 0) {
    for (int32_t i = 0; i < n; i++) out[i] = 1.0;
    return;
  }
  const uint8_t *q = query + (size_t)query_off_bytes;
  const uint8_t *v = vecs + (size_t)vecs_off_bytes;
  double qn2 = tf_dot_f32_one(q, q, dim);
  double qn = sqrt(qn2);
  if (qn == 0.0) {
    for (int32_t i = 0; i < n; i++) out[i] = 1.0;
    return;
  }
  size_t stride = (size_t)dim * 4;
  for (int32_t i = 0; i < n; i++) {
    double dot = 0.0, vn2 = 0.0;
    tf_dot_and_normsq_f32_one(q, v + (size_t)i * stride, dim, &dot, &vn2);
    double vn = sqrt(vn2);
    if (vn == 0.0) {
      out[i] = 1.0;
    } else {
      out[i] = 1.0 - dot / (qn * vn);
    }
  }
}
