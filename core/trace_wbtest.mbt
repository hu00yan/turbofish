///|
test "parse_traceparent valid sampled and unsampled" {
  let raw1 = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
  match parse_traceparent(raw1) {
    Some(ctx) => {
      assert_eq(ctx.trace_id, "4bf92f3577b34da6a3ce929d0e0e4736")
      assert_eq(ctx.span_id, "00f067aa0ba902b7")
      assert_true(ctx.sampled)
      assert_eq(format_traceparent(ctx), raw1)
    }
    None => fail("expected Some(TraceContext)")
  }
  let raw0 = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"
  match parse_traceparent(raw0) {
    Some(ctx) => {
      assert_false(ctx.sampled)
      assert_eq(format_traceparent(ctx), raw0)
    }
    None => fail("expected Some(TraceContext)")
  }
}

///|
test "parse_traceparent rejects malformed headers" {
  assert_true(parse_traceparent("") is None)
  assert_true(parse_traceparent("00-abc-def-01") is None)
  // unsupported / invalid versions
  assert_true(
    parse_traceparent(
      "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    )
    is None,
  )
  assert_true(
    parse_traceparent(
      "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    )
    is None,
  )
  // all-zero trace_id or span_id
  assert_true(
    parse_traceparent(
      "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
    )
    is None,
  )
  assert_true(
    parse_traceparent(
      "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
    )
    is None,
  )
  // non-hex char
  assert_true(
    parse_traceparent(
      "00-4bf92f3577b34da6a3ce929d0e0e473z-00f067aa0ba902b7-01",
    )
    is None,
  )
}

///|
test "child_span and new_trace_context" {
  let root = new_trace_context(sampled=true)
  assert_eq(root.trace_id.length(), 32)
  assert_eq(root.span_id.length(), 16)
  assert_true(root.sampled)
  assert_true(parse_traceparent(format_traceparent(root)) is Some(_))

  let child = child_span(root)
  assert_eq(child.trace_id, root.trace_id)
  assert_eq(child.span_id.length(), 16)
  assert_true(child.span_id != root.span_id)
  assert_eq(child.sampled, root.sampled)
  assert_true(parse_traceparent(format_traceparent(child)) is Some(_))
}

///|
test "SpanCollector empty and full formatting" {
  let empty = SpanCollector::new()
  assert_eq(empty.to_server_timing(), "")
  assert_eq(empty.to_json(), "{}")

  let sc = SpanCollector::new()
  sc.record_head_check(1200L)
  sc.record_s3_range(12345L)
  sc.record_nvme_hit(500L)
  sc.record_simd_score(4100L)
  sc.record_total(20100L)

  assert_eq(
    sc.to_server_timing(),
    "head;dur=1.2, s3;dur=12.3, nvme;dur=0.5, cpu;dur=4.1, total;dur=20.1",
  )
  assert_eq(
    sc.to_json(),
    "{\"head_check_us\":1200,\"s3_range_us\":12345,\"nvme_hit_us\":500,\"simd_score_us\":4100,\"total_us\":20100}",
  )
}

///|
test "SpanCollector partial phases omit zero entries" {
  let sc = SpanCollector::new()
  sc.record_nvme_hit(2500L)
  sc.record_total(3000L)
  assert_eq(sc.to_server_timing(), "nvme;dur=2.5, total;dur=3.0")
  assert_eq(sc.to_json(), "{\"nvme_hit_us\":2500,\"total_us\":3000}")
}
