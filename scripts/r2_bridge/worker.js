const BUCKET_PREFIX = "/turbofish-r2verify";

function xmlEscape(str) {
  return String(str)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&apos;");
}

function stripQuotes(etag) {
  if (!etag) return etag;
  const trimmed = etag.trim();
  if (trimmed.startsWith('"') && trimmed.endsWith('"') && trimmed.length >= 2) {
    return trimmed.slice(1, -1);
  }
  return trimmed;
}

function parseRange(rangeHeader) {
  if (!rangeHeader) return null;
  const m = /^bytes=(\d+)-(\d*)$/i.exec(rangeHeader.trim());
  if (!m) return { invalid: true };
  const start = Number(m[1]);
  const end = m[2] === "" ? null : Number(m[2]);
  if (!Number.isSafeInteger(start) || start < 0) return { invalid: true };
  if (end !== null && (!Number.isSafeInteger(end) || end < start)) {
    return { invalid: true };
  }
  return { invalid: false, start, end };
}

function xmlError(status, code, message) {
  const body =
    `<?xml version="1.0" encoding="UTF-8"?>` +
    `<Error><Code>${xmlEscape(code)}</Code><Message>${xmlEscape(message)}</Message></Error>`;
  return new Response(body, {
    status,
    headers: { "Content-Type": "application/xml" },
  });
}

async function handleList(env, url) {
  const prefix = url.searchParams.get("prefix") ?? "";
  const token = url.searchParams.get("continuation-token") ?? undefined;
  const maxKeysRaw = url.searchParams.get("max-keys");
  let limit = 1000;
  if (maxKeysRaw !== null) {
    const parsed = Number(maxKeysRaw);
    if (Number.isInteger(parsed) && parsed >= 1 && parsed <= 1000) {
      limit = parsed;
    }
  }

  const listed = await env.BUCKET.list({
    prefix,
    cursor: token,
    limit,
  });

  const parts = [
    `<?xml version="1.0" encoding="UTF-8"?>`,
    `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`,
    `<Name>turbofish-r2verify</Name>`,
    `<Prefix>${xmlEscape(prefix)}</Prefix>`,
    `<KeyCount>${listed.objects.length}</KeyCount>`,
    `<MaxKeys>${limit}</MaxKeys>`,
    `<IsTruncated>${listed.truncated ? "true" : "false"}</IsTruncated>`,
  ];
  if (listed.truncated && listed.cursor) {
    parts.push(
      `<NextContinuationToken>${xmlEscape(listed.cursor)}</NextContinuationToken>`
    );
  }
  for (const obj of listed.objects) {
    parts.push(
      `<Contents>` +
        `<Key>${xmlEscape(obj.key)}</Key>` +
        `<LastModified>${obj.uploaded.toISOString()}</LastModified>` +
        `<ETag>${xmlEscape(obj.httpEtag)}</ETag>` +
        `<Size>${obj.size}</Size>` +
        `<StorageClass>STANDARD</StorageClass>` +
        `</Contents>`
    );
  }
  parts.push(`</ListBucketResult>`);

  return new Response(parts.join(""), {
    status: 200,
    headers: { "Content-Type": "application/xml" },
  });
}

async function handleGet(env, key, request) {
  const rangeHeader = request.headers.get("Range");
  if (!rangeHeader) {
    const obj = await env.BUCKET.get(key);
    if (!obj) return xmlError(404, "NoSuchKey", "The specified key does not exist.");
    return new Response(obj.body, {
      status: 200,
      headers: {
        ETag: obj.httpEtag,
        "Content-Length": String(obj.size),
        "Accept-Ranges": "bytes",
        "Last-Modified": obj.uploaded.toUTCString(),
        "Content-Type":
          obj.httpMetadata?.contentType || "application/octet-stream",
      },
    });
  }

  const parsed = parseRange(rangeHeader);
  if (parsed.invalid) {
    return xmlError(416, "InvalidRange", "The requested range is not satisfiable.");
  }

  const head = await env.BUCKET.head(key);
  if (!head) return xmlError(404, "NoSuchKey", "The specified key does not exist.");

  const { start } = parsed;
  const end = parsed.end === null ? head.size - 1 : Math.min(parsed.end, head.size - 1);
  if (head.size === 0 || start >= head.size || end < start) {
    return new Response(null, {
      status: 416,
      headers: {
        "Content-Range": `bytes */${head.size}`,
      },
    });
  }

  const length = end - start + 1;
  const obj = await env.BUCKET.get(key, {
    range: { offset: start, length },
  });
  if (!obj) return xmlError(404, "NoSuchKey", "The specified key does not exist.");

  return new Response(obj.body, {
    status: 206,
    headers: {
      ETag: obj.httpEtag,
      "Content-Length": String(length),
      "Content-Range": `bytes ${start}-${end}/${obj.size}`,
      "Accept-Ranges": "bytes",
      "Last-Modified": obj.uploaded.toUTCString(),
      "Content-Type":
        obj.httpMetadata?.contentType || "application/octet-stream",
    },
  });
}

async function handleHead(env, key) {
  const obj = await env.BUCKET.head(key);
  if (!obj) return new Response(null, { status: 404 });
  return new Response(null, {
    status: 200,
    headers: {
      ETag: obj.httpEtag,
      "Content-Length": String(obj.size),
      "Accept-Ranges": "bytes",
      "Last-Modified": obj.uploaded.toUTCString(),
    },
  });
}

async function handlePut(env, key, request) {
  const ifMatch = request.headers.get("If-Match");
  const ifNoneMatch = request.headers.get("If-None-Match");

  const putOptions = {};
  if (ifNoneMatch !== null) {
    if (ifNoneMatch.trim() === "*") {
      putOptions.onlyIf = { etagDoesNotMatch: "*" };
    } else {
      putOptions.onlyIf = { etagDoesNotMatch: stripQuotes(ifNoneMatch) };
    }
  } else if (ifMatch !== null) {
    putOptions.onlyIf = { etagMatches: stripQuotes(ifMatch) };
  }

  const contentType = request.headers.get("Content-Type");
  if (contentType) {
    putOptions.httpMetadata = { contentType };
  }

  const body = await request.arrayBuffer();
  const obj = await env.BUCKET.put(key, body, putOptions);
  if (!obj) {
    return xmlError(
      412,
      "PreconditionFailed",
      "At least one pre-condition you specified did not hold."
    );
  }

  return new Response(null, {
    status: 200,
    headers: {
      ETag: obj.httpEtag,
    },
  });
}

async function handleDelete(env, key) {
  await env.BUCKET.delete(key);
  return new Response(null, { status: 204 });
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const pathname = url.pathname;

    if (pathname === BUCKET_PREFIX || pathname === `${BUCKET_PREFIX}/`) {
      if (request.method === "GET") {
        return handleList(env, url);
      }
      return xmlError(405, "MethodNotAllowed", "Method not allowed on bucket root.");
    }

    if (!pathname.startsWith(`${BUCKET_PREFIX}/`)) {
      return xmlError(404, "NoSuchBucket", "The specified bucket does not exist.");
    }

    const encodedKey = pathname.slice(BUCKET_PREFIX.length + 1);
    const key = decodeURIComponent(encodedKey);
    if (!key) {
      return xmlError(400, "InvalidRequest", "Object key is empty.");
    }

    switch (request.method) {
      case "GET":
        return handleGet(env, key, request);
      case "HEAD":
        return handleHead(env, key);
      case "PUT":
        return handlePut(env, key, request);
      case "DELETE":
        return handleDelete(env, key);
      default:
        return xmlError(405, "MethodNotAllowed", "Unsupported HTTP method.");
    }
  },
};
