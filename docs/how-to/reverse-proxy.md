# Serve pgcurrent behind a reverse proxy

Run pgcurrent behind the reverse proxy that serves your application, so
that your pages and the event stream share one origin:

- pages open the stream with a relative URL, `new EventSource("/events")`,
  and the browser sends the page's cookie with it. pgcurrent does not
  answer cross-origin requests, so a page on another origin cannot open
  the stream at all;
- the proxy terminates TLS, and serves HTTP/2;
- pgcurrent itself listens only on a private address.

This guide covers nginx and Caddy. For another proxy, see
[What the proxy must do](#what-the-proxy-must-do).

## nginx

```nginx
# Ends streams still open on old worker processes this long after a reload;
# their clients reconnect to the new workers, and resume.
worker_shutdown_timeout 30s;

events {
    # Each stream holds two connections: the client's, and nginx's to
    # pgcurrent.
    worker_connections 4096;
}

http {
    server {
        listen 443 ssl;
        http2 on;
        server_name example.com;
        ssl_certificate     /etc/ssl/example.com/fullchain.pem;
        ssl_certificate_key /etc/ssl/example.com/privkey.pem;

        # Your application.
        location / {
            proxy_pass http://127.0.0.1:3000;
        }

        # pgcurrent's event stream.
        location /events {
            proxy_pass http://127.0.0.1:8080;
            proxy_http_version 1.1;
            proxy_set_header Connection "";
            proxy_set_header Host $host;
            proxy_buffering off;
        }
    }
}
```

In the `/events` location:

- `proxy_buffering off` passes each event on as it arrives. pgcurrent also
  sends `X-Accel-Buffering: no`, which turns nginx's buffering off for its
  responses on its own, but saying so here keeps the stream working if the
  header is ever ignored, as `proxy_ignore_headers` can make it.
- `proxy_http_version 1.1` and the empty `Connection` header speak
  HTTP/1.1 to pgcurrent, instead of nginx's default HTTP/1.0.

nginx closes a connection to pgcurrent that is silent for 60 seconds
(`proxy_read_timeout`). pgcurrent writes a comment to every stream that has
been quiet for 15 seconds, so streams stay open however long nothing
changes.

`worker_connections` counts every connection, so with the usual 512 to
1024, nginx runs out at a few hundred clients. Raise it for the number
of clients you expect, at two connections each, and the process's open
file limit with it (`worker_rlimit_nofile`, or the service's limit).

Without `worker_shutdown_timeout`, `nginx -s reload` leaves the old worker
processes running for as long as any stream they serve stays open, which
can be indefinitely.

Do not compress event streams: with `gzip on`, leave `text/event-stream`
out of `gzip_types`. nginx compresses a response in blocks, so it holds
events back until enough of the stream has passed to fill one.

## Caddy

```caddyfile
example.com {
	encode zstd gzip

	# pgcurrent's event stream.
	handle /events {
		reverse_proxy 127.0.0.1:8080
	}

	# Your application.
	handle {
		reverse_proxy 127.0.0.1:3000
	}
}
```

Caddy gets and renews the certificate, serves HTTP/2, and passes event
streams on unbuffered and uncompressed, with `encode` too. It has no read
timeout by default, so nothing more is needed.

## Under a path prefix

To serve pgcurrent under a prefix, such as `/realtime/`, have the proxy
strip it. In nginx, a `proxy_pass` URL ending in `/` replaces the
location's prefix:

```nginx
location /realtime/ {
    proxy_pass http://127.0.0.1:8080/;
    proxy_http_version 1.1;
    proxy_set_header Connection "";
    proxy_set_header Host $host;
    proxy_buffering off;
}
```

In Caddy, use `handle_path /realtime/*` in place of `handle /events`.

Pages then open `/realtime/events`. The demo page, if enabled, works there
too, at `/realtime/`.

## Check it

Open a stream through the proxy, with a token:

```bash
curl -N -H "Authorization: Bearer $TOKEN" 'https://example.com/events?channels=my_tasks'
```

The client's first rows should print at once. Then change a row the
client may see: the change should print within a moment of the commit. If
nothing prints until the stream has carried several kilobytes, or until
it ends, the proxy is buffering or compressing it. A stream that ends
after about a minute without changes means a proxy dropped it as idle:
look for one with a read timeout shorter than 15 seconds.

## What the proxy must do

For any proxy or load balancer between the browser and pgcurrent:

- **Pass responses on unbuffered**, each write as it arrives.
- **Not compress `text/event-stream` responses.**
- **Allow idle streams** for longer than 15 seconds, the longest pgcurrent
  stays silent. Some load balancers default to 60 seconds, which is
  enough.
- **Forward the `Cookie`, `Authorization` and `Last-Event-ID` headers**,
  as proxies do by default. `Last-Event-ID` is how a reconnecting client
  resumes; without it, every reconnect starts over with a new snapshot.
- **Allow enough connections**: one for each open stream, to pgcurrent.

pgcurrent logs the proxy's address as a client's address.
