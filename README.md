# progressive-tarpit

Proof-of-concept nginx HTTP module in C that progressively "tarpits" request sources: it tracks request frequency per identified key and adds increasing response delay using a configurable function.

## Goal

- Monitor public HTTP(S) request sources and record contact frequency by key (IP, Host, User-Agent, or composed).
- Slow responses more with each query using a math function (`linear`, `quadratic`, `exponential`).
- Compose with native nginx controls for **connection limits** and **bandwidth limits**.
- Keep it small and hostable on GitHub as a PoC.

## What it does

- **Progressive delay (module)**: shared-memory counter per key; delay = `f(count)` capped by `max`.
- **Connection limit (native nginx)**: `limit_conn_zone` + `limit_conn` limits concurrent connections per identified requestor while allowing others.
- **Bandwidth limit (native nginx)**: `limit_rate` / `proxy_limit_rate`.

> PoC caveat: delays hold connections open. Use `max`, `limit_conn`, and event-driven nginx workers; do not treat this as production-hardened.

## Files

- `ngx_http_progressive_tarpit_module.c` - module implementation
- `config` - nginx addon config (static or dynamic build)
- `nginx.conf.example` - minimal example config

## Build

Requires nginx source and build deps (pcre/zlib/openssl as needed by your nginx build).

```bash
# example: build as dynamic module against nginx source
wget https://nginx.org/download/nginx-1.26.3.tar.gz
tar xzf nginx-1.26.3.tar.gz
cd nginx-1.26.3
./configure --with-compat --add-dynamic-module=/path/to/progressive-tarpit
make modules
# output: objs/ngx_http_progressive_tarpit_module.so
```

For a static build, use `--add-module=/path/to/progressive-tarpit` and `make`.

## Configure

```nginx
load_module modules/ngx_http_progressive_tarpit_module.so; # dynamic build only

http {
    # key identifies requestor; behind trusted proxies, set real_ip first
    progressive_tarpit_zone $binary_remote_addr zone=tarpit:10m rate=1r/s;
    limit_conn_zone $binary_remote_addr zone=conn:10m;

    server {
        listen 8080;
        limit_conn conn 10;
        limit_conn_status 429;

        location / {
            progressive_tarpit zone=tarpit func=exponential base=200ms factor=2 max=10s;
            limit_rate 200k;
            proxy_pass http://upstream; # or return/static/etc.
        }
    }
}
```

### Directives

- `progressive_tarpit_zone <key> zone=name:size rate=<n>r/s;` (http) - defines shared state. `rate` decays counts over time.
- `progressive_tarpit zone=name func=linear|quadratic|exponential base=<time> factor=<n> max=<time>;` (http/server/location)

Delay formula, for hit count `n > 1`, `k = n-1`:

- linear: `base * k * factor`
- quadratic: `base * k*k * factor`
- exponential: `base * factor^k`

Delay is capped at `max`.

## Identity / trust

If nginx is behind a reverse proxy/CDN, configure `set_real_ip_from` and `real_ip_header` so the key uses the real client IP. Only trust forwarded headers from known proxies.

## Status

PoC / minimal. Not hardened for production. No persistence, no clustering, no formal test suite yet.
