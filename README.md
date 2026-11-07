# fast

Live download speed, the moment you hit enter. No menus, no server picking.

```
$ fast
  848 Mbps  peak 858 Mbps · 610 MB in 7.2 s
  Cloudflare 0% · Netflix 100%
  ! Cloudflare: 8 failed request(s), last: HTTP 429
```

This run followed several others, so Cloudflare was rate limiting and Netflix
carried the test.

While it runs you see the current speed, a sparkline and the data used. It
stops once the speed settles (4-15 s), or use `fast -t 30` for a fixed time.

## Install

```
cargo install --path .
```

## How it works

Cloudflare needs no setup, so its 8 streams start immediately. Meanwhile
`fast` asks fast.com for nearby Netflix servers and adds 2 streams per server
to the running test. The result is the speed over the last 3 seconds, so the
ramp-up is not counted.

If a server refuses requests (Cloudflare rate limits repeated runs with HTTP
429, for several minutes at least), `fast` stops asking it for the rest of the
run and reports this. The other source carries the test, and the first reading
then took about half a second when measured.

Finding Netflix servers uses fast.com's undocumented API, so it can break
without notice. Cloudflare still works if it does.

It downloads at full speed, about 1 GB per 8 seconds on a gigabit line, so
mind your data cap. Upload and latency are not measured.
