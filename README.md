# speed

Run `speed` to measure download speed, then upload speed. Each direction has
its own line with speed and ping. Both graphs stay visible when the test
finishes. The third line shows unloaded ping and its individual readings.
Taller ping bars mean higher latency within that phase.

```
$ speed
  ↓ Down    848 Mbps  ▁▂▅▇▇████▇██  peak 858 Mbps · ping 12.4 ms ▄▅▇█▇
  ↑ Up    105 Mbps  ▁▂▃▅▆▇██████  peak 108 Mbps · ping 14.1 ms ▅▇█▆▇
  Unloaded ping 8.6 ms █▇▆▆▆▆▆
```

Each direction runs until the speed settles (4-15 seconds). Use
`speed -t 5` to measure for five seconds per direction.

## Install

```
cargo install --locked --path .
```

## How it works

Downloads start with eight Cloudflare streams and two streams reading the
100 MB [Hetzner Helsinki test file](https://hel1-speed.hetzner.com/100MB.bin).
Nearby Netflix servers discovered through fast.com join the same measurement.
Once the download streams stop, the upload test
sends data to Cloudflare and counts bytes from successful requests.
The reported speed covers the last three seconds of each phase.

During each phase, `speed` measures ping by timing TCP connections to
`1.1.1.1:443`. After all transfers stop, unloaded probes start immediately,
one at a time. The test stops when the last 15 successful readings span
at most 1 ms or 10% of their median, whichever is larger. On a noisy link
it stops starting new probes after six seconds or 45 attempts and reports
the median of the latest available readings (up to 15).
A dash means no ping reading is available.

Both phases transfer real data at full speed, about 1 GB per 8 seconds on a
gigabit connection.
