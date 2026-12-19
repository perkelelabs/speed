//! `speed`: live download speed, upload speed and ping.
//!
//! Cloudflare and Hetzner download streams start immediately. Nearby Netflix
//! servers are discovered in the background and join the running measurement.

use std::io::{IsTerminal, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use ureq::Agent;

/// Cloudflare answers 403 to single requests of 100 MB and above.
const CLOUDFLARE_URL: &str = "https://speed.cloudflare.com/__down?bytes=25000000";
const HETZNER_URL: &str = "https://hel1-speed.hetzner.com/100MB.bin";
const DOWNLOAD_SOURCES: [(&str, usize); 2] = [(CLOUDFLARE_URL, 8), (HETZNER_URL, 2)];
const UPLOAD_URL: &str = "https://speed.cloudflare.com/__up";
const UPLOAD_STREAMS: usize = 4;
const NETFLIX_STREAMS_PER_SERVER: usize = 2;
const NETFLIX_SERVERS: usize = 5;

const TICK: Duration = Duration::from_millis(50);
const SPARK_EVERY_TICKS: u32 = 5;
const SPARK_WIDTH: usize = 24;
const MIN_SECS: f64 = 4.0;
const MAX_SECS: f64 = 15.0;
const NO_DATA_GIVE_UP_SECS: f64 = 5.0;
const UNLOADED_WINDOW: usize = 15;
const UNLOADED_MAX_PROBES: usize = 45;
const UNLOADED_TIME_LIMIT: Duration = Duration::from_secs(6);

const HELP: &str = "\
speed: live download speed, upload speed and ping

Usage: speed [-t SECONDS]

  -t SECONDS     Measure each direction for this long (default: until its
                 speed settles, 4-15 s)
  -h, --help     Show this help
  -V, --version  Show the version

Ping measures the TCP round-trip time to 1.1.1.1:443 during each phase
and once more with the connection unloaded.
Both phases transfer real data at full speed, about 1 GB per 8 seconds
on a gigabit line.
";

#[derive(Default)]
struct Transfer {
    bytes: AtomicU64,
    stopped: AtomicBool,
    ready: AtomicBool,
}

fn agent() -> Agent {
    Agent::config_builder()
        .timeout_connect(Some(Duration::from_secs(3)))
        .timeout_send_body(Some(Duration::from_secs(5)))
        .timeout_recv_body(Some(Duration::from_secs(5)))
        .timeout_recv_response(Some(Duration::from_secs(5)))
        .http_status_as_error(false)
        .user_agent(concat!("speed/", env!("CARGO_PKG_VERSION")))
        .build()
        .into()
}

/// Downloads `url` once, counting bytes as they arrive so that a partial
/// download still contributes to the measurement.
fn fetch_once(agent: &Agent, url: &str, transfer: &Transfer) -> Result<(), u32> {
    let response = agent.get(url).call().map_err(|_| 0u32)?;
    let status = response.status().as_u16();
    if status != 200 {
        return Err(status.into());
    }
    let mut reader = response.into_body().into_reader();
    let mut buf = vec![0u8; 256 * 1024];
    while !transfer.stopped.load(Relaxed) {
        match reader.read(&mut buf) {
            Ok(0) => return Ok(()),
            Ok(n) => {
                transfer.bytes.fetch_add(n as u64, Relaxed);
            }
            Err(_) => return Err(0),
        }
    }
    Ok(())
}

/// Retry network errors with backoff. A refusal ends this stream.
fn run_stream(transfer: &Transfer, mut request: impl FnMut(&Agent) -> Result<(), u32>) {
    let agent = agent();
    let mut failures: u32 = 0;
    while !transfer.stopped.load(Relaxed) {
        match request(&agent) {
            Ok(()) => failures = 0,
            Err(0) => {
                failures += 1;
                for _ in 0..(5 * failures.min(6)) {
                    if transfer.stopped.load(Relaxed) {
                        return;
                    }
                    thread::sleep(Duration::from_millis(100));
                }
            }
            Err(_) => return,
        }
    }
}

fn upload_stream(transfer: &Transfer) {
    static BODY: [u8; 4 * 1024 * 1024] = [0; 4 * 1024 * 1024];
    let mut size = 16 * 1024;
    run_stream(transfer, |agent| {
        let start = Instant::now();
        let response = agent
            .post(UPLOAD_URL)
            .send(&BODY[..size])
            .map_err(|_| 0u32)?;
        if !response.status().is_success() {
            return Err(response.status().as_u16().into());
        }
        transfer.bytes.fetch_add(size as u64, Relaxed);
        // Grow short requests to fill fast links. Keep acknowledgements
        // frequent enough to update the speed on slower links.
        let elapsed = start.elapsed();
        if elapsed < Duration::from_millis(400) {
            size = (size * 2).min(BODY.len());
        } else if elapsed > Duration::from_millis(800) {
            size = (size / 2).max(1024);
        }
        Ok(())
    });
}

fn get_text(agent: &Agent, url: &str) -> Result<String, u32> {
    let response = agent.get(url).call().map_err(|_| 0u32)?;
    let status = response.status().as_u16();
    if status != 200 {
        return Err(status.into());
    }
    response.into_body().read_to_string().map_err(|_| 0u32)
}

/// The fast.com page references a hashed script such as `/app-0bffe1.js`.
fn find_script_path(html: &str) -> Option<&str> {
    let start = html.find("src=\"/app-")? + "src=\"".len();
    let len = html[start..].find('"')?;
    Some(&html[start..start + len])
}

/// That script embeds the public token its own API calls use.
fn find_token(js: &str) -> Option<&str> {
    let start = js.find("token:\"")? + "token:\"".len();
    let len = js[start..].find('"')?;
    Some(&js[start..start + len])
}

fn parse_targets(api_json: &str) -> Option<Vec<String>> {
    let value: serde_json::Value = serde_json::from_str(api_json).ok()?;
    let urls = value
        .get("targets")?
        .as_array()?
        .iter()
        .filter_map(|target| Some(target.get("url")?.as_str()?.to_owned()))
        .collect();
    Some(urls)
}

/// Asks fast.com for nearby Netflix servers, as the fast.com page itself does.
fn discover_netflix() -> Result<Vec<String>, u32> {
    let agent = agent();
    let html = get_text(&agent, "https://fast.com/")?;
    let path = find_script_path(&html).ok_or(0u32)?;
    let js = get_text(&agent, &format!("https://fast.com{path}"))?;
    let token = find_token(&js).ok_or(0u32)?;
    let api = format!(
        "https://api.fast.com/netflix/speedtest/v2?https=true&token={token}&urlCount={NETFLIX_SERVERS}"
    );
    let urls = parse_targets(&get_text(&agent, &api)?).ok_or(0u32)?;
    if urls.is_empty() {
        return Err(0);
    }
    Ok(urls)
}

/// One measurement: seconds since start, and total bytes downloaded by then.
type Sample = (f64, u64);

/// Bits per second between two times, using the samples at or after each.
fn rate_between(samples: &[Sample], from: f64, to: f64) -> f64 {
    let at = |t: f64| samples.iter().find(|s| s.0 >= t).or(samples.last());
    let (Some(a), Some(b)) = (at(from), at(to)) else {
        return 0.0;
    };
    if b.0 <= a.0 {
        return 0.0;
    }
    (b.1 - a.1) as f64 * 8.0 / (b.0 - a.0)
}

/// Bits per second over the most recent `window` seconds.
fn recent_rate(samples: &[Sample], window: f64) -> f64 {
    match samples.last() {
        Some(last) => rate_between(samples, last.0 - window, last.0),
        None => 0.0,
    }
}

/// True once the last 2 s are within 5% of the 2 s before them.
fn has_settled(samples: &[Sample]) -> bool {
    let (Some(first), Some(last)) = (samples.first(), samples.last()) else {
        return false;
    };
    if last.0 - first.0 < MIN_SECS {
        return false;
    }
    let newer = rate_between(samples, last.0 - 2.0, last.0);
    let older = rate_between(samples, last.0 - 4.0, last.0 - 2.0);
    newer > 0.0 && (newer - older).abs() / newer < 0.05
}

fn format_speed(bits_per_sec: f64) -> String {
    let mbps = bits_per_sec / 1e6;
    if mbps >= 1000.0 {
        format!("{:.2} Gbps", mbps / 1000.0)
    } else if mbps >= 100.0 {
        format!("{mbps:.0} Mbps")
    } else {
        format!("{mbps:.1} Mbps")
    }
}

fn ping_once() -> Option<Duration> {
    let address = SocketAddr::from(([1, 1, 1, 1], 443));
    let start = Instant::now();
    let _stream = TcpStream::connect_timeout(&address, Duration::from_secs(1)).ok()?;
    Some(start.elapsed())
}

fn measure_unloaded_ping() -> bool {
    let live = std::io::stdout().is_terminal();
    let mut out = std::io::stdout();
    if live {
        let _ = write!(out, "  Unloaded ping …");
        let _ = out.flush();
    }
    let start = Instant::now();
    let mut samples = Vec::with_capacity(UNLOADED_MAX_PROBES);
    let mut estimate = None;
    for _ in 0..UNLOADED_MAX_PROBES {
        if let Some(rtt) = ping_once() {
            samples.push(rtt);
            let recent = &samples[samples.len().saturating_sub(UNLOADED_WINDOW)..];
            let (median, settled) = ping_window(recent);
            estimate = median;
            if live {
                let _ = write!(
                    out,
                    "\r\x1b[K  Unloaded {}",
                    format_ping(estimate, &samples)
                );
                let _ = out.flush();
            }
            if settled {
                break;
            }
        }
        if start.elapsed() >= UNLOADED_TIME_LIMIT {
            break;
        }
    }
    if live {
        let _ = write!(out, "\r\x1b[K");
    }
    let _ = writeln!(out, "  Unloaded {}", format_ping(estimate, &samples));
    estimate.is_some()
}

fn ping_window(recent: &[Duration]) -> (Option<Duration>, bool) {
    let mut sorted = recent.to_vec();
    let median = median_ping(&mut sorted);
    let settled = median.is_some_and(|rtt| {
        sorted.len() == UNLOADED_WINDOW
            && sorted[UNLOADED_WINDOW - 1] - sorted[0] <= Duration::from_millis(1).max(rtt / 10)
    });
    (median, settled)
}

fn median_ping(samples: &mut [Duration]) -> Option<Duration> {
    if samples.is_empty() {
        return None;
    }
    samples.sort_unstable();
    let upper = samples.len() / 2;
    let lower = (samples.len() - 1) / 2;
    Some((samples[lower] + samples[upper]) / 2)
}

fn format_ping(rtt: Option<Duration>, history: &[Duration]) -> String {
    let mut text = match rtt {
        Some(rtt) => format!("ping {:.1} ms", rtt.as_secs_f64() * 1000.0),
        None => "ping —".into(),
    };
    if !history.is_empty() {
        let values: Vec<_> = history.iter().map(Duration::as_secs_f64).collect();
        text.push(' ');
        text.push_str(&sparkline(&values));
    }
    text
}

fn sparkline(values: &[f64]) -> String {
    const BARS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
    let values = &values[values.len().saturating_sub(SPARK_WIDTH)..];
    let max = values.iter().copied().fold(0.0, f64::max);
    values
        .iter()
        .map(|v| {
            let level = if max > 0.0 { v / max * 7.0 } else { 0.0 };
            BARS[level.round() as usize]
        })
        .collect()
}

fn parse_args(args: &[String]) -> Result<Option<f64>, String> {
    match args {
        [] => Ok(None),
        [flag, secs] if flag == "-t" => match secs.parse::<f64>() {
            Ok(s) if s > 0.0 && s.is_finite() => Ok(Some(s)),
            _ => Err(format!(
                "-t needs a positive number of seconds, got '{secs}'"
            )),
        },
        [flag] if flag == "-t" => Err("-t needs a number of seconds".into()),
        [other, ..] => Err(format!("unknown argument '{other}'")),
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("-h" | "--help") => return print!("{HELP}"),
        Some("-V" | "--version") => return println!("speed {}", env!("CARGO_PKG_VERSION")),
        _ => {}
    }
    let fixed_secs = match parse_args(&args) {
        Ok(secs) => secs,
        Err(message) => {
            eprintln!("speed: {message}\nTry 'speed --help'.");
            std::process::exit(2);
        }
    };

    let mut success = true;
    for down in [true, false] {
        let transfer = &Transfer::default();
        success &= thread::scope(|scope| {
            let label = if down {
                for (url, streams) in DOWNLOAD_SOURCES {
                    for _ in 0..streams {
                        scope.spawn(move || {
                            run_stream(transfer, |agent| fetch_once(agent, url, transfer))
                        });
                    }
                }
                scope.spawn(move || {
                    for url in discover_netflix().unwrap_or_default() {
                        for _ in 0..NETFLIX_STREAMS_PER_SERVER {
                            let url = url.clone();
                            scope.spawn(move || {
                                run_stream(transfer, |agent| fetch_once(agent, &url, transfer))
                            });
                        }
                    }
                    transfer.ready.store(true, Relaxed);
                });
                "↓ Down"
            } else {
                for _ in 0..UPLOAD_STREAMS {
                    scope.spawn(|| upload_stream(transfer));
                }
                transfer.ready.store(true, Relaxed);
                "↑ Up"
            };
            let (sender, updates) = mpsc::channel();
            let probe = scope.spawn(move || {
                while !transfer.stopped.load(Relaxed) {
                    if sender.send(ping_once()).is_err() {
                        break;
                    }
                    thread::park_timeout(Duration::from_secs(1));
                }
            });
            let measured = measure(label, transfer, fixed_secs, updates);
            transfer.stopped.store(true, Relaxed);
            probe.thread().unpark();
            measured
        });
    }
    let ping_ok = measure_unloaded_ping();
    if !success || !ping_ok {
        std::process::exit(1);
    }
}

fn measure(
    label: &str,
    transfer: &Transfer,
    fixed_secs: Option<f64>,
    ping_updates: mpsc::Receiver<Option<Duration>>,
) -> bool {
    let start = Instant::now();
    let mut ping_history = Vec::new();
    let mut ping = format_ping(None, &ping_history);
    let live = std::io::stdout().is_terminal();
    let color = std::env::var_os("NO_COLOR").is_none();
    let mut out = std::io::stdout();

    let mut samples: Vec<Sample> = vec![(0.0, 0)];
    let mut spark: Vec<f64> = Vec::new();
    let mut peak: f64 = 0.0;
    let mut ticks: u32 = 0;
    // Settling is judged only from when every source has had its chance to join.
    let mut settle_from: usize = 0;
    loop {
        thread::sleep(TICK);
        ticks += 1;
        for update in ping_updates.try_iter() {
            if let Some(rtt) = update {
                if ping_history.len() == SPARK_WIDTH {
                    ping_history.remove(0);
                }
                ping_history.push(rtt);
            }
            ping = format_ping(update, &ping_history);
        }
        let now = start.elapsed().as_secs_f64();
        let bytes = transfer.bytes.load(Relaxed);

        if bytes == 0 {
            if now
                >= fixed_secs
                    .unwrap_or(NO_DATA_GIVE_UP_SECS)
                    .min(NO_DATA_GIVE_UP_SECS)
            {
                if live {
                    let _ = write!(out, "\r\x1b[K");
                }
                let _ = writeln!(out, "  {label}  unavailable · {}", ping);
                return false;
            }
            if live {
                let _ = write!(out, "\r\x1b[K  {label}  connecting...  {}", ping);
                let _ = out.flush();
            }
            continue;
        }

        samples.push((now, bytes));
        if !transfer.ready.load(Relaxed) {
            settle_from = samples.len() - 1;
        }
        let measured = now - samples[0].0;
        let current = recent_rate(&samples, 1.0);
        // A window shorter than this mostly measures buffered bursts.
        if measured >= 1.0 {
            peak = peak.max(current);
        }
        if spark.is_empty() || ticks.is_multiple_of(SPARK_EVERY_TICKS) {
            spark.push(recent_rate(&samples, 0.5));
        }

        if live {
            let (bold, reset) = if color {
                ("\x1b[1m", "\x1b[0m")
            } else {
                ("", "")
            };
            let _ = write!(
                out,
                "\r\x1b[K  {label}  {bold}{:>10}{reset}  {}  {}",
                format_speed(current),
                sparkline(&spark),
                ping,
            );
            let _ = out.flush();
        }

        let done = match fixed_secs {
            Some(secs) => now >= secs,
            None => has_settled(&samples[settle_from..]) || now >= MAX_SECS,
        };
        if done {
            break;
        }
    }

    let end = samples.last().unwrap().0;
    let result = recent_rate(&samples, end.min(3.0));
    if live {
        let _ = write!(out, "\r\x1b[K");
    }
    let (bold, reset) = if live && color {
        ("\x1b[1m", "\x1b[0m")
    } else {
        ("", "")
    };
    let _ = writeln!(
        out,
        "  {label}  {bold}{:>10}{reset}  {}  peak {} · {}",
        format_speed(result),
        sparkline(&spark),
        format_speed(peak.max(result)),
        ping,
    );
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    /// Serves one canned HTTP response per connection on a local port.
    fn serve(head: &'static str, body_len: usize) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut request = [0u8; 2048];
                let _ = stream.read(&mut request);
                let _ = write!(
                    stream,
                    "{head}\r\nContent-Length: {body_len}\r\nConnection: close\r\n\r\n"
                );
                let _ = stream.write_all(&vec![0u8; body_len]);
            }
        });
        format!("http://127.0.0.1:{port}/")
    }

    #[test]
    fn counts_bytes_past_the_default_body_limit() {
        // ureq caps some body reads at 10 MB; real chunks are 25 MB.
        let body = 12 * 1024 * 1024;
        let url = serve("HTTP/1.1 200 OK", body);
        let transfer = Transfer::default();
        assert_eq!(fetch_once(&agent(), &url, &transfer), Ok(()));
        assert_eq!(transfer.bytes.load(Relaxed), body as u64);
    }

    #[test]
    fn rate_limit_response_is_a_failure_and_its_body_is_not_counted() {
        let url = serve("HTTP/1.1 429 Too Many Requests", 100);
        let transfer = Transfer::default();
        assert_eq!(fetch_once(&agent(), &url, &transfer), Err(429));
        assert_eq!(transfer.bytes.load(Relaxed), 0);
    }

    #[test]
    fn stream_stops_when_the_server_refuses_it() {
        let url = serve("HTTP/1.1 429 Too Many Requests", 0);
        let transfer = Transfer::default();
        let mut requests = 0;
        run_stream(&transfer, |agent| {
            requests += 1;
            assert_eq!(requests, 1);
            fetch_once(agent, &url, &transfer)
        });
    }

    #[test]
    fn truncated_download_is_a_failure_but_keeps_its_bytes() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0u8; 2048];
            let _ = stream.read(&mut request);
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\n");
            let _ = stream.write_all(&[0u8; 400]);
        });
        let transfer = Transfer::default();
        let url = format!("http://127.0.0.1:{port}/");
        assert_eq!(fetch_once(&agent(), &url, &transfer), Err(0));
        assert_eq!(transfer.bytes.load(Relaxed), 400);
    }

    #[test]
    fn parses_fast_com_discovery_steps() {
        let html = r#"<script src="/app-0bffe1.js"></script>"#;
        assert_eq!(find_script_path(html), Some("/app-0bffe1.js"));
        assert_eq!(find_script_path("<html></html>"), None);

        let js = r#"a={https:!0,token:"abc123",urlCount:5}"#;
        assert_eq!(find_token(js), Some("abc123"));
        assert_eq!(find_token("nothing here"), None);

        let api = r#"{"targets":[{"url":"https://a/s"},{"url":"https://b/s"}]}"#;
        assert_eq!(parse_targets(api).unwrap(), ["https://a/s", "https://b/s"]);
        assert_eq!(parse_targets("not json"), None);
    }

    /// Samples every 0.1 s, at `mbps(t)` megabits per second.
    fn samples(secs: f64, mbps: impl Fn(f64) -> f64) -> Vec<Sample> {
        let mut bytes = 0.0;
        (0..=(secs * 10.0) as u32)
            .map(|i| {
                let t = f64::from(i) / 10.0;
                bytes += mbps(t) * 1e6 / 8.0 * 0.1;
                (t, bytes as u64)
            })
            .collect()
    }

    #[test]
    fn recent_rate_measures_the_window() {
        let s = samples(5.0, |t| if t < 3.0 { 100.0 } else { 500.0 });
        assert!((recent_rate(&s, 1.0) / 1e6 - 500.0).abs() < 1.0);
        assert_eq!(recent_rate(&[], 1.0), 0.0);
        assert_eq!(recent_rate(&[(1.0, 5)], 1.0), 0.0);
    }

    #[test]
    fn settles_only_when_steady_for_long_enough() {
        assert!(has_settled(&samples(5.0, |_| 300.0)));
        assert!(!has_settled(&samples(3.0, |_| 300.0)), "too short");
        assert!(
            !has_settled(&samples(5.0, |t| 100.0 + t * 100.0)),
            "ramping"
        );
        assert!(!has_settled(&samples(5.0, |_| 0.0)), "stalled");
    }

    #[test]
    fn formats_units() {
        assert_eq!(format_speed(4_230_000.0), "4.2 Mbps");
        assert_eq!(format_speed(842_000_000.0), "842 Mbps");
        assert_eq!(format_speed(1_240_000_000.0), "1.24 Gbps");
        assert_eq!(
            format_ping(
                Some(Duration::from_micros(4200)),
                &[Duration::from_micros(4200)]
            ),
            "ping 4.2 ms █"
        );
        assert_eq!(format_ping(None, &[]), "ping —");
    }

    #[test]
    fn unloaded_ping_uses_the_middle_of_available_readings() {
        let mut samples = [80, 10, 50, 30, 20].map(Duration::from_millis);
        assert_eq!(median_ping(&mut samples), Some(Duration::from_millis(30)));
        assert_eq!(
            median_ping(&mut samples[..4]),
            Some(Duration::from_millis(25))
        );
        assert_eq!(median_ping(&mut []), None);
    }

    #[test]
    fn unloaded_ping_keeps_sampling_while_latency_drops() {
        let draining =
            std::array::from_fn::<_, UNLOADED_WINDOW, _>(|i| Duration::from_millis(40 - i as u64));
        let stable = [Duration::from_millis(10); UNLOADED_WINDOW];
        assert!(!ping_window(&draining).1);
        assert!(!ping_window(&stable[..UNLOADED_WINDOW - 1]).1);
        assert!(ping_window(&stable).1);
    }

    #[test]
    fn sparkline_scales_to_its_maximum() {
        assert_eq!(sparkline(&[0.0, 50.0, 100.0]), "▁▅█");
        assert_eq!(sparkline(&[0.0, 0.0]), "▁▁");
    }

    #[test]
    fn parses_arguments() {
        let args = |list: &[&str]| list.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(parse_args(&args(&[])), Ok(None));
        assert_eq!(parse_args(&args(&["-t", "2.5"])), Ok(Some(2.5)));
        assert!(parse_args(&args(&["-t"])).is_err());
        assert!(parse_args(&args(&["-t", "0"])).is_err());
        assert!(parse_args(&args(&["-t", "x"])).is_err());
        assert!(parse_args(&args(&["--wat"])).is_err());
    }
}
