//! `fast`: live download speed, the moment you hit enter.
//!
//! Cloudflare needs no discovery, so its streams start immediately and give the
//! first reading. Netflix's CDN (the servers behind fast.com) is discovered in
//! the background and joins the running measurement, so the result reflects the
//! line rather than a single provider.

use std::io::{IsTerminal, Read, Write};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use ureq::Agent;

/// Cloudflare answers 403 to single requests of 100 MB and above.
const CLOUDFLARE_URL: &str = "https://speed.cloudflare.com/__down?bytes=25000000";
const CLOUDFLARE_STREAMS: usize = 8;
const NETFLIX_STREAMS_PER_SERVER: usize = 2;
const NETFLIX_SERVERS: usize = 5;

const TICK: Duration = Duration::from_millis(50);
const SPARK_EVERY_TICKS: u32 = 5;
const SPARK_WIDTH: usize = 24;
const MIN_SECS: f64 = 4.0;
const MAX_SECS: f64 = 15.0;
const NO_DATA_GIVE_UP_SECS: f64 = 5.0;

const HELP: &str = "\
fast: live download speed, the moment you hit enter

Usage: fast [-t SECONDS]

  -t SECONDS     Measure for exactly this long (default: until the speed
                 settles, 4-15 s)
  -h, --help     Show this help
  -V, --version  Show the version

Downloads from Cloudflare and Netflix's CDN at full speed, so it uses real
data: about 1 GB per 8 seconds on a gigabit line.
";

struct Source {
    name: &'static str,
    bytes: AtomicU64,
    errors: AtomicU64,
    /// Last failing HTTP status, or 0 if the last failure was not an HTTP one.
    last_status: AtomicU32,
}

impl Source {
    fn new(name: &'static str) -> Arc<Self> {
        Arc::new(Source {
            name,
            bytes: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            last_status: AtomicU32::new(0),
        })
    }

    fn fail(&self, status: u32) {
        self.errors.fetch_add(1, Relaxed);
        self.last_status.store(status, Relaxed);
    }
}

fn agent() -> Agent {
    Agent::config_builder()
        .timeout_connect(Some(Duration::from_secs(3)))
        .timeout_recv_response(Some(Duration::from_secs(5)))
        .http_status_as_error(false)
        .user_agent(concat!("fast/", env!("CARGO_PKG_VERSION")))
        .build()
        .into()
}

/// Downloads `url` once, counting bytes as they arrive so that a partial
/// download still contributes to the measurement.
fn fetch_once(agent: &Agent, url: &str, source: &Source) -> Result<(), u32> {
    let response = agent.get(url).call().map_err(|_| 0u32)?;
    let status = response.status().as_u16();
    if status != 200 {
        return Err(status.into());
    }
    let mut reader = response.into_body().into_reader();
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        match reader.read(&mut buf) {
            Ok(0) => return Ok(()),
            Ok(n) => {
                source.bytes.fetch_add(n as u64, Relaxed);
            }
            Err(_) => return Err(0),
        }
    }
}

/// Downloads `url` repeatedly. Network errors back off and retry, but a server
/// refusing the request (403, 429, ...) ends the stream: retrying within a run
/// only prolongs the rate limit, and other streams carry the measurement.
fn run_stream(url: &str, source: &Source) {
    let agent = agent();
    let mut failures: u32 = 0;
    loop {
        match fetch_once(&agent, url, source) {
            Ok(()) => failures = 0,
            Err(0) => {
                source.fail(0);
                failures += 1;
                thread::sleep(Duration::from_millis(500 * u64::from(failures.min(6))));
            }
            Err(status) => return source.fail(status),
        }
    }
}

fn spawn_stream(url: String, source: Arc<Source>) {
    thread::spawn(move || run_stream(&url, &source));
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

fn format_bytes(bytes: u64) -> String {
    let mb = bytes as f64 / 1e6;
    if mb >= 1000.0 {
        format!("{:.1} GB", mb / 1000.0)
    } else {
        format!("{mb:.0} MB")
    }
}

fn sparkline(values: &[f64]) -> String {
    const BARS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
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
            _ => Err(format!("-t needs a positive number of seconds, got '{secs}'")),
        },
        [flag] if flag == "-t" => Err("-t needs a number of seconds".into()),
        [other, ..] => Err(format!("unknown argument '{other}'")),
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("-h" | "--help") => return print!("{HELP}"),
        Some("-V" | "--version") => return println!("fast {}", env!("CARGO_PKG_VERSION")),
        _ => {}
    }
    let fixed_secs = match parse_args(&args) {
        Ok(secs) => secs,
        Err(message) => {
            eprintln!("fast: {message}\nTry 'fast --help'.");
            std::process::exit(2);
        }
    };

    let start = Instant::now();
    let cloudflare = Source::new("Cloudflare");
    let netflix = Source::new("Netflix");
    let discovery_done = Arc::new(AtomicBool::new(false));
    for _ in 0..CLOUDFLARE_STREAMS {
        spawn_stream(CLOUDFLARE_URL.to_owned(), cloudflare.clone());
    }
    {
        let netflix = netflix.clone();
        let discovery_done = discovery_done.clone();
        thread::spawn(move || {
            match discover_netflix() {
                Ok(urls) => {
                    for url in urls {
                        for _ in 0..NETFLIX_STREAMS_PER_SERVER {
                            spawn_stream(url.clone(), netflix.clone());
                        }
                    }
                }
                Err(status) => netflix.fail(status),
            }
            discovery_done.store(true, Relaxed);
        });
    }

    let sources = [cloudflare, netflix];
    let total = || sources.iter().map(|s| s.bytes.load(Relaxed)).sum::<u64>();
    let live = std::io::stdout().is_terminal();
    let color = std::env::var_os("NO_COLOR").is_none();
    let mut out = std::io::stdout();

    let mut samples: Vec<Sample> = Vec::new();
    let mut spark: Vec<f64> = Vec::new();
    let mut peak: f64 = 0.0;
    let mut ticks: u32 = 0;
    // Settling is judged only from when every source has had its chance to join.
    let mut settle_from: usize = 0;
    loop {
        thread::sleep(TICK);
        ticks += 1;
        let now = start.elapsed().as_secs_f64();
        let bytes = total();

        if bytes == 0 {
            if now > NO_DATA_GIVE_UP_SECS {
                if live {
                    let _ = write!(out, "\r\x1b[K");
                    let _ = out.flush();
                }
                eprintln!("fast: no data received in {NO_DATA_GIVE_UP_SECS:.0} s, check your connection");
                print_warnings(&sources);
                std::process::exit(1);
            }
            if live {
                let _ = write!(out, "\r\x1b[K  connecting...");
                let _ = out.flush();
            }
            continue;
        }

        samples.push((now, bytes));
        if !discovery_done.load(Relaxed) {
            settle_from = samples.len() - 1;
        }
        if samples.len() < 2 {
            continue;
        }
        let measured = now - samples[0].0;
        let current = recent_rate(&samples, 1.0);
        // A window shorter than this mostly measures buffered bursts.
        if measured >= 1.0 {
            peak = peak.max(current);
        }
        if ticks.is_multiple_of(SPARK_EVERY_TICKS) {
            spark.push(recent_rate(&samples, 0.5));
        }

        if live {
            let tail = &spark[spark.len().saturating_sub(SPARK_WIDTH)..];
            let (bold, reset) = if color { ("\x1b[1m", "\x1b[0m") } else { ("", "") };
            let _ = write!(
                out,
                "\r\x1b[K  {bold}{:>10}{reset}  {}  {}",
                format_speed(current),
                sparkline(tail),
                format_bytes(bytes),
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

    let (&(end, bytes), first) = (samples.last().unwrap(), samples[0].0);
    // Skips the ramp-up, unless the run was too short to have anything else.
    let result = recent_rate(&samples, 3.0_f64.min((end - first) * 0.75));
    if live {
        let _ = write!(out, "\r\x1b[K");
    }
    let (bold, reset) = if live && color { ("\x1b[1m", "\x1b[0m") } else { ("", "") };
    let _ = writeln!(
        out,
        "  {bold}{}{reset}  peak {} · {} in {:.1} s",
        format_speed(result),
        format_speed(peak.max(result)),
        format_bytes(bytes),
        end,
    );
    let shares: Vec<String> = sources
        .iter()
        .map(|s| {
            let share = s.bytes.load(Relaxed) as f64 / bytes as f64 * 100.0;
            format!("{} {share:.0}%", s.name)
        })
        .collect();
    let _ = writeln!(out, "  {}", shares.join(" · "));
    let _ = out.flush();
    print_warnings(&sources);
    // Streams are still downloading; exiting is what stops them.
    std::process::exit(0);
}

/// Failed requests are always reported. The result is only suspect if no source
/// delivered cleanly, since one clean source can still saturate the line.
fn print_warnings(sources: &[Arc<Source>]) {
    let clean_source = sources
        .iter()
        .any(|s| s.errors.load(Relaxed) == 0 && s.bytes.load(Relaxed) > 0);
    let note = if clean_source { "" } else { "; speed may read low" };
    for source in sources {
        let errors = source.errors.load(Relaxed);
        if errors > 0 {
            let reason = match source.last_status.load(Relaxed) {
                0 => "network error".to_owned(),
                status => format!("HTTP {status}"),
            };
            eprintln!(
                "  ! {}: {errors} failed request(s), last: {reason}{note}",
                source.name
            );
        }
    }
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
        let source = Source::new("test");
        assert_eq!(fetch_once(&agent(), &url, &source), Ok(()));
        assert_eq!(source.bytes.load(Relaxed), body as u64);
    }

    #[test]
    fn rate_limit_response_is_a_failure_and_its_body_is_not_counted() {
        let url = serve("HTTP/1.1 429 Too Many Requests", 100);
        let source = Source::new("test");
        assert_eq!(fetch_once(&agent(), &url, &source), Err(429));
        assert_eq!(source.bytes.load(Relaxed), 0);
    }

    #[test]
    fn stream_stops_when_the_server_refuses_it() {
        let url = serve("HTTP/1.1 429 Too Many Requests", 0);
        let source = Source::new("test");
        run_stream(&url, &source); // Would hang here if it kept retrying.
        assert_eq!(source.errors.load(Relaxed), 1);
        assert_eq!(source.last_status.load(Relaxed), 429);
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
        let source = Source::new("test");
        let url = format!("http://127.0.0.1:{port}/");
        assert_eq!(fetch_once(&agent(), &url, &source), Err(0));
        assert_eq!(source.bytes.load(Relaxed), 400);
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
        assert!(!has_settled(&samples(5.0, |t| 100.0 + t * 100.0)), "ramping");
        assert!(!has_settled(&samples(5.0, |_| 0.0)), "stalled");
    }

    #[test]
    fn formats_units() {
        assert_eq!(format_speed(4_230_000.0), "4.2 Mbps");
        assert_eq!(format_speed(842_000_000.0), "842 Mbps");
        assert_eq!(format_speed(1_240_000_000.0), "1.24 Gbps");
        assert_eq!(format_bytes(420_000_000), "420 MB");
        assert_eq!(format_bytes(1_230_000_000), "1.2 GB");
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
