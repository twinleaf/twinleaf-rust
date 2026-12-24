//! tio simulate
//!
//! Simulates a small Twinleaf device that publishes a noisy sine wave on stream 1,
//! and serves captures of it, of a free induction decay and of that decay's phase.
//! With `--layout`, it simulates one such device at each route given, all
//! behind the one port, as a hub and the devices on its ports are.
//!
//! The layout is the one `twinleaf::sim` serves, over UDP or, with `--tcp`,
//! TCP, from a thread at the priority of the threads that carry packets, so
//! other work on a busy machine does not hold the samples up. A thread of its
//! own waits on the keyboard, and the keys ask the devices from within.

use crate::SimulateCli;
use eyre::WrapErr;
use ratatui::crossterm::{
    event::{self, Event, KeyCode, KeyEventKind, KeyModifiers},
    terminal::{disable_raw_mode, enable_raw_mode},
};
use std::collections::BTreeSet;
use std::io::{self, Write};
use std::path::Path;
use std::sync::{mpsc, Arc};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use twinleaf::proto::DeviceRoute;
use twinleaf::sim::{self, Bench, Served, Watch};
use twinleaf::tio::packet::Packet;
use twinleaf_device::sim::simulated;
use twinleaf_device::sim::tree;

// In raw mode, '\n' does not reliably return the cursor to column 0.
macro_rules! terminal_println {
    ($($arg:tt)*) => {
        $crate::tools::simulate::terminal_print_line(format_args!($($arg)*))
    };
}

macro_rules! terminal_eprintln {
    ($($arg:tt)*) => {
        $crate::tools::simulate::terminal_error_line(format_args!($($arg)*))
    };
}

pub fn run_simulate(cli: SimulateCli) -> eyre::Result<()> {
    let seed = unix_duration().as_nanos() as u64 ^ u64::from(cli.port).rotate_left(32);
    let config = cli.config(seed);
    if let Some(file) = &cli.sentences {
        return write_sentences(&config, file);
    }
    let bench = Bench::new(&config, 0, Arc::new(())).map_err(|why| eyre::eyre!(why))?;
    // Raw mode takes Ctrl-C as a key, so it is on only while the keys are read.
    let keyboard = RawModeGuard::enable().and_then(|guard| Ok((guard, keys()?)));
    let (raw_mode, commands) = match keyboard {
        Ok((guard, commands)) => (Some(guard), Some(commands)),
        Err(err) => {
            terminal_eprintln!("keyboard shortcuts disabled: {err}");
            (None, None)
        }
    };
    let terminal = Arc::new(Terminal::default());
    let served =
        Served::new(config, cli.listen(), terminal.clone()).map_err(|why| eyre::eyre!(why))?;
    banner(&cli, &bench, &served.url, raw_mode.is_some());
    for command in commands.iter().flat_map(mpsc::Receiver::iter) {
        if !terminal.obey(command, &cli.layout) {
            terminal_println!("stopping tio test");
            return Ok(());
        }
    }
    loop {
        std::thread::park();
    }
}

/// Writes the [`simulated::sentences`] of `config` to `file`.
fn write_sentences(config: &sim::Config, file: &Path) -> eyre::Result<()> {
    let sentences = simulated::sentences(config).map_err(|name| {
        eyre::eyre!("the sentence of {name} names a developer entry, so reword it")
    })?;
    let named = |said: &[(&str, &str)]| {
        (said.iter())
            .map(|&(name, sentence)| (name.to_string(), sentence.into()))
            .collect::<serde_json::Map<_, _>>()
    };
    let json = serde_json::json!({
        "tables": sentences.tables.map(|hash| format!("{hash:08x}")),
        "groups": named(&sentences.groups),
        "settings": named(&sentences.settings),
    });
    let text = serde_json::to_string_pretty(&json)? + "\n";
    std::fs::write(file, text).wrap_err_with(|| format!("cannot write {}", file.display()))
}

/// What a person at the terminal sees the layout do, and what their keys ask of it.
#[derive(Default)]
struct Terminal {
    asks: sim::Asks,
}

impl Watch for Terminal {
    fn saw(&self, _boot: u32, event: sim::Event<'_>) {
        match event {
            sim::Event::Connected(peer) => terminal_println!("client connected: {peer}"),
            sim::Event::Ended(peer) => terminal_println!("client disconnected: {peer}"),
            sim::Event::Note(note) => terminal_println!("{note}"),
            sim::Event::Booted { .. }
            | sim::Event::Refused(_)
            | sim::Event::Received(_)
            | sim::Event::Sent(_) => {}
        }
    }

    fn inject(&self) -> Vec<Packet> {
        self.asks.inject()
    }
}

impl Terminal {
    /// Asks every device of `layout` what `command` asks of it, and returns `false` once it asks
    /// to quit.
    fn obey(&self, command: Command, layout: &[DeviceRoute]) -> bool {
        let name = match command {
            Command::Drop => "test.drop",
            Command::Reboot => "dev.reboot",
            Command::Quit => return false,
        };
        layout
            .iter()
            .for_each(|&route| self.asks.ask(route, name, &[]));
        true
    }
}

/// What a key asks of the simulator.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Command {
    /// Every device drops one sample now.
    Drop,
    /// Every device reboots.
    Reboot,
    Quit,
}

/// Starts the thread that reads the keyboard, and returns the commands its
/// keys ask for. The thread waits on the terminal, so the loop that sends
/// the samples never does.
fn keys() -> io::Result<mpsc::Receiver<Command>> {
    let (asked, commands) = mpsc::channel();
    std::thread::Builder::new()
        .name("tio-simulate keys".to_string())
        .spawn(move || loop {
            let command = match event::read() {
                Ok(Event::Key(key)) if key.kind == KeyEventKind::Press => match key.code {
                    KeyCode::Char('d') => Command::Drop,
                    KeyCode::Char('r') => Command::Reboot,
                    KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                        Command::Quit
                    }
                    _ => continue,
                },
                Ok(_) => continue,
                Err(_) => return,
            };
            if asked.send(command).is_err() {
                return;
            }
        })?;
    Ok(commands)
}

struct RawModeGuard;

impl RawModeGuard {
    fn enable() -> io::Result<Self> {
        enable_raw_mode()?;
        Ok(Self)
    }
}

impl Drop for RawModeGuard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
    }
}

fn terminal_print_line(args: std::fmt::Arguments<'_>) {
    let mut stdout = io::stdout().lock();
    let _ = write!(stdout, "{args}\r\n");
    let _ = stdout.flush();
}

fn terminal_error_line(args: std::fmt::Arguments<'_>) {
    let mut stderr = io::stderr().lock();
    let _ = write!(stderr, "{args}\r\n");
    let _ = stderr.flush();
}

fn unix_duration() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

/// Prints what the devices stream. Every device of a layout streams the
/// same.
fn print_streams(cli: &SimulateCli, bench: &Bench) {
    let board = bench.devices()[0].board();
    terminal_println!(
        "  stream 1: 2 waveform channels, amplitude={} V frequency={} Hz noise={} V/sqrt(Hz) samplerate={} Hz segment={} s",
        board.amplitude(),
        board.frequency(),
        board.noise(),
        cli.samplerate,
        cli.segment_seconds
    );
    terminal_println!(
        "  stream 2: status={} signal_level={} session, and the thermostat's state and faults",
        board.status(),
        simulated::SIGNAL_LEVEL
    );
    terminal_println!(
        "  stream 3: aux triangle/sawtooth at {} Hz sampled at {} Hz",
        simulated::AUX_WAVE_FREQUENCY,
        board.aux_rate()
    );
    if cli.no_drop {
        terminal_println!("  random sample drops disabled (--no-drop)");
    } else {
        terminal_println!(
            "  randomly dropping one sample from each sample clock about once per minute"
        );
    }
    terminal_println!(
        "  capture buffer: test.capture(-1) trigger, test.capture(-2) status, \
         test.capture(-3) metadata, {}-{} f32 samples, ~{:.1}s delay",
        simulated::CAPTURE_SAMPLES_MIN,
        simulated::CAPTURE_SAMPLES_MAX,
        simulated::CAPTURE_DELAY_NS as f64 / 1e9
    );
    terminal_println!(
        "  capture fid.capture: one FID shot, {} i16 samples at {} MS/s, frequency={} Hz T2={} s amplitude={} V noise={} V, ready {} ms after its trigger",
        simulated::FID_SAMPLES,
        simulated::FID_SAMPLE_RATE / 1e6,
        board.fid_frequency(),
        board.decay().t2,
        board.decay().amplitude,
        board.decay().noise,
        simulated::FID_DELAY_NS as f64 / 1e6
    );
    terminal_println!(
        "  capture phase.capture: the unwrapped phase of such a shot, {} f32 samples in rad",
        simulated::FID_SAMPLES
    );
    match cli.upload {
        crate::UploadKind::Image => {
            terminal_println!(
                "  firmware upload: tl-chibi compatible images (--upload signed for packages)"
            )
        }
        crate::UploadKind::Signed => {
            let text = |bytes: &[u8]| {
                String::from_utf8_lossy(bytes)
                    .trim_end_matches('\0')
                    .to_string()
            };
            terminal_println!(
                "  firmware upload: signed development packages, magic {:?} board {:?} revision {}, signature unchecked",
                text(simulated::PACKAGE.magic.as_bytes()),
                text(simulated::PACKAGE.board_id.as_bytes()),
                simulated::PACKAGE.hw_rev.value()
            )
        }
    }
}

/// Prints where the layout listens, what it streams and how to reach it.
fn banner(cli: &SimulateCli, bench: &Bench, url: &str, keys: bool) {
    terminal_println!("tio test listening on {url}");
    let routes: BTreeSet<DeviceRoute> = cli.layout.iter().copied().collect();
    match &routes.iter().collect::<Vec<_>>()[..] {
        [route] if route.is_empty() => {}
        [route] => terminal_println!("  device at {route}"),
        routes => {
            let routes: Vec<String> = routes.iter().map(|route| route.to_string()).collect();
            terminal_println!("  devices at {}", routes.join(", "));
        }
    }
    let missing: BTreeSet<DeviceRoute> = (routes.iter())
        .filter_map(|route| tree::missing_parent(&routes, route))
        .collect();
    for parent in missing {
        terminal_println!("  no device at {parent}: it answers nothing and sends no heartbeat");
    }
    print_streams(cli, bench);
    if keys {
        terminal_println!(
            "  press d to drop one sample now (test.drop), r to reboot (dev.reboot), Ctrl-C to quit"
        );
    }
    let (scheme, port) = (&url[..3], url.rsplit(':').next().unwrap_or_default());
    terminal_println!("  connect with: tio proxy {scheme}://127.0.0.1:{port}");
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use std::net::Ipv4Addr;
    use twinleaf::proto::rpc::Method;
    use twinleaf::tio::packet::Payload;

    /// A drop and a reboot are asked of every device of the layout and go on, and a quit ends
    /// the loop.
    #[test]
    fn a_command_asks_every_device_or_quits() {
        let layout: Vec<DeviceRoute> = ["/", "/0"]
            .iter()
            .map(|route| route.parse().unwrap())
            .collect();
        let terminal = Terminal::default();
        let asked = |command| {
            let obeyed = terminal.obey(command, &layout);
            let asks = terminal.inject();
            let named = asks.iter().map(|ask| match ask.payload() {
                Payload::RpcRequest(request) => match request.method {
                    Method::ByName(name) => {
                        (ask.route(), String::from_utf8_lossy(name).into_owned())
                    }
                    Method::ById(id) => panic!("{id:?} asked"),
                },
                payload => panic!("{payload:?} asked"),
            });
            (obeyed, named.collect::<Vec<_>>())
        };
        let each = |name: &str| {
            layout
                .iter()
                .map(|&route| (route, name.to_string()))
                .collect::<Vec<_>>()
        };
        assert_eq!(asked(Command::Drop), (true, each("test.drop")));
        assert_eq!(asked(Command::Reboot), (true, each("dev.reboot")));
        assert_eq!(asked(Command::Quit), (false, Vec::new()));
    }

    /// The simulator listens on every interface at UDP port 7855 unless told otherwise, and
    /// `--tcp` and `--udp` choose its transport, the last given winning.
    #[test]
    fn the_simulator_listens_where_listen_says() {
        let listen =
            |args: &[&str]| SimulateCli::parse_from(["tio-simulate"].iter().chain(args)).listen();
        let all = (Ipv4Addr::UNSPECIFIED, 7855).into();
        assert_eq!(listen(&[]), sim::Listen::Udp(all));
        assert_eq!(listen(&["--tcp"]), sim::Listen::Tcp(all));
        assert_eq!(listen(&["--tcp", "--udp"]), sim::Listen::Udp(all));
        let loopback = (Ipv4Addr::LOCALHOST, 0).into();
        assert_eq!(
            listen(&["--listen", "loopback", "--port", "0", "--tcp"]),
            sim::Listen::Tcp(loopback)
        );
    }
}
