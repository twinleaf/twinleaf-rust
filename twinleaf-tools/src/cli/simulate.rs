//! The arguments of `tio simulate`.

use std::path::PathBuf;

use clap::{Parser, ValueEnum};
use twinleaf::sim::{Config, Listen};
use twinleaf::DeviceRoute;
use twinleaf_device::sim::simulated;

use super::{nonneg_f64, parse_device_route, positive_f64, ListenOn};

#[derive(Parser, Clone, Debug)]
pub struct SimulateCli {
    /// Sample rate in Hz
    #[arg(
        long = "samplerate",
        alias = "sample-rate",
        default_value_t = Config::default().samplerate,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    pub(crate) samplerate: u32,

    /// Initial sine wave frequency in Hz
    #[arg(long = "frequency", default_value_t = Config::default().frequency, value_parser = nonneg_f64)]
    pub(crate) frequency: f64,

    /// Initial sine wave amplitude in V
    #[arg(long = "amplitude", default_value_t = Config::default().amplitude, value_parser = nonneg_f64)]
    pub(crate) amplitude: f64,

    /// Initial white noise level in V/sqrt(Hz)
    #[arg(long = "noise", default_value_t = Config::default().noise, value_parser = nonneg_f64)]
    pub(crate) noise: f64,

    /// Initial precession frequency of the FID capture in Hz
    #[arg(long = "fid-frequency", default_value_t = Config::default().fid_frequency, value_parser = nonneg_f64)]
    pub(crate) fid_frequency: f64,

    /// Initial decay time T2 of the FID capture in seconds
    #[arg(long = "fid-t2", default_value_t = Config::default().fid_t2, value_parser = positive_f64)]
    pub(crate) fid_t2: f64,

    /// Initial amplitude of the FID capture in V
    #[arg(long = "fid-amplitude", default_value_t = Config::default().fid_amplitude, value_parser = nonneg_f64)]
    pub(crate) fid_amplitude: f64,

    /// Initial noise in each sample of the FID capture in V
    #[arg(long = "fid-noise", default_value_t = Config::default().fid_noise, value_parser = nonneg_f64)]
    pub(crate) fid_noise: f64,

    /// Segment duration in seconds
    #[arg(
        long = "segment-seconds",
        default_value_t = Config::default().segment_seconds,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    pub(crate) segment_seconds: u32,

    /// Port to listen on
    #[arg(long = "port", default_value = "7855")]
    pub(crate) port: u16,

    /// Interfaces to listen on
    #[arg(long = "listen", value_enum, default_value_t = ListenOn::All)]
    pub(crate) listen: ListenOn,

    /// Serve over TCP, one connection at a time, in place of UDP
    #[arg(long = "tcp", overrides_with = "udp")]
    pub(crate) tcp: bool,

    /// Serve over UDP, as by default
    #[arg(long = "udp", overrides_with = "tcp")]
    pub(crate) udp: bool,

    /// Disable random sample drops (the 'd' key still drops one manually)
    #[arg(long = "no-drop")]
    pub(crate) no_drop: bool,

    /// Routes of the simulated devices, comma-separated (e.g. `/,/0,/1,/1/0`). A route left out has no device and answers nothing, like a hub port with nothing plugged in
    #[arg(
        long = "layout",
        value_delimiter = ',',
        default_value = "/",
        value_parser = parse_device_route,
    )]
    pub(crate) layout: Vec<DeviceRoute>,

    /// The kind of firmware the devices take, as a real device of that kind does
    #[arg(long = "upload", value_enum, default_value_t = UploadKind::Image)]
    pub(crate) upload: UploadKind,

    /// Write the doc comment over each of the simulated board's settings to FILE, as JSON with the
    /// developer ones sealed, and exit
    #[arg(long = "sentences", value_name = "FILE")]
    pub(crate) sentences: Option<PathBuf>,

    /// The name the devices report as `dev.name`, at most 32 bytes
    #[arg(long = "name", default_value_t = Config::default().name, value_parser = name)]
    pub(crate) name: String,

    /// The build the devices report in `dev.desc`, as DATE/BUILD. A build that contains DEV is a development build
    #[arg(
        long = "build",
        value_name = "DATE/BUILD",
        default_value_t = Config::default().build,
        value_parser = build
    )]
    pub(crate) build: String,
}

impl SimulateCli {
    /// What the layout comes up with, its randomness following `seed`.
    pub fn config(&self, seed: u64) -> Config {
        Config {
            samplerate: self.samplerate,
            frequency: self.frequency,
            amplitude: self.amplitude,
            noise: self.noise,
            fid_frequency: self.fid_frequency,
            fid_t2: self.fid_t2,
            fid_amplitude: self.fid_amplitude,
            fid_noise: self.fid_noise,
            segment_seconds: self.segment_seconds,
            no_drop: self.no_drop,
            upload: match self.upload {
                UploadKind::Image => simulated::UploadKind::Image,
                UploadKind::Signed => simulated::UploadKind::Signed,
            },
            name: self.name.clone(),
            build: self.build.clone(),
            seed,
            layout: self.layout.clone(),
            ..Config::default()
        }
    }

    /// The port the layout is served on.
    pub fn listen(&self) -> Listen {
        let at = (self.listen.ipv4(), self.port).into();
        match self.tcp {
            true => Listen::Tcp(at),
            false => Listen::Udp(at),
        }
    }
}

/// The longest name `dev.name` holds.
const NAME_MAX: usize = 32;

/// Parses a name of at most [`NAME_MAX`] bytes.
fn name(text: &str) -> Result<String, String> {
    match text.len() <= NAME_MAX {
        true => Ok(text.to_string()),
        false => Err(format!("a name is at most {NAME_MAX} bytes")),
    }
}

/// The longest build `dev.desc` holds beside the rest of the description.
const BUILD_MAX: usize = 64;

/// Parses a build of at most [`BUILD_MAX`] bytes.
fn build(text: &str) -> Result<String, String> {
    match text.len() <= BUILD_MAX {
        true => Ok(text.to_string()),
        false => Err(format!("a build is at most {BUILD_MAX} bytes")),
    }
}

/// What kind of firmware image a simulated device takes.
#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum UploadKind {
    /// Images in the chunked format tl-chibi firmware takes, whose chunks carry their own envelope
    Image,
    /// Signed packages for board `tio-test`, as a device built on twinleaf-device takes
    Signed,
}
