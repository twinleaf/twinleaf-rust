//! The `tio rpc` subcommand and its `list`, `get`, and `dump` subcommands,
//! which call device RPCs from [`run_rpc`].

use std::io::Write;

use crate::tools::upgrade::confirm;
use crate::{ProxyHelp, RPCSubcommands, RpcCli, TioOpts};
use clap::Subcommand;
use color_eyre::Help;
use eyre::WrapErr;
use serde_json::{json, Value};
use twinleaf::device::rpc::{
    pipelined, CallError, RpcAccess, RpcDescriptor, RpcInfo, RpcMetaExt, RpcMetaFlags, RpcRegistry,
    RpcValue, RpcValueType, RpcValueTypeExt, READ_WINDOW,
};
use twinleaf::device::Device;
use twinleaf::Connection;

pub fn run_rpc(rpc_cli: RpcCli) -> eyre::Result<()> {
    match rpc_cli.subcommands {
        Some(RPCSubcommands::List {
            tio,
            patterns,
            all,
            json,
        }) => list_rpcs(&tio, &patterns, all, json),
        Some(RPCSubcommands::Get {
            tio,
            patterns,
            all,
            json,
        }) => get_rpcs(&tio, &patterns, all, json),
        Some(RPCSubcommands::Dump { tio, rpc_name }) => rpc_dump(&tio, &rpc_name),
        None => rpc(rpc_cli),
    }
}

/// A dotted prefix or glob over RPC names. It selects each name it matches
/// and every name under one, as `therm` selects `therm.enable`.
struct NamePattern {
    text: String,
    node: glob::Pattern,
    subtree: glob::Pattern,
}

impl NamePattern {
    fn new(text: &str) -> eyre::Result<NamePattern> {
        let path = text.replace('.', "/");
        let compile = |glob: &str| {
            glob::Pattern::new(glob).wrap_err_with(|| format!("invalid pattern {text:?}"))
        };
        Ok(NamePattern {
            text: text.to_string(),
            node: compile(&path)?,
            subtree: compile(&format!("{path}/**"))?,
        })
    }

    fn matches(&self, name: &str) -> bool {
        let path = name.replace('.', "/");
        let options = glob::MatchOptions {
            require_literal_separator: true,
            ..Default::default()
        };
        self.node.matches_with(&path, options) || self.subtree.matches_with(&path, options)
    }
}

/// Returns the entries of `registry` that `patterns` select, in name order,
/// for a device that is `unlocked` or not. A hidden entry is selected under
/// `all`, or by a pattern that selects nothing else.
fn select<'a>(
    registry: &'a RpcRegistry,
    patterns: &[NamePattern],
    all: bool,
    unlocked: bool,
) -> Vec<&'a RpcDescriptor> {
    let hidden = |desc: &RpcDescriptor| is_hidden(desc, unlocked);
    let explicit: Vec<bool> = patterns
        .iter()
        .map(|pattern| {
            registry
                .iter()
                .filter(|desc| pattern.matches(&desc.full_name))
                .all(hidden)
        })
        .collect();
    registry
        .iter()
        .filter(|desc| {
            patterns.iter().zip(&explicit).any(|(pattern, &explicit)| {
                pattern.matches(&desc.full_name) && (all || explicit || !hidden(desc))
            })
        })
        .collect()
}

/// Whether listing and reading leave `desc` out unless asked, as they do a
/// protocol entry, and a privileged one while the device is not `unlocked`
/// and so refuses that call.
fn is_hidden(desc: &RpcDescriptor, unlocked: bool) -> bool {
    let privileged = desc.meta.flags().contains(RpcMetaFlags::PRIVILEGED);
    desc.is_protocol() || (privileged && !unlocked)
}

/// Returns whether `device` has unlocked privileged access, as a read of
/// `dev.priv` says. A device that cannot say is taken to list only what it
/// grants, as older firmware does.
fn unlocked(device: &Device) -> bool {
    device
        .get::<u8>("dev.priv")
        .map_or(true, |unlocked| unlocked != 0)
}

/// The type `desc` declares as `tio rpc list` names it, or `None` for none.
fn type_name(desc: &RpcDescriptor) -> Option<String> {
    Some(desc.meta.type_str()).filter(|name| !name.is_empty())
}

/// The JSON object `tio rpc list --json` prints for `desc` of `registry`.
fn describe(registry: &RpcRegistry, desc: &RpcDescriptor) -> Value {
    let flags = desc.meta.flags();
    let mut info = json!(RpcInfo::new(registry, desc));
    // It says a place in a list the array does not hold.
    info.as_object_mut().map(|info| info.shift_remove("group"));
    info["announced"] = json!(flags.contains(RpcMetaFlags::ANNOUNCED));
    info["privileged"] = json!(flags.contains(RpcMetaFlags::PRIVILEGED));
    info
}

/// Compiles `texts`, or `**` for every name when there are none.
fn compile(texts: &[String]) -> eyre::Result<Vec<NamePattern>> {
    match texts {
        [] => Ok(vec![NamePattern::new("**")?]),
        texts => texts.iter().map(|text| NamePattern::new(text)).collect(),
    }
}

fn load_registry(device: &Device) -> eyre::Result<std::sync::Arc<RpcRegistry>> {
    device
        .rpc_registry()
        .wrap_err("failed to query RPC registry")
        .with_proxy_help()
}

fn list_rpcs(tio: &TioOpts, patterns: &[String], all: bool, json: bool) -> eyre::Result<()> {
    let patterns = compile(patterns)?;
    let connection = Connection::open(&tio.root)?;
    let device = connection.device(tio.route);
    let registry = load_registry(&device)?;
    let selected = select(&registry, &patterns, all, unlocked(&device));

    if json {
        let rows: Vec<Value> = (selected.into_iter())
            .map(|desc| describe(&registry, desc))
            .collect();
        println!("{}", serde_json::to_string_pretty(&rows)?);
        return Ok(());
    }
    for desc in selected {
        let (access, kind) = (desc.meta.perm_str(), desc.meta.type_str());
        let facts = RpcInfo::new(&registry, desc).facts().join(", ");
        let line = format!("{access} {}({kind})  {facts}", desc.full_name);
        println!("{}", line.trim_end());
    }
    Ok(())
}

/// One value `tio rpc get` read, or why it has none.
struct Reading {
    name: String,
    kind: Option<String>,
    value: Result<RpcValue, String>,
}

/// Reads every readable entry `patterns` select through `device`, pipelined,
/// followed by a failed reading for each pattern that selected none.
fn read_selected(
    device: &Device,
    registry: &RpcRegistry,
    patterns: &[NamePattern],
    all: bool,
) -> Vec<Reading> {
    let readable: Vec<&RpcDescriptor> = select(registry, patterns, all, unlocked(device))
        .into_iter()
        .filter(|desc| desc.is_readable())
        .collect();
    let replies = pipelined(
        readable
            .iter()
            .map(|desc| device.submit(&desc.full_name, &[])),
        READ_WINDOW,
    );
    let reads = readable.iter().zip(replies).map(|(desc, reply)| Reading {
        name: desc.full_name.clone(),
        kind: type_name(desc),
        value: reply.map_err(|error| error.to_string()).and_then(|bytes| {
            desc.meta
                .kind()
                .decode_shortest(&bytes)
                .map_err(|error| error.to_string())
        }),
    });
    let unmatched = patterns
        .iter()
        .filter(|pattern| !readable.iter().any(|desc| pattern.matches(&desc.full_name)))
        .map(|pattern| Reading {
            name: pattern.text.clone(),
            kind: None,
            value: Err("matches no readable RPC".to_string()),
        });
    reads.chain(unmatched).collect()
}

/// The JSON object `tio rpc get --json` prints for `reading`. A float that
/// is NaN or infinite is its text `NaN`, `inf` or `-inf`.
fn reading_json(reading: &Reading) -> Value {
    match &reading.value {
        Ok(RpcValue::F64(x)) if !x.is_finite() => {
            json!({"name": reading.name, "type": reading.kind, "value": x.to_string()})
        }
        Ok(value) => {
            json!({"name": reading.name, "type": reading.kind, "value": value.to_json()})
        }
        Err(error) => json!({"name": reading.name, "type": reading.kind, "error": error}),
    }
}

fn get_rpcs(tio: &TioOpts, patterns: &[String], all: bool, json: bool) -> eyre::Result<()> {
    let patterns = compile(patterns)?;
    let connection = Connection::open(&tio.root)?;
    let device = connection.device(tio.route);
    let registry = load_registry(&device)?;
    let readings = read_selected(&device, &registry, &patterns, all);

    if json {
        let rows: Vec<Value> = readings.iter().map(reading_json).collect();
        println!("{}", serde_json::to_string_pretty(&rows)?);
    } else {
        for reading in &readings {
            match &reading.value {
                Ok(value) => println!("{} = {}", reading.name, value),
                Err(error) => println!("{} = <error: {}>", reading.name, error),
            }
        }
    }
    match readings
        .iter()
        .filter(|reading| reading.value.is_err())
        .count()
    {
        0 => Ok(()),
        failed => Err(eyre::eyre!("{failed} of {} reads failed", readings.len())),
    }
}

/// Returns the type the RPC `name` takes or replies with, as
/// [`Device::rpc_type`] finds it. A name it does not find is a string.
fn infer_rpc_type(name: &str, device: &Device, kind: &str) -> RpcValueType {
    device.rpc_type(name).unwrap_or_else(|| {
        println!("Unknown RPC {kind} type, assuming 'string'. Use -t/-T to override.");
        RpcValueType::String { max_len: None }
    })
}

fn rpc(cli: RpcCli) -> eyre::Result<()> {
    let connection = Connection::open(&cli.tio.root)?;
    let device = connection.device(cli.tio.route);
    let presence = cli.debug.then(|| device.presence_updates());

    let outcome = call_and_print(&device, &cli);

    if let Some(presence) = presence {
        while let Ok(Some(presence)) = presence.try_recv() {
            println!("{}: {presence:?}", cli.tio.route);
        }
    }
    outcome
}

/// Whether `device` wants a person asked before `name` is called with `arg`,
/// its encoded argument, as its table says. A call with none that its metadata
/// calls a read goes without the table, as does one the device knows nothing of.
fn asks(device: &Device, name: &str, arg: &[u8]) -> bool {
    let runs = |access| matches!(access, RpcAccess::WriteOnly | RpcAccess::Action);
    if arg.is_empty() && !(device.rpc_meta(name)).is_ok_and(|meta| runs(meta.access())) {
        return false;
    }
    let table = device.rpc_registry().ok();
    table.is_some_and(|table| table.find(name).is_some_and(|desc| desc.asks(arg)))
}

fn call_and_print(device: &Device, cli: &RpcCli) -> eyre::Result<()> {
    let rpc_name = cli.rpc_name.as_deref().unwrap_or_default();
    let req_type = cli.req_type.or_else(|| {
        cli.rpc_arg
            .is_some()
            .then(|| infer_rpc_type(rpc_name, device, "arg"))
    });

    let arg_bytes = match (cli.rpc_arg.as_deref(), req_type) {
        (None, _) => Vec::new(),
        (Some(s), Some(t)) => t
            .encode_text(s)
            .wrap_err_with(|| format!("could not encode argument for RPC {}", rpc_name))?,
        (Some(_), None) => unreachable!("req_type is set whenever rpc_arg is present"),
    };

    if asks(device, rpc_name, &arg_bytes) {
        let prompt = format!("The device asks to be sure first. Call {rpc_name}?");
        let agreed = confirm(&prompt, cli.yes)
            .wrap_err_with(|| format!("a person has to agree before {rpc_name} is called"))
            .suggestion("pass --yes to call it with no question, once a person agreed")?;
        eyre::ensure!(agreed, "{rpc_name} was not called");
    }

    let called = device
        .raw_rpc(rpc_name, &arg_bytes)
        .wrap_err_with(|| format!("RPC {} failed", rpc_name));
    // Clap reads a subcommand's name as an RPC name once an option comes first.
    let reply = match RPCSubcommands::has_subcommand(rpc_name) {
        true => called.suggestion(format!(
            "put options after it: `tio rpc {rpc_name} -r <url>`"
        )),
        false => called.with_proxy_help(),
    }?;

    if !reply.is_empty() {
        let rep_type = cli
            .rep_type
            .or(req_type)
            .unwrap_or_else(|| infer_rpc_type(rpc_name, device, "ret"));
        let value = rep_type
            .decode(&reply)
            .wrap_err_with(|| format!("could not decode reply from RPC {}", rpc_name))?;
        println!("Reply: {}", value.to_text());
    }
    println!("OK");
    Ok(())
}

fn rpc_dump(tio: &TioOpts, rpc_name: &str) -> eyre::Result<()> {
    let connection = Connection::open(&tio.root)?;
    let device = connection.device(tio.route);

    let mut full_reply = vec![];

    for i in 0u16..=65535u16 {
        match device.raw_rpc(rpc_name, i.to_le_bytes().as_ref()) {
            Ok(mut rep) => full_reply.append(&mut rep),
            Err(CallError::DeviceError(err)) => {
                if let twinleaf::proto::rpc::RpcError::Invalid = err.error {
                    break;
                } else {
                    return Err(eyre::Report::new(CallError::DeviceError(err))
                        .wrap_err(format!("RPC {} failed at chunk {}", rpc_name, i)));
                }
            }
            Err(e) => {
                return Err(eyre::Report::new(e)
                    .wrap_err(format!("RPC {} failed at chunk {}", rpc_name, i)));
            }
        }
    }

    if let Ok(s) = std::str::from_utf8(&full_reply) {
        println!("{}", s);
    } else {
        std::io::stdout()
            .write(&full_reply)
            .wrap_err("failed to write dump to stdout")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use twinleaf::device::rpc::{RpcMeta, STANDARD};
    use twinleaf::DeviceRoute;

    fn entry(name: &str, kind: RpcValueType, flags: &[RpcMetaFlags]) -> RpcDescriptor {
        let flags = flags
            .iter()
            .fold(RpcMetaFlags::default(), |all, flag| all | *flag);
        RpcDescriptor::from_meta(RpcMeta::typed(kind, flags).bits(), name.to_string())
    }

    /// The standard table, as a device lists it, and a board's own entries.
    fn registry() -> RpcRegistry {
        use RpcMetaFlags as F;
        let f32 = RpcValueType::Float { size: 4 };
        let setting = [F::READABLE, F::WRITABLE, F::ANNOUNCED];
        let standard = STANDARD
            .iter()
            .map(|spec| RpcDescriptor::from_meta(spec.metadata(), spec.name.to_string()));
        let board = [
            entry("therm.enable", RpcValueType::Bool, &setting),
            entry("therm.temp", f32, &[F::READABLE, F::ANNOUNCED]),
            entry("thermal.limit", f32, &setting),
            entry("cell.0.setpoint", f32, &setting),
            entry("cell.1.setpoint", f32, &setting),
            entry("cell.1.gain", f32, &setting),
            entry("cell.1.lock.enable", RpcValueType::Bool, &setting),
            entry("diag.adc.raw", f32, &[F::READABLE, F::PRIVILEGED]),
            entry("legacy.value", f32, &[F::READABLE, F::WRITABLE]),
        ];
        RpcRegistry::new(standard.chain(board).collect())
    }

    fn selected(patterns: &[&str], all: bool) -> Vec<String> {
        let texts: Vec<String> = patterns.iter().map(|text| text.to_string()).collect();
        select(&registry(), &compile(&texts).unwrap(), all, false)
            .into_iter()
            .map(|desc| desc.full_name.clone())
            .collect()
    }

    #[test]
    fn a_prefix_selects_its_name_and_everything_under_it() {
        assert_eq!(selected(&["therm"], false), ["therm.enable", "therm.temp"]);
        assert_eq!(selected(&["therm.enable"], false), ["therm.enable"]);
        assert_eq!(selected(&["cell.1"], false).len(), 3);
    }

    #[test]
    fn a_star_matches_one_level_and_a_double_star_any() {
        assert_eq!(selected(&["*.enable"], false), ["therm.enable"]);
        assert_eq!(
            selected(&["**.enable"], false),
            ["cell.1.lock.enable", "therm.enable"]
        );
        assert_eq!(
            selected(&["cell.*.setpoint"], false),
            ["cell.0.setpoint", "cell.1.setpoint"]
        );
    }

    #[test]
    fn protocol_entries_and_locked_privileged_ones_are_hidden_unless_asked_for() {
        let everything = selected(&[], false);
        assert!(everything.contains(&"dev.name".to_string()));
        for hidden in [
            "rpc.listinfo",
            "dev.systime",
            "dev.priv.password",
            "diag.adc.raw",
        ] {
            assert!(!everything.contains(&hidden.to_string()), "{hidden} shown");
        }
        let table = registry();
        let unlocked = select(&table, &compile(&[]).unwrap(), false, true);
        assert!(unlocked.iter().any(|desc| desc.full_name == "diag.adc.raw"));
        assert!(!unlocked.iter().any(|desc| desc.full_name == "rpc.listinfo"));
        assert!(selected(&[], true).contains(&"rpc.listinfo".to_string()));
        assert_eq!(selected(&["diag"], false), ["diag.adc.raw"]);
        assert!(!selected(&["dev"], false).contains(&"dev.systime".to_string()));
        assert_eq!(selected(&["rpc.*"], false), ["rpc.hash"]);
        assert_eq!(selected(&["dev.systime"], false), ["dev.systime"]);
    }

    #[test]
    fn get_writes_a_float_json_cannot_hold_as_its_text() {
        let spelled = |x: f64| {
            let reading = Reading {
                name: "x".to_string(),
                kind: Some("f64".to_string()),
                value: Ok(RpcValue::F64(x)),
            };
            reading_json(&reading)["value"].clone()
        };
        assert_eq!(spelled(f64::INFINITY), json!("inf"));
        assert_eq!(spelled(f64::NEG_INFINITY), json!("-inf"));
        assert_eq!(spelled(f64::NAN), json!("NaN"));
    }

    #[test]
    fn a_pattern_that_is_not_a_glob_is_refused() {
        assert!(compile(&["cell**".to_string()]).is_err());
    }

    /// The simulated device, served from a thread and opened through a proxy
    /// of the test's own.
    #[test]
    fn list_and_get_describe_the_simulated_device_in_json() {
        let (_served, proxy) = crate::tools::capture::tests::simulated();
        let connection = Connection::open(&proxy.endpoint()).unwrap();
        let device = connection.device(DeviceRoute::root());
        let registry = device.rpc_registry().unwrap();
        let patterns = |texts: &[&str]| {
            compile(
                &texts
                    .iter()
                    .map(|text| text.to_string())
                    .collect::<Vec<_>>(),
            )
            .unwrap()
        };

        let listed: Vec<Value> = select(
            &registry,
            &patterns(&["ramp.pace", "sync.status"]),
            false,
            false,
        )
        .into_iter()
        .map(|desc| describe(&registry, desc))
        .collect();
        let read: Vec<Value> = read_selected(
            &device,
            &registry,
            &patterns(&["test.enable", "dev.autostart", "dev.nothing"]),
            false,
        )
        .iter()
        .map(reading_json)
        .collect();
        let asked = [&[1][..], &[0], &[]].map(|arg| asks(&device, "ramp.enable", arg));
        let run = asks(&device, "dev.reboot", &[]);
        proxy.shutdown();
        assert_eq!(asked, [true, false, false], "turning on, off, and a read");
        assert!(run, "a run of what the device marks");

        assert_eq!(
            listed,
            [
                json!({"name": "ramp.pace", "type": "u8", "class": "int", "min": "0", "max": "2",
                    "ranged": true, "length": null, "action": false, "access": ["read", "write"],
                    "persistent": false, "readable": true, "channel": "setting", "role": "request",
                    "label": "pace", "choices": ["still", "slow", "fast"],
                    "moves": [{"output": "ramp.sweep"}], "announced": true, "privileged": false}),
                json!({"name": "sync.status", "type": "u8", "class": "int", "min": "0",
                    "max": "255", "length": null, "action": false, "access": ["read"],
                    "persistent": false, "readable": true, "channel": "report", "role": "report",
                    "choices": ["legacy", "free run", "holdover", "locked"],
                    "announced": true, "privileged": false}),
            ]
        );
        assert_eq!(
            read,
            [
                json!({"name": "dev.autostart", "type": "u8", "value": 5}),
                json!({"name": "test.enable", "type": "bool", "value": true}),
                json!({"name": "dev.nothing", "type": null, "error": "matches no readable RPC"}),
            ]
        );
    }
}
