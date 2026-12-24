pub(crate) mod fake;
/// The test of a port's task.
#[cfg(feature = "serial")]
mod port;
/// The tests that run over the system's sockets.
#[cfg(all(sockets, not(turmoil), not(shuttle)))]
mod sockets;

use crate::tio::transport::*;

/// A TCP URL on this machine is local by address or by `localhost`. Any
/// other scheme or host is not.
#[test]
fn only_a_tcp_url_on_this_machine_is_local_tcp() {
    for url in [
        "tcp://127.0.0.1:7855",
        "tcp://localhost",
        "tcp4://localhost:17855",
        "tcp6://[::1]:7855",
        "tcp6://::1",
    ] {
        assert!(is_local_tcp(url), "{url}");
    }
    for url in [
        "udp://127.0.0.1:7855",
        "udp4://localhost",
        "tcp://192.0.2.1:7855",
        "tcp://sensor.local",
        "127.0.0.1:7855",
        "serial:///dev/ttyACM0",
        "auto",
    ] {
        assert!(!is_local_tcp(url), "{url}");
    }
}

/// A `.local` name is found in any case, with or without its trailing
/// dot, and with or without a port. Nothing else is a `.local` name.
#[test]
fn a_local_name_is_found_in_any_case_with_or_without_its_dot() {
    let found = |host: &str, port| Some((host.to_string(), port));
    assert_eq!(local_name("Sensor.LOCAL"), found("sensor.local", 7855));
    assert_eq!(
        local_name("sensor.local.:7000"),
        found("sensor.local", 7000)
    );
    assert_eq!(local_name("sensor.local:7000"), found("sensor.local", 7000));
    assert_eq!(local_name("sensor.local."), found("sensor.local", 7855));

    for other in [
        ".local",
        "local",
        "sensor.local:port",
        "sensor.example.com:7855",
        "192.168.1.2:7855",
        "[fe80::1]:7855",
        "fe80::1",
    ] {
        assert_eq!(local_name(other), None, "{other}");
    }
}

/// Of the addresses mDNS finds, the one taken is of the version the URL
/// allows, routable before link-local and IPv4 before IPv6. A link-local
/// IPv6 address keeps its scope.
#[test]
fn an_mdns_address_is_chosen_by_version_and_reach() {
    use AddrFamilyRestrict::{Either, V4, V6};
    const LOCAL: [&str; 3] = ["[fe80::1%3]:7855", "169.254.3.4:7855", "127.0.0.1:7855"];
    let any = [
        "[fd00::5]:7855",
        "192.168.1.20:7855",
        "192.168.1.21:7855",
        "0.0.0.0:7855",
    ];
    let all = [&LOCAL[..], &any].concat();
    for (found, family, chosen) in [
        (&all[..], Either, Some("192.168.1.20:7855")),
        (&all, V4, Some("192.168.1.20:7855")),
        (&all, V6, Some("[fd00::5]:7855")),
        (&LOCAL, Either, Some("169.254.3.4:7855")),
        (
            &["169.254.3.4:7855", "[fd00::5]:7855"],
            Either,
            Some("[fd00::5]:7855"),
        ),
        (&LOCAL, V6, Some("[fe80::1%3]:7855")),
        (&["192.168.1.20:7855", "0.0.0.0:7855"], V6, None),
        (&[], Either, None),
    ] {
        let addresses: Vec<SocketAddr> = found.iter().map(|found| found.parse().unwrap()).collect();
        let chosen = chosen.map(|chosen| chosen.parse().unwrap());
        assert_eq!(preferred(&addresses, &family), chosen, "{found:?}");
    }
}

/// An address that names no port gets the default one, in brackets for
/// an IPv6 address. One that names a port keeps it.
#[test]
fn an_address_without_a_port_gets_the_default() {
    assert_eq!(with_port("10.0.0.2"), "10.0.0.2:7855");
    assert_eq!(with_port("10.0.0.2:99"), "10.0.0.2:99");
    assert_eq!(with_port("::1"), "[::1]:7855");
    assert_eq!(with_port("[::1]"), "[::1]:7855");
    assert_eq!(with_port("[::1]:99"), "[::1]:99");
    assert_eq!(with_port("sensor.example"), "sensor.example:7855");
    assert_eq!(with_port("sensor.example:99"), "sensor.example:99");
}
