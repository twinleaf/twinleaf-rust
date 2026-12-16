//! The app's API through a proxy on the system's sockets, run inside an application's own runtime.

use super::fixtures::each_at_its_own_prefix;
use crate::device::Connection;
use crate::proto::DeviceRoute;
use crate::proxy::tests::fixtures::device;
use crate::proxy::tests::fixtures::options;
use crate::proxy::tests::fixtures::NAME;
use crate::proxy::{host, HostOptions, Proxy};
use crate::rt;
use crate::session::{Layout, ProxyAddress, Session};
use crate::sim::Served;
use crate::tio::tests::WAIT;

/// A proxy hosted and a connection opened through the async entry points
/// run every task on the runtime they are awaited on, here one of a
/// single thread, and never reach the crate's runtime. The proxy keeps
/// the tables and settings of several devices there.
#[test]
fn a_proxy_and_a_connection_run_on_the_runtime_they_are_awaited_on() {
    let devices: Vec<Served> = (0..3).map(|_| device()).collect();
    let (layout, prefixes) = each_at_its_own_prefix(&devices);
    let caller = std::thread::spawn(move || {
        rt::forbid_crate_runtime();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .on_thread_start(rt::forbid_crate_runtime)
            .build()
            .unwrap();
        runtime.block_on(async {
            let proxy = host(options()).await.unwrap();
            let address = ProxyAddress {
                url: proxy.endpoint(),
                ensure: None,
            };
            let session = Session::mount_async(&address, &layout, WAIT);
            let connection = Connection::over(session.await.unwrap());
            for prefix in &prefixes {
                let device = connection.device(*prefix);
                assert_eq!(
                    device.submit("dev.name", &[]).await.unwrap(),
                    NAME.as_bytes()
                );
                let followed = device.settings_updates();
                let settings = tokio::time::timeout(WAIT, followed.recv_async()).await;
                let settings = settings.expect("the settings in time").unwrap();
                assert_eq!(settings.get("test.status"), Some(&[0u8][..]));
            }
            connection.close();
            proxy.shutdown_async().await;
        });
    });
    if let Err(panic) = caller.join() {
        std::panic::resume_unwind(panic);
    }
}

/// The synchronous API works from inside an application's tokio runtime
/// of one thread, where `block_on` panics. It runs on the crate's runtime
/// and blocks the application's thread until each call is done.
#[tokio::test]
async fn the_sync_api_works_inside_an_applications_runtime() {
    let device = device();
    let proxy = Proxy::host(HostOptions {
        default: Some(Layout::single(&device.url)),
        ..options()
    })
    .unwrap();
    let connection = Connection::open(&proxy.endpoint()).unwrap();

    let name: String = connection
        .device(DeviceRoute::root())
        .get("dev.name")
        .unwrap();

    assert_eq!(name, NAME);
    drop(connection);
    drop(proxy);
}
