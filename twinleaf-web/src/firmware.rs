//! The firmware of the hub's devices, and the upgrades the pages ask for.
//!
//! The hub reads what each device runs from its `dev.desc`, once each time
//! its RPC table loads and again after an upgrade, as `twinleaf::firmware`
//! reads it. A read that fails leaves what the hub knew. The catalog of
//! published firmware is looked up only when a page asks, as `tio upgrade`
//! looks it up when it is run, never on a timer. The hub keeps what it
//! found for each device, and once a device runs other firmware it compares
//! that with the releases it holds, without the catalog. What a device runs
//! and what the catalog holds for it is its [`Message::Firmware`].
//!
//! An upgrade installs the newest release, a release the page chose, or a
//! file the page sent, which the hub keeps until the upgrade is done, so
//! any page can run a failed one again. One upgrade runs at a time across
//! the hub, in the order asked, and the others wait. A release is
//! downloaded, through the cache when there is one, then flashed with
//! `twinleaf::firmware::flash`, and the hub reads `dev.desc` while the
//! device restarts. Where an upgrade stands is its [`Message::Upgrade`],
//! which a device has once a page asked an upgrade of it. An upgrade that
//! waits or downloads can be taken back, and nothing is sent to the device.
//! Once the image is on its way to the device it cannot.
//!
//! The catalog is the one `twinleaf::firmware::catalog_from_env` chooses.
//! The calls of `twinleaf::firmware` block, so each runs off the runtime's
//! threads.

use crate::board::Board;
use crate::protocol::{
    CatalogState, Installed, Message, ReleaseInfo, SourceKind, Step, UpdateStatus, UpgradeState,
};
use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use twinleaf::firmware::{
    self as fw, FirmwareCatalog, FirmwareError, FirmwareRelease, FlashEvent, InstalledFirmware,
    UpdateReport,
};
use twinleaf::{DeviceRoute, DeviceTree};

/// The largest image an upgrade takes, 16 MiB, well above any device's
/// firmware.
pub(crate) const MAX_IMAGE: u64 = 16 * 1024 * 1024;
/// How often an upload says how far it is.
const PROGRESS_EVERY: Duration = Duration::from_millis(100);

/// Where the hub finds published firmware: a catalog, and the directory
/// its downloads are kept in, or `None` to keep none.
#[derive(Clone)]
pub(crate) struct Catalog {
    catalog: Arc<dyn FirmwareCatalog + Send + Sync>,
    cache: Option<PathBuf>,
}

impl Catalog {
    pub(crate) fn new(
        catalog: Arc<dyn FirmwareCatalog + Send + Sync>,
        cache: Option<PathBuf>,
    ) -> Catalog {
        Catalog { catalog, cache }
    }

    /// The bytes of `release`, from the cache when it holds them.
    fn download(&self, release: &FirmwareRelease) -> Result<Vec<u8>, FirmwareError> {
        fw::download(&*self.catalog, release, self.cache.as_deref())
    }
}

/// The releases the hub holds for a device, a catalog that lists them and
/// downloads none, so a status is found again without the catalog.
struct Held(Vec<FirmwareRelease>);

impl FirmwareCatalog for Held {
    fn list_releases(&self, _: &str, _: &str) -> Result<Vec<FirmwareRelease>, FirmwareError> {
        Ok(self.0.clone())
    }

    fn download(&self, release: &FirmwareRelease) -> Result<Vec<u8>, FirmwareError> {
        Err(FirmwareError::Catalog(format!(
            "{} is not downloaded from what the hub holds",
            release.filename
        )))
    }
}

/// Refuses an image of `size` bytes, the file `name`, that is empty or more
/// than [`MAX_IMAGE`].
pub(crate) fn bounded(name: &str, size: u64) -> Result<(), String> {
    match size {
        0 => Err(format!("the image {name} is empty")),
        size if size > MAX_IMAGE => Err(format!(
            "the image {name} is {size} bytes, more than the {MAX_IMAGE} an upgrade takes"
        )),
        _ => Ok(()),
    }
}

/// What a page asks an upgrade to install.
pub(crate) enum Wanted {
    /// The newest release the catalog lists for the device.
    Latest,
    /// The release of this file name.
    Release(String),
    /// The file `name` the page sent.
    File { name: String, bytes: Vec<u8> },
}

/// What an upgrade installs.
#[derive(Clone)]
enum Image {
    /// A release of the catalog, the newest when `latest`.
    Release {
        release: FirmwareRelease,
        latest: bool,
    },
    /// A file a page sent.
    File { name: String, bytes: Arc<Vec<u8>> },
}

impl Image {
    fn source(&self) -> SourceKind {
        match self {
            Image::Release { latest: true, .. } => SourceKind::Latest,
            Image::Release { latest: false, .. } => SourceKind::Release,
            Image::File { .. } => SourceKind::File,
        }
    }

    /// What the upgrade installs, as the page names it.
    fn target(&self) -> String {
        match self {
            Image::Release { release, .. } => format!("{} {}", release.date, release.short_hash),
            Image::File { name, .. } => name.clone(),
        }
    }
}

/// The stage of an upgrade in `state` whose image is on its way to the
/// device, which cannot be cancelled, or `None` for one that can.
fn under_way(state: &UpgradeState) -> Option<&'static str> {
    match state {
        UpgradeState::Uploading { .. } => Some("uploading"),
        UpgradeState::Finalizing { .. } => Some("finalizing"),
        UpgradeState::Restarting { .. } => Some("restarting"),
        _ => None,
    }
}

/// Whether an upgrade in `state` waits or runs.
fn runs(state: &Option<UpgradeState>) -> bool {
    !matches!(
        state,
        None | Some(UpgradeState::Idle | UpgradeState::Done { .. } | UpgradeState::Failed { .. })
    )
}

/// What the hub knows of one device's firmware.
#[derive(Default)]
struct Entry {
    installed: Option<InstalledFirmware>,
    catalog: CatalogState,
    /// The releases the catalog listed at the last check, newest first, or
    /// `None` when it listed none for the device.
    listed: Option<Vec<FirmwareRelease>>,
    /// Where the upgrade last asked of it stands, `None` for none asked.
    upgrade: Option<UpgradeState>,
    /// What that upgrade installs, kept while it waits, runs or failed.
    image: Option<Image>,
    /// The number of the upgrade asked last. A task whose upgrade was taken
    /// back or replaced tells nothing more.
    job: u64,
    /// Takes back the download of the upgrade that runs.
    cancel: Option<watch::Sender<bool>>,
}

#[derive(Default)]
struct State {
    entries: BTreeMap<DeviceRoute, Entry>,
    /// The upgrades that wait, by device and number, in the order asked.
    queue: VecDeque<(DeviceRoute, u64)>,
    /// The device whose upgrade runs.
    active: Option<DeviceRoute>,
    /// Whether a task runs the queue. It ends only as it finds the queue
    /// empty, under the lock an ask starts another under.
    running: bool,
    /// Whether a check of the catalog runs.
    checking: bool,
}

/// The page's view of what a device runs.
fn info(installed: &InstalledFirmware) -> Installed {
    Installed {
        name: installed.name.clone(),
        revision: installed.revision.clone(),
        date: installed.build_date.map(|date| date.to_string()),
        build: installed.hash.clone(),
        serial: installed.serial.clone(),
        development: installed.is_development,
    }
}

/// What every page is told of the firmware of the device at `route`, as
/// `entry` holds it.
fn firmware_message(route: DeviceRoute, entry: &Entry) -> Message {
    Message::Firmware {
        route: route.to_string(),
        installed: entry.installed.as_ref().map(info),
        catalog: entry.catalog.clone(),
        image_limit: MAX_IMAGE,
    }
}

/// What every page is told of the upgrade of the device at `route`, which
/// stands as `state`.
fn upgrade_message(route: DeviceRoute, state: UpgradeState) -> Message {
    Message::Upgrade {
        route: route.to_string(),
        cancellable: under_way(&state).is_none(),
        state,
    }
}

/// What a check of the catalog says, and the releases it listed, `None`
/// when it listed none. A device whose `dev.desc` names no sensor and
/// revision has no published firmware to look up.
fn outcome(
    checked: Result<UpdateReport, FirmwareError>,
) -> (CatalogState, Option<Vec<FirmwareRelease>>) {
    let report = match checked {
        Ok(report) => report,
        Err(FirmwareError::Parse(_)) => {
            let none = CatalogState::Checked {
                status: UpdateStatus::None,
                releases: Vec::new(),
            };
            return (none, None);
        }
        Err(error) => {
            let error = error.to_string();
            return (CatalogState::Unreachable { error }, None);
        }
    };
    let status = match report.status {
        fw::UpdateStatus::UpdateAvailable => UpdateStatus::Update,
        fw::UpdateStatus::UpToDate => UpdateStatus::Current,
        fw::UpdateStatus::NoPublishedFirmware => UpdateStatus::None,
        fw::UpdateStatus::DevelopmentBuild => UpdateStatus::Development,
        fw::UpdateStatus::Unknown => UpdateStatus::Unknown,
    };
    let releases = report
        .releases
        .iter()
        .map(|release| ReleaseInfo {
            date: release.date.to_string(),
            build: release.short_hash.clone(),
            file: release.filename.clone(),
            installed: report.installed.runs(release),
        })
        .collect();
    let listed = (status != UpdateStatus::Development).then_some(report.releases);
    (CatalogState::Checked { status, releases }, listed)
}

/// What the catalog holds for a device that runs `installed` now, from what
/// the last check found. A device the catalog listed releases for is
/// compared with them again. One it listed none for is looked up again by
/// the next check, unless it runs a development build.
fn evaluated(entry: &Entry, installed: &InstalledFirmware) -> CatalogState {
    match (&entry.catalog, &entry.listed) {
        (CatalogState::Checked { .. }, Some(listed)) => {
            outcome(fw::check_for_update(
                installed.clone(),
                &Held(listed.clone()),
            ))
            .0
        }
        (CatalogState::Checked { .. }, None) if installed.is_development => CatalogState::Checked {
            status: UpdateStatus::Development,
            releases: Vec::new(),
        },
        (CatalogState::Checked { .. }, None) => CatalogState::Unchecked,
        (other, _) => other.clone(),
    }
}

/// The step an upgrade failed at, given the step `flash` had reached as it
/// failed with `error`. An image the device cannot take fails the check,
/// whatever was sent.
fn step_of(reached: Step, error: &FirmwareError) -> Step {
    match error {
        FirmwareError::Refused(_) => Step::Check,
        _ => reached,
    }
}

/// The firmware of every device of the hub, and the task that runs the
/// upgrades the pages ask for.
pub(crate) struct Firmware {
    board: Arc<Board>,
    tree: DeviceTree,
    runtime: tokio::runtime::Handle,
    catalog: Catalog,
    state: Mutex<State>,
}

impl Firmware {
    /// The firmware of the devices `tree` sees, looked up in `catalog`, said
    /// on `board`, its tasks run on `runtime`.
    pub(crate) fn new(
        board: Arc<Board>,
        tree: &DeviceTree,
        runtime: &tokio::runtime::Handle,
        catalog: Catalog,
    ) -> Arc<Firmware> {
        Arc::new(Firmware {
            board,
            tree: tree.clone(),
            runtime: runtime.clone(),
            catalog,
            state: Mutex::new(State::default()),
        })
    }

    /// Reads what the device at `route` runs, as its table loads.
    pub(crate) fn read_installed(self: &Arc<Self>, device: twinleaf::Device, route: DeviceRoute) {
        let firmware = self.clone();
        self.runtime.spawn(async move {
            let read = tokio::task::spawn_blocking(move || fw::query_installed(&device)).await;
            match read {
                Ok(Ok(installed)) => firmware.installed(route, installed),
                Ok(Err(error)) => {
                    log::debug!("The hub could not read dev.desc of {route}: {error}")
                }
                Err(_) => {}
            }
        });
    }

    /// Keeps `installed` as what the device at `route` runs, and compares it
    /// with the releases the hub holds for it. An upgrade of the device that
    /// was done before it said what it runs learns it here.
    fn installed(&self, route: DeviceRoute, installed: InstalledFirmware) {
        let mut state = self.state.lock().unwrap();
        let entry = state.entries.entry(route).or_default();
        if let Some(UpgradeState::Done {
            source,
            target,
            installed: None,
        }) = &entry.upgrade
        {
            let done = UpgradeState::Done {
                source: *source,
                target: target.clone(),
                installed: Some(info(&installed)),
            };
            self.tell_upgrade(route, entry, done);
        }
        entry.catalog = evaluated(entry, &installed);
        entry.installed = Some(installed);
        self.board.say(firmware_message(route, entry));
    }

    /// Notes in `entry` that the upgrade of the device at `route` stands as
    /// `state`, and tells every page.
    fn tell_upgrade(&self, route: DeviceRoute, entry: &mut Entry, state: UpgradeState) {
        entry.upgrade = Some(state.clone());
        self.board.say(upgrade_message(route, state));
    }

    /// Tells `state` of the upgrade `job` of the device at `route`, unless
    /// another upgrade replaced it. Returns whether it is still the one.
    fn tell(&self, route: DeviceRoute, job: u64, state: UpgradeState) -> bool {
        let mut guard = self.state.lock().unwrap();
        let entry = guard.entries.entry(route).or_default();
        if entry.job != job {
            return false;
        }
        self.tell_upgrade(route, entry, state);
        true
    }

    /// Looks every listed device whose firmware the hub knows up in the
    /// catalog, unless a check runs already.
    pub(crate) fn check(self: &Arc<Self>) {
        let asked: Vec<(DeviceRoute, InstalledFirmware)> = {
            let mut state = self.state.lock().unwrap();
            if state.checking {
                return;
            }
            let asked: Vec<_> = state
                .entries
                .iter()
                .filter(|(route, _)| self.board.lists(&route.to_string()))
                .filter_map(|(route, entry)| Some((*route, entry.installed.clone()?)))
                .collect();
            if asked.is_empty() {
                return;
            }
            state.checking = true;
            for (route, _) in &asked {
                let entry = state
                    .entries
                    .get_mut(route)
                    .expect("an asked device has an entry");
                entry.catalog = CatalogState::Checking;
                self.board.say(firmware_message(*route, entry));
            }
            asked
        };
        log::info!(
            "Looking up the firmware of {} devices in the catalog",
            asked.len()
        );
        let firmware = self.clone();
        self.runtime.spawn(async move {
            for (route, installed) in asked {
                let catalog = firmware.catalog.catalog.clone();
                let checked =
                    tokio::task::spawn_blocking(move || fw::check_for_update(installed, &*catalog))
                        .await
                        .unwrap_or_else(|error| Err(FirmwareError::Catalog(error.to_string())));
                firmware.checked(route, checked);
            }
            firmware.state.lock().unwrap().checking = false;
        });
    }

    /// Keeps what the check of the device at `route` found.
    fn checked(&self, route: DeviceRoute, checked: Result<UpdateReport, FirmwareError>) {
        let (catalog, listed) = outcome(checked);
        match &catalog {
            CatalogState::Unreachable { error } => {
                log::warn!("The firmware catalog could not be listed for {route}: {error}")
            }
            CatalogState::Checked { status, releases } => {
                let stands = match status {
                    UpdateStatus::Update => "the newest newer than what it runs",
                    UpdateStatus::Current => "none newer than what it runs",
                    UpdateStatus::None => "none published for it",
                    UpdateStatus::Development => "none for the development build it runs",
                    UpdateStatus::Unknown => "and what it runs has no date to compare",
                };
                log::info!(
                    "The firmware catalog lists {} releases for {route}, {stands}",
                    releases.len()
                )
            }
            _ => {}
        }
        let mut state = self.state.lock().unwrap();
        let entry = state.entries.entry(route).or_default();
        let development = matches!(
            catalog,
            CatalogState::Checked {
                status: UpdateStatus::Development,
                ..
            }
        );
        if !development {
            entry.listed = listed;
        }
        entry.catalog = catalog;
        self.board.say(firmware_message(route, entry));
    }

    /// The listed device `route` names, or why there is none.
    fn device(&self, route: &str) -> Result<DeviceRoute, String> {
        route
            .parse::<DeviceRoute>()
            .ok()
            .filter(|parsed| self.board.lists(&parsed.to_string()))
            .ok_or_else(|| format!("there is no device at {route}"))
    }

    /// The listed device `route` names, when an upgrade may be asked of it.
    fn admit(&self, state: &State, route: &str) -> Result<DeviceRoute, String> {
        let device = self.device(route)?;
        if state
            .entries
            .get(&device)
            .is_some_and(|entry| runs(&entry.upgrade))
        {
            return Err(format!("an upgrade of {device} is already running"));
        }
        Ok(device)
    }

    /// Whether an upgrade may be asked of the device at `route` now, before
    /// a page sends the file it installs.
    pub(crate) fn may_upgrade(&self, route: &str) -> Result<(), String> {
        let state = self.state.lock().unwrap();
        self.admit(&state, route).map(|_| ())
    }

    /// The release of `file` the last check listed for `device`, or the
    /// newest for `None`.
    fn release(
        state: &State,
        device: DeviceRoute,
        file: Option<&str>,
    ) -> Result<FirmwareRelease, String> {
        let missing = || format!("the catalog lists no such firmware for {device}");
        let Some(Entry {
            catalog: CatalogState::Checked { releases, .. },
            listed: Some(listed),
            ..
        }) = state.entries.get(&device)
        else {
            return Err(missing());
        };
        let file = match file {
            Some(file) => file,
            None => &releases.first().ok_or_else(missing)?.file,
        };
        if !releases.iter().any(|release| release.file == file) {
            return Err(missing());
        }
        listed
            .iter()
            .find(|release| release.filename == file)
            .cloned()
            .ok_or_else(missing)
    }

    /// Asks for an upgrade of the device at `route` that installs `wanted`,
    /// after the upgrades asked before it.
    pub(crate) fn upgrade(self: &Arc<Self>, route: &str, wanted: Wanted) -> Result<(), String> {
        let mut state = self.state.lock().unwrap();
        let device = self.admit(&state, route)?;
        let image = match wanted {
            Wanted::Latest => Image::Release {
                release: Firmware::release(&state, device, None)?,
                latest: true,
            },
            Wanted::Release(file) => Image::Release {
                release: Firmware::release(&state, device, Some(&file))?,
                latest: false,
            },
            Wanted::File { name, bytes } => {
                bounded(&name, bytes.len() as u64)?;
                Image::File {
                    name,
                    bytes: Arc::new(bytes),
                }
            }
        };
        self.enqueue(&mut state, device, image);
        Ok(())
    }

    /// Queues an upgrade of `device` that installs `image`, and starts the
    /// task that runs the queue when none runs.
    fn enqueue(self: &Arc<Self>, state: &mut State, device: DeviceRoute, image: Image) {
        let entry = state.entries.entry(device).or_default();
        entry.job += 1;
        let job = entry.job;
        let (source, target) = (image.source(), image.target());
        log::info!("An upgrade of {device} to {target} is queued");
        entry.image = Some(image);
        self.tell_upgrade(device, entry, UpgradeState::Queued { source, target });
        state.queue.push_back((device, job));
        if !state.running {
            state.running = true;
            self.runtime.spawn(self.clone().run());
        }
    }

    /// Takes back the upgrade of the device at `route` that waits or
    /// downloads, or clears one that is done or failed. One that is on its
    /// way to the device is refused, and a device with none is left as it is.
    pub(crate) fn cancel(&self, route: &str) -> Result<(), String> {
        let device = self.device(route)?;
        let mut guard = self.state.lock().unwrap();
        let State { entries, queue, .. } = &mut *guard;
        let Some(entry) = entries.get_mut(&device) else {
            return Ok(());
        };
        if matches!(entry.upgrade, None | Some(UpgradeState::Idle)) {
            return Ok(());
        }
        if let Some(stage) = entry.upgrade.as_ref().and_then(under_way) {
            return Err(format!(
                "the upgrade of {device} is {stage} and cannot be cancelled"
            ));
        }
        if runs(&entry.upgrade) {
            log::info!("The upgrade of {device} is cancelled");
        }
        entry.job += 1;
        entry.image = None;
        if let Some(cancel) = entry.cancel.take() {
            let _ = cancel.send(true);
        }
        queue.retain(|(queued, _)| *queued != device);
        self.tell_upgrade(device, entry, UpgradeState::Idle);
        Ok(())
    }

    /// Runs the failed upgrade of the device at `route` again, from the
    /// same source, after the upgrades asked before it.
    pub(crate) fn retry(self: &Arc<Self>, route: &str) -> Result<(), String> {
        let device = self.device(route)?;
        let mut state = self.state.lock().unwrap();
        let image = state
            .entries
            .get(&device)
            .filter(|entry| matches!(entry.upgrade, Some(UpgradeState::Failed { .. })))
            .and_then(|entry| entry.image.clone())
            .ok_or_else(|| format!("no upgrade of {device} has failed"))?;
        self.enqueue(&mut state, device, image);
        Ok(())
    }

    /// Whether an upgrade waits or runs.
    pub(crate) fn upgrading(&self) -> bool {
        let state = self.state.lock().unwrap();
        state.active.is_some() || !state.queue.is_empty()
    }

    /// Runs the upgrades in the order asked, one at a time, until none
    /// waits.
    async fn run(self: Arc<Self>) {
        loop {
            let (device, job, image, cancelled) = {
                let mut guard = self.state.lock().unwrap();
                let state = &mut *guard;
                state.active = None;
                loop {
                    let Some((device, job)) = state.queue.pop_front() else {
                        state.running = false;
                        return;
                    };
                    let entry = state.entries.entry(device).or_default();
                    let Some(image) = entry.image.clone().filter(|_| entry.job == job) else {
                        continue;
                    };
                    let (cancel, cancelled) = watch::channel(false);
                    entry.cancel = Some(cancel);
                    state.active = Some(device);
                    break (device, job, image, cancelled);
                }
            };
            self.run_one(device, job, image, cancelled).await;
            let mut state = self.state.lock().unwrap();
            let entry = state.entries.entry(device).or_default();
            if entry.job == job {
                entry.cancel = None;
            }
        }
    }

    /// Runs the upgrade `job` of `device`, which installs `image`, until it
    /// is done, failed, or taken back as `cancelled` says.
    async fn run_one(
        self: &Arc<Self>,
        device: DeviceRoute,
        job: u64,
        image: Image,
        mut cancelled: watch::Receiver<bool>,
    ) {
        let (source, target) = (image.source(), image.target());
        log::info!("Upgrading {device} to {target}");
        let failed = |step: Step, error: String| {
            let at = format!("{step:?}").to_lowercase();
            log::warn!("The upgrade of {device} to {target} failed at the {at} step: {error}");
            let state = UpgradeState::Failed {
                source,
                target: target.clone(),
                step,
                error,
            };
            self.tell(device, job, state);
        };

        let bytes = match &image {
            Image::File { bytes, .. } => bytes.clone(),
            Image::Release { release, .. } => {
                let downloading = UpgradeState::Downloading {
                    source,
                    target: target.clone(),
                };
                if !self.tell(device, job, downloading) {
                    return;
                }
                log::info!("Downloading {} for {device}", release.filename);
                let (catalog, release) = (self.catalog.clone(), release.clone());
                let download = tokio::task::spawn_blocking(move || catalog.download(&release));
                let downloaded = tokio::select! {
                    downloaded = download => downloaded,
                    _ = cancelled.wait_for(|cancelled| *cancelled) => {
                        log::info!("The download for {device} is discarded as it comes, as its upgrade was cancelled");
                        return;
                    }
                };
                match downloaded
                    .unwrap_or_else(|error| Err(FirmwareError::Catalog(error.to_string())))
                {
                    Ok(bytes) => {
                        log::info!("Downloaded {} bytes of {target} for {device}", bytes.len());
                        Arc::new(bytes)
                    }
                    Err(error) => return failed(Step::Download, error.to_string()),
                }
            }
        };

        let size = bytes.len() as u64;
        let uploading = move |target: String, sent: u64| UpgradeState::Uploading {
            source,
            target,
            sent,
            size,
        };
        // From here on the image is on its way to the device, and an upgrade
        // that was cancelled sends nothing.
        if !self.tell(device, job, uploading(target.clone(), 0)) {
            return;
        }
        let flash = match self.tree.device(device) {
            Ok(flash) => flash,
            Err(error) => return failed(Step::Check, error.to_string()),
        };
        let firmware = self.clone();
        let flashing = target.clone();
        let flashed = tokio::task::spawn_blocking(move || {
            let mut reached = Step::Check;
            let mut told: Option<Instant> = None;
            let result = fw::flash(&flash, &bytes, |event| match event {
                FlashEvent::Stopping => {
                    reached = Step::Upload;
                    log::info!("Uploading {flashing} to {device}");
                }
                FlashEvent::Uploading { chunk, total } => {
                    let last = chunk == total;
                    if last || told.is_none_or(|told| told.elapsed() >= PROGRESS_EVERY) {
                        told = Some(Instant::now());
                        let sent = size * chunk as u64 / total.max(1) as u64;
                        firmware.tell(device, job, uploading(flashing.clone(), sent));
                    }
                }
                FlashEvent::Resuming {
                    chunk,
                    total,
                    error,
                } => {
                    log::warn!(
                        "The upload to {device} resumes at chunk {chunk} of {total}: {error}"
                    );
                }
                FlashEvent::Committing => {
                    reached = Step::Finalize;
                    log::info!("{device} commits {flashing}");
                    let state = UpgradeState::Finalizing {
                        source,
                        target: flashing.clone(),
                    };
                    firmware.tell(device, job, state);
                }
                FlashEvent::Restarting => {
                    log::info!("{device} restarts into {flashing}");
                    let state = UpgradeState::Restarting {
                        source,
                        target: flashing.clone(),
                    };
                    firmware.tell(device, job, state);
                }
                _ => {}
            });
            (result, reached)
        })
        .await;
        let installed = match flashed {
            Ok((Ok(flashed), _)) => flashed.after,
            Ok((Err(error), reached)) => {
                return failed(step_of(reached, &error), error.to_string())
            }
            Err(error) => return failed(Step::Upload, error.to_string()),
        };
        match &installed {
            Some(installed) => log::info!(
                "The upgrade of {device} to {target} is done, and it runs {}",
                installed.description
            ),
            None => log::warn!(
                "The upgrade of {device} to {target} is done, and it did not say what it runs in time"
            ),
        }
        let mut state = self.state.lock().unwrap();
        let entry = state.entries.entry(device).or_default();
        if entry.job != job {
            return;
        }
        entry.image = None;
        let done = UpgradeState::Done {
            source,
            target,
            installed: installed.as_ref().map(info),
        };
        self.tell_upgrade(device, entry, done);
        if let Some(installed) = installed {
            entry.catalog = evaluated(entry, &installed);
            entry.installed = Some(installed);
            self.board.say(firmware_message(device, entry));
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::board::tests::Ear;
    use crate::hub::tests::Fed;
    use serde_json::{json, Value};
    use std::net::Ipv4Addr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use twinleaf::proxy::{HostOptions, Layout, Mount, Proxy};
    use twinleaf::sim::{Config, Listen, Served, UploadKind};

    /// A build older than the newest release the tests' catalogs list.
    pub(crate) const OLD_BUILD: &str = "2026-01-10/aaaaaa";
    /// A device of [`OLD_BUILD`].
    pub(crate) fn old() -> Config {
        Config {
            build: OLD_BUILD.to_string(),
            ..Config::default()
        }
    }
    /// What a simulated device of [`OLD_BUILD`] says it runs.
    const OLD_DESC: &str = "Twinleaf tio-test R1 ((null)) [2026-01-10/aaaaaa]";
    /// What a simulated device says it runs after an upgrade.
    const UPGRADED_DESC: &str = "Twinleaf tio-test R1 ((null)) [2026-06-08/000002]";
    /// The bytes of the image the tests' catalogs serve.
    const IMAGE: usize = 20_000;

    /// An image a simulated device that takes images takes, as it takes
    /// any bytes that are no signed package.
    fn image(len: usize) -> Vec<u8> {
        vec![0x5a; len]
    }

    /// The file `name` of `bytes` a page sent.
    fn sent(name: &str, bytes: Vec<u8>) -> Wanted {
        let name = name.to_string();
        Wanted::File { name, bytes }
    }

    /// A signed package around an image of 1000 bytes, in the layout `flash`
    /// tells from an image.
    fn package() -> Vec<u8> {
        use twinleaf::proto::update::{PackageHeader, FORMAT_VERSION, HEADER_SIZE};
        let mut data = vec![0; HEADER_SIZE + 1000];
        PackageHeader {
            magic: &[0; 8],
            format: FORMAT_VERSION,
            header_size: HEADER_SIZE as u16,
            board_id: &[0; 8],
            hw_rev: 0,
            flags: 0,
            image_len: 1000,
            signature: &[0; 64],
        }
        .write(data.first_chunk_mut().unwrap());
        data
    }

    /// The release of the simulated device built on `date` as `hash`.
    pub(crate) fn release(date: &str, hash: &str) -> FirmwareRelease {
        let file = file(date, hash);
        FirmwareRelease::parse_filename("tio-test", "R1", &file, &file).unwrap()
    }

    fn file(date: &str, hash: &str) -> String {
        format!("tio-test-R1-firmware-{date}-{hash}.bin")
    }

    /// A catalog of the test's own, which lists what the test says, serves
    /// [`IMAGE`] bytes for every release, and fails or holds a listing or a
    /// download when the test says.
    pub(crate) struct Fake {
        listing: Mutex<Result<Vec<FirmwareRelease>, String>>,
        listings: AtomicUsize,
        hold_listing: Mutex<Option<mpsc::Receiver<()>>>,
        hold_download: Mutex<Option<mpsc::Receiver<()>>>,
        /// How many downloads fail before one succeeds.
        failures: Mutex<usize>,
        downloaded: Mutex<Vec<String>>,
    }

    /// Holds the next call that takes `held` until the sender returned goes.
    fn hold(held: &Mutex<Option<mpsc::Receiver<()>>>) -> mpsc::Sender<()> {
        let (release, wait) = mpsc::channel();
        *held.lock().unwrap() = Some(wait);
        release
    }

    fn wait(held: &Mutex<Option<mpsc::Receiver<()>>>) {
        let held = held.lock().unwrap().take();
        if let Some(held) = held {
            let _ = held.recv();
        }
    }

    impl Fake {
        pub(crate) fn listing(releases: Vec<FirmwareRelease>) -> Arc<Fake> {
            Arc::new(Fake {
                listing: Mutex::new(Ok(releases)),
                listings: AtomicUsize::new(0),
                hold_listing: Mutex::new(None),
                hold_download: Mutex::new(None),
                failures: Mutex::new(0),
                downloaded: Mutex::new(Vec::new()),
            })
        }

        /// Holds the next download until the sender returned goes.
        pub(crate) fn hold_download(&self) -> mpsc::Sender<()> {
            hold(&self.hold_download)
        }

        fn downloaded(&self) -> Vec<String> {
            self.downloaded.lock().unwrap().clone()
        }
    }

    impl FirmwareCatalog for Fake {
        fn list_releases(&self, _: &str, _: &str) -> Result<Vec<FirmwareRelease>, FirmwareError> {
            self.listings.fetch_add(1, Ordering::Relaxed);
            wait(&self.hold_listing);
            let listing = self.listing.lock().unwrap().clone();
            listing.map_err(FirmwareError::Catalog)
        }

        fn download(&self, release: &FirmwareRelease) -> Result<Vec<u8>, FirmwareError> {
            wait(&self.hold_download);
            let mut downloaded = self.downloaded.lock().unwrap();
            downloaded.push(release.filename.clone());
            let mut failures = self.failures.lock().unwrap();
            match failures.checked_sub(1) {
                Some(left) => {
                    *failures = left;
                    Err(FirmwareError::Catalog("the test's catalog failed".into()))
                }
                None => Ok(image(IMAGE)),
            }
        }
    }

    /// The simulated devices behind a proxy of the test's own, and a hub
    /// over the proxy's connection to them, which looks firmware up in the
    /// test's catalog.
    pub(crate) struct Bench {
        pub(crate) fed: Fed,
        pub(crate) catalog: Arc<Fake>,
        /// What every page hears.
        pub(crate) ear: Ear,
    }

    impl Bench {
        /// Starts the layout `config` gives, which drops no sample, behind a hub
        /// whose catalog is `catalog` and whose downloads are kept in `cache`,
        /// and waits until the hub knows what each device at `routes` runs.
        pub(crate) async fn start(
            config: Config,
            catalog: Arc<Fake>,
            cache: Option<PathBuf>,
            routes: &[&str],
        ) -> Bench {
            let source = Some(Catalog::new(catalog.clone(), cache));
            let fed = Fed::serving(config, Listen::Process, source);
            for route in routes {
                let known = |told: &Value| told["route"] == *route && !told["installed"].is_null();
                Ear::join(&fed.live).await.next("firmware", known).await;
            }
            let ear = Ear::of(&fed.live.board);
            Bench { fed, catalog, ear }
        }

        /// Every upgrade state the hub tells of the device at `/`, up to the
        /// first that `last` holds of.
        async fn upgrades(&mut self, last: impl Fn(&Value) -> bool) -> Vec<Value> {
            self.ear.until("upgrade", last).await
        }

        /// The next firmware message whose catalog stands as `catalog`.
        pub(crate) async fn catalog(&mut self, catalog: &str) -> Value {
            let stands = |told: &Value| told["catalog"]["state"] == catalog;
            self.ear.next("firmware", stands).await
        }

        /// What the device at `/` says it runs, asked past the hub.
        async fn desc(&self) -> String {
            let device = self.fed.connection.device(DeviceRoute::root());
            let desc = tokio::task::spawn_blocking(move || device.get("dev.desc"));
            desc.await.unwrap().unwrap()
        }
    }

    /// Whether an upgrade in `state` is done or failed.
    fn settled(state: &Value) -> bool {
        state["state"] == "done" || state["state"] == "failed"
    }

    /// The states of `states` in order, a run of `uploading` as one.
    fn stages(states: &[Value]) -> Vec<&str> {
        let states = states.iter().map(|state| state["state"].as_str().unwrap());
        let mut stages: Vec<&str> = states.collect();
        stages.dedup();
        stages
    }

    /// The releases of the tests' catalogs, in no order.
    fn releases() -> Vec<FirmwareRelease> {
        vec![
            release("2026-03-17", "5d1494"),
            release("2026-06-08", "000002"),
            release("2025-12-31", "bbbbbb"),
        ]
    }

    /// Records what the pages are told of the firmware of a device of
    /// [`OLD_BUILD`] as the catalog stands once a page asked, of its
    /// upgrade to the newest release in each state, and of the refusal of
    /// an upgrade the catalog lists nothing for. Each further form is of a
    /// device that runs other firmware or none the hub knows, of an upgrade
    /// from another source, of one that failed at another step, and of one
    /// done on a device whose firmware the hub cannot read.
    pub(crate) fn record(recorded: &mut crate::recorded::Recorded) {
        let root = DeviceRoute::root();
        let old = installed(OLD_DESC);
        let report = fw::check_for_update(old.clone(), &Held(releases()));
        let offline = FirmwareError::Catalog("offline".into());
        for catalog in [
            CatalogState::Checking,
            outcome(report).0,
            outcome(Err(offline)).0,
        ] {
            let installed = Some(old.clone());
            let entry = Entry {
                installed,
                catalog,
                ..Entry::default()
            };
            recorded.frame(&firmware_message(root, &entry).frame());
        }
        let undated = "Twinleaf tio-test R1 ((null)) [unknown/aaaaaa]";
        let nameless = "HUB ((null)) [2026-01-10/aaaaaa]";
        let dev = "Twinleaf tio-test R1 ((null)) [2026-06-08/000001-DEV]";
        for (desc, form) in [
            (UPGRADED_DESC, "current"),
            (undated, "unknown"),
            (nameless, "none"),
            (dev, "development"),
        ] {
            let report = fw::check_for_update(installed(desc), &Held(releases()));
            let entry = Entry {
                installed: Some(installed(desc)),
                catalog: outcome(report).0,
                ..Entry::default()
            };
            recorded.form(&firmware_message(root, &entry).frame(), form);
        }
        let unread = firmware_message(root, &Entry::default());
        recorded.form(&unread.frame(), "unread");
        let release = |date, hash, latest| Image::Release {
            release: release(date, hash),
            latest,
        };
        let newest = &release("2026-06-08", "000002", true);
        let chosen = &release("2026-03-17", "5d1494", false);
        let file = &Image::File {
            name: "image.bin".into(),
            bytes: Arc::default(),
        };
        let state = |image: &Image, state| {
            let (source, target) = (image.source(), image.target());
            match state {
                "queued" => UpgradeState::Queued { source, target },
                "downloading" => UpgradeState::Downloading { source, target },
                "finalizing" => UpgradeState::Finalizing { source, target },
                "restarting" => UpgradeState::Restarting { source, target },
                _ => UpgradeState::Uploading {
                    source,
                    target,
                    sent: IMAGE as u64 / 2,
                    size: IMAGE as u64,
                },
            }
        };
        let done = |installed: Option<&str>| UpgradeState::Done {
            source: newest.source(),
            target: newest.target(),
            installed: installed.map(|desc| info(&self::installed(desc))),
        };
        let failed = |image: &Image, reached, error: FirmwareError| UpgradeState::Failed {
            source: image.source(),
            target: image.target(),
            step: step_of(reached, &error),
            error: error.to_string(),
        };
        let offline = FirmwareError::Catalog("the test's catalog failed".into());
        let rpc = FirmwareError::Rpc(twinleaf::device::rpc::CallError::Timeout);
        let (refused, stalled) = ("bad".to_string(), "stalled".to_string());
        for (form, state) in [
            ("", UpgradeState::Idle),
            ("", state(newest, "queued")),
            ("", state(newest, "downloading")),
            ("", state(newest, "uploading")),
            ("", state(newest, "finalizing")),
            ("", state(newest, "restarting")),
            ("", done(Some(UPGRADED_DESC))),
            ("", failed(newest, Step::Download, offline)),
            ("file", state(file, "uploading")),
            ("release", state(chosen, "queued")),
            (
                "check",
                failed(chosen, Step::Upload, FirmwareError::Refused(refused)),
            ),
            (
                "upload",
                failed(chosen, Step::Upload, FirmwareError::Upload(stalled)),
            ),
            ("finalize", failed(chosen, Step::Finalize, rpc)),
            ("no-build", done(None)),
        ] {
            let frame = upgrade_message(root, state).frame();
            match form {
                "" => recorded.frame(&frame),
                form => recorded.form(&frame, form),
            }
        }
        let unlisted = Firmware::release(&State::default(), root, None).unwrap_err();
        let refused = crate::routes::refusal(crate::protocol::Ask::Upgrade, "/", unlisted);
        recorded.frame(&refused);
    }

    /// An upgrade installs the newest release, one the page chose or a file
    /// it sent, and tells each step in order, with what it installs and how
    /// much of it was sent. It cannot be taken back while the image is on its
    /// way to the device. Only a release the last check listed is installed.
    /// An image the device cannot take and a download that fails stop
    /// nothing, and any page may run the failed upgrade again. The hub
    /// compares what the device runs then with the releases it holds, and
    /// the device's settings have no values until they are read with its new
    /// table.
    #[tokio::test]
    async fn an_upgrade_installs_what_a_page_asks_and_tells_each_step() {
        let cache = format!("twinleaf-web-firmware-test-{}", std::process::id());
        let cache = std::env::temp_dir().join(cache);
        let _ = std::fs::remove_dir_all(&cache);
        let catalog = Fake::listing(releases());
        *catalog.failures.lock().unwrap() = 1;
        let mut bench = Bench::start(old(), catalog, Some(cache.clone()), &["/"]).await;
        let (page, other) = (bench.fed.live.page(), bench.fed.live.page());
        let mut settings = Ear::of(&bench.fed.live.board);
        let missing = Err("the catalog lists no such firmware for /".to_string());
        assert_eq!(page.upgrade("/", Wanted::Latest), missing);
        page.check();
        bench.catalog("checked").await;
        let unlisted = Wanted::Release(file("2099-01-01", "ffffff"));
        assert_eq!(page.upgrade("/", unlisted), missing);
        let none_failed = Err("no upgrade of / has failed".to_string());
        assert_eq!(page.retry("/"), none_failed);

        let (newest, older) = (file("2026-06-08", "000002"), file("2025-12-31", "bbbbbb"));
        // What each upgrade is of, and what it is told to go through.
        let installs = "uploading finalizing restarting done";
        let downloads = format!("downloading {installs}");
        for (wanted, what, told) in [
            (
                Some(sent("package.bin", package())),
                "file package.bin",
                "uploading failed check: the device cannot take this image: \
                 this is a signed package, and the device takes images",
            ),
            (
                Some(Wanted::Latest),
                "latest 2026-06-08 000002",
                "downloading failed download: firmware catalog error: the test's catalog failed",
            ),
            (None, "latest 2026-06-08 000002", &*downloads),
            (
                Some(Wanted::Release(older.clone())),
                "release 2025-12-31 bbbbbb",
                &downloads,
            ),
            (
                Some(sent("image.bin", image(IMAGE))),
                "file image.bin",
                installs,
            ),
        ] {
            let installed = told.ends_with("done");
            match wanted {
                Some(wanted) => page.upgrade("/", wanted).unwrap(),
                None => other.retry("/").unwrap(),
            }
            let mut states = Vec::new();
            if installed {
                states = bench.upgrades(|told| told["state"] == "finalizing").await;
                let refused = page.cancel("/").unwrap_err();
                assert!(refused.ends_with("cannot be cancelled"), "{refused}");
                assert_eq!(page.retry("/"), none_failed);
            }
            states.extend(bench.upgrades(settled).await);
            let last = states.last().unwrap();
            let words = |field: &str| last[field].as_str().unwrap_or_default();
            let mut went = stages(&states).join(" ");
            if !installed {
                went += &format!(" {}: {}", words("step"), words("error"));
            }
            assert_eq!(went, format!("queued {told}"));
            for told in &states {
                let of = [&told["source"], &told["target"]].map(|word| word.as_str().unwrap());
                assert_eq!(of.join(" "), what);
                let state = told["state"].as_str().unwrap();
                let under_way = ["uploading", "finalizing", "restarting"].contains(&state);
                assert_eq!(told["cancellable"], !under_way);
            }
            if !installed {
                assert_eq!(bench.desc().await, OLD_DESC);
                continue;
            }
            let uploads = states.iter().filter(|told| told["state"] == "uploading");
            let sent = uploads.map(|told| (told["sent"].as_u64().unwrap(), &told["size"]));
            let (sent, sizes): (Vec<u64>, Vec<&Value>) = sent.unzip();
            assert!(sizes.iter().all(|size| **size == IMAGE), "{sizes:?}");
            assert_eq!((sent[0], sent[sent.len() - 1]), (0, IMAGE as u64));
            assert!(sent.is_sorted(), "{sent:?}");
            assert_eq!(last["installed"]["build"], "000002");
            assert_eq!(bench.desc().await, UPGRADED_DESC);
            let empty = |told: &Value| told["values"] == json!({});
            settings.next("settings", empty).await;
            settings.next("settings", |told| !empty(told)).await;
        }
        let current = |told: &Value| {
            let catalog = &told["catalog"];
            catalog["status"] == "current" && catalog["releases"][0]["installed"] == true
        };
        Ear::join(&bench.fed.live)
            .await
            .next("firmware", current)
            .await;
        assert_eq!(bench.catalog.downloaded(), [newest.clone(), newest, older]);
        let newest = release("2026-06-08", "000002");
        assert!(fw::cache_path(&cache, &newest).is_file());
        let _ = std::fs::remove_dir_all(&cache);

        assert_eq!(page.retry("/"), none_failed);
        page.cancel("/").unwrap();
        let idle = bench.ear.next("upgrade", |_| true).await;
        assert_eq!((&idle["state"], idle.get("source")), (&json!("idle"), None));

        // One done before the device said what it runs learns it once it does.
        let (live, runtime) = (&bench.fed.live, tokio::runtime::Handle::current());
        let catalog = Catalog::new(bench.catalog.clone(), None);
        let firmware = Firmware::new(live.board.clone(), &live.tree, &runtime, catalog);
        let done = UpgradeState::Done {
            source: SourceKind::Latest,
            target: String::new(),
            installed: None,
        };
        assert!(firmware.tell(DeviceRoute::root(), 0, done));
        firmware.installed(DeviceRoute::root(), installed(UPGRADED_DESC));
        let said = |told: &Value| !told["installed"].is_null();
        let done = bench.ear.next("upgrade", said).await;
        assert_eq!(done["installed"]["build"], "000002");
    }

    /// An upgrade taken back while it downloads stands idle at once, and
    /// the image that comes after is discarded. Nothing reaches the device,
    /// and no page hears of an upload.
    #[tokio::test]
    async fn an_upgrade_cancelled_while_it_downloads_sends_the_device_nothing() {
        let mut bench = Bench::start(old(), Fake::listing(releases()), None, &["/"]).await;
        let page = bench.fed.live.page();
        page.check();
        bench.catalog("checked").await;
        let held = bench.catalog.hold_download();
        page.upgrade("/", Wanted::Latest).unwrap();
        bench.upgrades(|told| told["state"] == "downloading").await;
        page.cancel("/").unwrap();
        let next = bench.ear.next("upgrade", |_| true).await;
        assert_eq!(next["state"], "idle");
        drop(held);
        while bench.catalog.downloaded().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        bench.ear.hears_no("upgrade").await;
        assert!(!bench.fed.live.upgrading());
        assert_eq!(bench.desc().await, OLD_DESC);
    }

    /// An image fails the check on a device that takes signed packages, and
    /// a device that stops answering while it takes an image fails the
    /// upgrade at the upload.
    #[tokio::test]
    async fn an_image_the_device_does_not_take_fails_where_it_stopped() {
        for (upload, step) in [(UploadKind::Signed, "check"), (UploadKind::Image, "upload")] {
            let config = Config {
                upload,
                ..Config::default()
            };
            let mut bench = Bench::start(config, Fake::listing(Vec::new()), None, &["/"]).await;
            let large = sent("large.bin", image(MAX_IMAGE as usize / 2));
            bench.fed.live.page().upgrade("/", large).unwrap();
            let sending = |told: &Value| settled(told) || told["sent"].as_u64() > Some(0);
            let mut last = bench.ear.next("upgrade", sending).await;
            if step == "upload" {
                bench.fed.served = None;
                last = bench.ear.next("upgrade", settled).await;
            }
            assert_eq!(last["state"], "failed");
            assert_eq!(last["step"], step);
        }
    }

    /// Upgrades run one at a time, in the order asked, and one waits while
    /// another runs. A device whose upgrade waits or runs takes no other,
    /// one that waits can be taken back, and a device there is not takes
    /// none.
    #[tokio::test]
    async fn upgrades_run_one_at_a_time_in_the_order_asked() {
        let routes = ["/0", "/1", "/2"];
        let config = Config {
            layout: routes.iter().map(|route| route.parse().unwrap()).collect(),
            ..Config::default()
        };
        let mut bench = Bench::start(config, Fake::listing(Vec::new()), None, &routes).await;
        let page = bench.fed.live.page();
        let file = || sent("image.bin", image(IMAGE));
        for route in routes {
            page.upgrade(route, file()).unwrap();
        }
        let running = Err("an upgrade of /0 is already running".into());
        assert_eq!(page.upgrade("/0", file()), running);
        let missing = Err("there is no device at /7".into());
        assert_eq!(page.upgrade("/7", Wanted::Latest), missing);
        page.cancel("/2").unwrap();

        let last = |told: &Value| told["route"] == "/1" && settled(told);
        let told = bench.upgrades(last).await;
        bench.ear.hears_no("upgrade").await;
        let of = |told: &Value| (told["route"].clone(), told["state"].clone());
        let mut told: Vec<(Value, Value)> = told.iter().map(of).collect();
        told.dedup();
        let queued = routes.map(|route| (route, "queued"));
        let runs = ["/0", "/1"].map(|route| {
            ["uploading", "finalizing", "restarting", "done"].map(|state| (route, state))
        });
        let want = [&queued[..], &[("/2", "idle")], runs.as_flattened()].concat();
        let want = want
            .into_iter()
            .map(|(route, state)| (route.into(), state.into()));
        assert_eq!(told, want.collect::<Vec<_>>());
    }

    /// The catalog is looked up only when a page asks, and once for asks
    /// that come while it is. What it says of the device is unreachable,
    /// none, an update or current, as it lists.
    #[tokio::test]
    async fn the_catalog_is_looked_up_only_when_a_page_asks() {
        let catalog = Fake::listing(Vec::new());
        let listed = |listing| *catalog.listing.lock().unwrap() = listing;
        let lookups = || catalog.listings.load(Ordering::Relaxed);
        listed(Err("offline".into()));
        let mut bench = Bench::start(old(), catalog.clone(), None, &["/"]).await;
        let page = bench.fed.live.page();
        bench.ear.hears_no("firmware").await;
        assert_eq!(lookups(), 0);

        let held = hold(&catalog.hold_listing);
        page.check();
        page.check();
        bench.catalog("checking").await;
        drop(held);
        let told = bench.catalog("unreachable").await;
        assert_eq!(told["catalog"]["error"], "firmware catalog error: offline");
        assert_eq!(lookups(), 1);

        for (listing, status) in [
            (Vec::new(), "none"),
            (vec![release("2026-06-08", "000002")], "update"),
            (vec![release("2026-01-10", "bbbbbb")], "current"),
        ] {
            listed(Ok(listing));
            page.check();
            assert_eq!(bench.catalog("checked").await["catalog"]["status"], status);
        }
        assert_eq!(lookups(), 4);
    }

    /// The firmware a `dev.desc` of `desc` describes, in the form the
    /// simulated device gives.
    fn installed(desc: &str) -> InstalledFirmware {
        let header: Vec<&str> = desc.split(" (").next().unwrap().split(' ').collect();
        let inside = desc.rsplit('[').next().unwrap().trim_end_matches(']');
        let (date, build) = inside.split_once('/').unwrap();
        InstalledFirmware {
            name: header.get(1).copied().unwrap_or_default().to_string(),
            revision: header.get(2).copied().unwrap_or_default().to_string(),
            build_date: fw::FirmwareDate::parse(date),
            hash: Some(build.to_string()),
            serial: None,
            is_development: build.to_ascii_uppercase().contains("DEV"),
            description: desc.to_string(),
        }
    }

    /// Once a device runs other firmware, what the catalog holds for it is
    /// found again from the releases the hub holds. A device the catalog
    /// listed none for is looked up anew, unless it runs a development
    /// build, and a catalog not checked stays as it stood.
    #[test]
    fn other_firmware_is_compared_with_the_releases_the_hub_holds() {
        let dev = "Twinleaf tio-test R1 ((null)) [2026-06-08/000001-DEV]";
        // What the hub says of a device that runs `now` once the catalog
        // answered `checked` of one that ran `before`.
        let then = |before: &str, now: &str| {
            let report = fw::check_for_update(installed(before), &Held(releases()));
            let (catalog, listed) = outcome(report);
            let entry = Entry {
                catalog,
                listed,
                ..Entry::default()
            };
            match evaluated(&entry, &installed(now)) {
                CatalogState::Checked { status, .. } => Some(status),
                other => (other != CatalogState::Unchecked).then(|| panic!("{other:?}")),
            }
        };
        assert_eq!(then(OLD_DESC, UPGRADED_DESC), Some(UpdateStatus::Current));
        assert_eq!(then(UPGRADED_DESC, OLD_DESC), Some(UpdateStatus::Update));
        for none_listed in [dev, "HUB ((null)) [2026-01-10/aaaaaa]"] {
            assert_eq!(then(none_listed, dev), Some(UpdateStatus::Development));
            assert_eq!(then(none_listed, OLD_DESC), None, "it is looked up anew");
        }
        let error = "offline".to_string();
        let entry = Entry {
            catalog: CatalogState::Unreachable { error },
            ..Entry::default()
        };
        assert_eq!(evaluated(&entry, &installed(OLD_DESC)), entry.catalog);
    }

    /// Serves the page to a browser as `tio proxy` does, over simulated
    /// devices, on a port of the test's own, so the page and the hub are
    /// driven together without the port `tio proxy` serves it on. The
    /// port is `TL_SERVE_PORT` on loopback, the simulator's arguments
    /// `TL_SERVE_SIM`, split at spaces, and it serves for
    /// `TL_SERVE_SECONDS`. The hub's catalog is the directory
    /// `TWINLEAF_FIRMWARE_DIR` names. What this process logs at info and
    /// above goes to the page's log, as what `tio proxy` prints on its
    /// console does. Run with `--ignored`.
    #[tokio::test]
    #[ignore = "a server for a browser to drive"]
    async fn the_page_is_served_over_simulated_devices() {
        /// Hands each record to the page's log, as the console of `tio proxy` does.
        struct ToPage;
        impl log::Log for ToPage {
            fn enabled(&self, metadata: &log::Metadata) -> bool {
                metadata.level() <= log::Level::Info
            }
            fn log(&self, record: &log::Record) {
                // A device's own records reach the log as its log packets do.
                if self.enabled(record.metadata()) && !record.target().starts_with("device") {
                    crate::console(record.level(), record.target(), &record.args().to_string());
                }
            }
            fn flush(&self) {}
        }
        log::set_logger(&ToPage).unwrap();
        log::set_max_level(log::LevelFilter::Info);
        let variable = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("set {name}"));
        let port: u16 = variable("TL_SERVE_PORT").parse().unwrap();
        let seconds: u64 = variable("TL_SERVE_SECONDS").parse().unwrap();
        let sim = std::env::var("TL_SERVE_SIM").unwrap_or_default();
        let args = ["tio-simulate", "--no-drop"]
            .into_iter()
            .chain(sim.split_whitespace());
        let config = <twinleaf_tools::SimulateCli as clap::Parser>::parse_from(args).config(1);
        let served = Served::new(
            config,
            Listen::Udp((Ipv4Addr::LOCALHOST, 0).into()),
            Arc::new(()),
        )
        .unwrap();
        let url = served.url.clone();
        let root = DeviceRoute::root();
        // The hub the page's first request starts finds its proxy by this.
        std::env::set_var("TWINLEAF_PROXY", format!("tcp://127.0.0.1:{port}"));
        let proxy = Proxy::host(HostOptions {
            port,
            name: "a test".to_string(),
            default: Some(Layout {
                mounts: vec![Mount {
                    url,
                    source: root,
                    prefix: root,
                }],
            }),
            foreign: Some(crate::handler(false)),
            ..HostOptions::default()
        })
        .unwrap();
        println!("serving http://127.0.0.1:{port} for {seconds} s");
        tokio::time::sleep(Duration::from_secs(seconds)).await;
        drop(served);
        proxy.shutdown();
    }
}
