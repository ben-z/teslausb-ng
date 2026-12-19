use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use crate::archive::{format_size, ArchiveBackend, ArchiveManager, ArchiveStatus};
use crate::config::RuntimeConfig;
use crate::error::{Error, Result};
use crate::filesystem::FileSystem;
use crate::gadget::{GadgetDisableGuard, UsbGadget};
use crate::idle::ProcIdleDetector;
use crate::led::{LedPattern, SysfsLedController};
use crate::mount::{fsck_image, mount_image};

static STOP_REQUESTED: AtomicBool = AtomicBool::new(false);

pub fn stop_requested() -> bool {
    STOP_REQUESTED.load(Ordering::SeqCst)
}

pub fn request_stop() {
    STOP_REQUESTED.store(true, Ordering::SeqCst);
}

#[derive(Debug, Clone)]
pub struct Coordinator<F: FileSystem> {
    archive_manager: ArchiveManager<F>,
    gadget: Option<UsbGadget>,
    led: Option<SysfsLedController>,
    idle_detector: Option<ProcIdleDetector>,
    idle_timeout: Duration,
    poll_interval: Duration,
    max_idle_interval: Duration,
    retry_interval: Duration,
}

impl<F: FileSystem> Coordinator<F> {
    pub fn new(
        archive_manager: ArchiveManager<F>,
        gadget: Option<UsbGadget>,
        config: &RuntimeConfig,
    ) -> Self {
        Self {
            archive_manager,
            gadget,
            led: None,
            idle_detector: None,
            idle_timeout: config.idle_timeout,
            poll_interval: config.poll_interval,
            max_idle_interval: config.max_poll_interval,
            retry_interval: config.retry_interval,
        }
    }

    pub fn with_led(mut self, led: SysfsLedController) -> Self {
        self.led = Some(led);
        self
    }

    pub fn with_idle_detector(mut self, detector: ProcIdleDetector) -> Self {
        self.idle_detector = Some(detector);
        self
    }

    pub fn run_once(&mut self) -> Result<bool> {
        match self.archive_manager.backend().status()? {
            ArchiveStatus::Reachable => Ok(self.do_archive_cycle()?.success),
            ArchiveStatus::Paused(ssid) => {
                eprintln!("{}", Error::UploadsPaused(ssid));
                Ok(false)
            }
            ArchiveStatus::Unreachable => Err(Error::new("archive backend is not reachable")),
        }
    }

    pub fn run(&mut self) -> Result<()> {
        let result = self.run_inner();
        let led_result = self.set_led(LedPattern::Off);
        if let Err(error) = &led_result {
            eprintln!("error: failed to turn off status LED: {error}");
        }
        result.and(led_result)
    }

    fn run_inner(&mut self) -> Result<()> {
        let mut idle_backoff = Backoff::new(self.poll_interval, self.max_idle_interval);
        while !stop_requested() {
            self.wait_for_archive()?;
            if stop_requested() {
                break;
            }

            let cycle = self.do_archive_cycle()?;
            let delay = if !cycle.success {
                idle_backoff.reset();
                self.retry_interval
            } else if cycle.files_transferred == 0 {
                let delay = idle_backoff.next();
                eprintln!(
                    "no files archived; waiting {}s before next cycle",
                    delay.as_secs()
                );
                delay
            } else {
                idle_backoff.reset();
                self.poll_interval
            };
            wait_interruptible(delay, stop_requested);
        }
        Ok(())
    }

    fn wait_for_archive(&self) -> Result<()> {
        self.set_led(LedPattern::SlowBlink)?;
        let mut backoff = Backoff::new(self.poll_interval, self.max_idle_interval);
        let mut last_pause = None;
        while !stop_requested() {
            let status = self.archive_manager.backend().status();
            if stop_requested() {
                return Ok(());
            }
            let delay = match status? {
                ArchiveStatus::Reachable => return Ok(()),
                ArchiveStatus::Paused(ssid) => {
                    if last_pause.as_ref() != Some(&ssid) {
                        eprintln!("uploads paused on Wi-Fi network {ssid:?}");
                        last_pause = Some(ssid);
                        backoff.reset();
                    }
                    self.poll_interval
                }
                ArchiveStatus::Unreachable => {
                    last_pause = None;
                    let delay = backoff.next();
                    eprintln!(
                        "archive backend not reachable; retrying in {}s",
                        delay.as_secs()
                    );
                    delay
                }
            };
            wait_interruptible(delay, stop_requested);
        }
        Ok(())
    }

    fn do_archive_cycle(&mut self) -> Result<ArchiveCycle> {
        let has_pending = self.archive_manager.has_pending_snapshot()?;
        if matches!(self.archive_manager.backend(), ArchiveBackend::None) {
            if has_pending {
                return Err(Error::new(
                    "archiving is disabled while snapshots await upload; restore their archive configuration before retrying",
                ));
            }
            return Ok(ArchiveCycle {
                success: true,
                files_transferred: 0,
            });
        }
        self.set_led(LedPattern::FastBlink)?;
        if (!has_pending && !self.wait_for_usb_idle()) || stop_requested() {
            return Ok(ArchiveCycle {
                success: false,
                files_transferred: 0,
            });
        }

        let result = self.archive_manager.archive_pending_or_new_snapshot()?;
        if let Some(error) = &result.error {
            eprintln!(
                "warning: archive finished with issues: {} files transferred, {}: {error}",
                result.files_transferred,
                format_size(result.bytes_transferred)
            );
        } else {
            eprintln!(
                "archive complete: {} files transferred, {}",
                result.files_transferred,
                format_size(result.bytes_transferred)
            );
        }

        let needs_cleanup = result
            .archived_files
            .iter()
            .any(|(name, files)| name != "RecentClips" && !files.is_empty());
        if needs_cleanup && !stop_requested() && self.wait_for_usb_idle() && !stop_requested() {
            self.delete_archived_files(&result)?;
        }

        if result.success() {
            self.archive_manager.retire_snapshot(&result)?;
        } else {
            eprintln!(
                "retained pending archive snapshot {} for retry",
                result.snapshot_id
            );
        }

        let cycle = ArchiveCycle {
            success: result.success(),
            files_transferred: result.files_transferred,
        };
        if cycle.success {
            self.set_led(LedPattern::Heartbeat)?;
        } else {
            self.set_led(LedPattern::SlowBlink)?;
        }
        Ok(cycle)
    }

    fn delete_archived_files(&self, result: &crate::archive::ArchiveResult) -> Result<()> {
        self.set_led(LedPattern::Heartbeat)?;
        let guard = if let Some(gadget) = &self.gadget {
            Some(GadgetDisableGuard::disable_if_needed(gadget.clone())?)
        } else {
            None
        };

        let cam_disk: PathBuf = self.archive_manager.cam_disk_path().to_path_buf();
        fsck_image(&cam_disk)?;
        let mounted = mount_image(&cam_disk)?;
        let (deleted, skipped) = self
            .archive_manager
            .delete_archived_files(result, mounted.path())?;
        mounted.unmount()?;
        if let Some(guard) = guard {
            guard.restore()?;
        }
        eprintln!(
            "clean up complete: deleted {}, skipped {}",
            deleted, skipped
        );
        Ok(())
    }

    fn set_led(&self, pattern: LedPattern) -> Result<()> {
        if let Some(led) = &self.led {
            led.set_pattern(pattern)?;
        }
        Ok(())
    }

    fn wait_for_usb_idle(&mut self) -> bool {
        if let Some(detector) = &mut self.idle_detector {
            eprintln!(
                "waiting up to {}s for USB writes to become idle",
                self.idle_timeout.as_secs()
            );
            return detector.wait_for_idle(self.idle_timeout);
        }
        true
    }
}

#[derive(Debug, Clone, Copy)]
struct ArchiveCycle {
    success: bool,
    files_transferred: u64,
}

#[derive(Debug, Clone)]
struct Backoff {
    base: Duration,
    max: Duration,
    current: Duration,
}

impl Backoff {
    fn new(base: Duration, max: Duration) -> Self {
        Self {
            base,
            max,
            current: base.min(max),
        }
    }

    fn next(&mut self) -> Duration {
        let value = self.current;
        self.current = (self.current * 2).min(self.max);
        value
    }

    fn reset(&mut self) {
        self.current = self.base.min(self.max);
    }
}

pub fn wait_interruptible(delay: Duration, stopped: impl Fn() -> bool) {
    let mut waited = Duration::ZERO;
    while waited < delay && !stopped() {
        let step = Duration::from_millis(250).min(delay - waited);
        thread::sleep(step);
        waited += step;
    }
}

pub fn install_signal_handlers() -> Result<()> {
    use std::os::raw::c_int;

    const SIGINT: c_int = 2;
    const SIGTERM: c_int = 15;

    unsafe extern "C" {
        fn signal(signum: c_int, handler: extern "C" fn(c_int)) -> usize;
    }

    extern "C" fn handle_signal(_signum: c_int) {
        request_stop();
    }

    for signum in [SIGINT, SIGTERM] {
        if unsafe { signal(signum, handle_signal) } == usize::MAX {
            return Err(Error::from(std::io::Error::last_os_error())
                .context(format!("failed to install handler for signal {signum}")));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ArchiveConfig;
    use crate::filesystem::MockFileSystem;
    use crate::snapshot::SnapshotManager;
    use std::path::Path;

    fn disabled_coordinator(
        fs: MockFileSystem,
    ) -> (Coordinator<MockFileSystem>, SnapshotManager<MockFileSystem>) {
        let camera = PathBuf::from("/backingfiles/cam_disk.bin");
        fs.write_bytes(&camera, b"recording");
        let snapshots = SnapshotManager::new(
            fs.clone(),
            camera.clone(),
            PathBuf::from("/backingfiles/snapshots"),
        )
        .unwrap();
        let manager = ArchiveManager::new(
            fs,
            snapshots.clone(),
            ArchiveBackend::None,
            camera,
            &ArchiveConfig::default(),
        );
        (
            Coordinator::new(manager, None, &RuntimeConfig::default()),
            snapshots,
        )
    }

    #[test]
    fn disabled_archiving_succeeds_without_creating_snapshots() {
        let fs = MockFileSystem::new();
        let (mut coordinator, snapshots) = disabled_coordinator(fs.clone());

        let result = coordinator.do_archive_cycle().unwrap();

        assert!(result.success);
        assert_eq!(result.files_transferred, 0);
        assert!(snapshots.get_snapshots().unwrap().is_empty());
        assert!(!fs.exists(Path::new("/backingfiles/snapshots/.next-id")));
        assert_eq!(
            fs.read_bytes("/backingfiles/cam_disk.bin").unwrap(),
            b"recording"
        );
    }

    #[test]
    fn disabled_archiving_rejects_and_preserves_pending_snapshots() {
        let fs = MockFileSystem::new();
        let (mut coordinator, snapshots) = disabled_coordinator(fs.clone());
        let snapshot = snapshots.create_snapshot("pending archive plan").unwrap();

        let error = coordinator.do_archive_cycle().unwrap_err();

        assert!(error.to_string().contains("archiving is disabled"));
        assert_eq!(snapshots.get_snapshots().unwrap().len(), 1);
        assert!(fs.exists(&snapshot.toc_path()));
        assert_eq!(fs.read_bytes(snapshot.image_path()).unwrap(), b"recording");
        assert_eq!(
            fs.read_text(snapshot.archive_plan_path()).unwrap(),
            "pending archive plan"
        );
    }

    #[test]
    fn backoff_yields_exponential_sequence_capped_at_max() {
        let mut backoff = Backoff::new(Duration::from_secs(5), Duration::from_secs(300));
        let values = (0..9).map(|_| backoff.next().as_secs()).collect::<Vec<_>>();
        assert_eq!(values, vec![5, 10, 20, 40, 80, 160, 300, 300, 300]);
    }

    #[test]
    fn backoff_starts_capped_when_base_exceeds_max() {
        let mut backoff = Backoff::new(Duration::from_secs(100), Duration::from_secs(50));
        assert_eq!(backoff.next(), Duration::from_secs(50));
        assert_eq!(backoff.next(), Duration::from_secs(50));
    }

    #[test]
    fn backoff_reset_returns_to_base() {
        let mut backoff = Backoff::new(Duration::from_secs(5), Duration::from_secs(60));
        assert_eq!(backoff.next(), Duration::from_secs(5));
        assert_eq!(backoff.next(), Duration::from_secs(10));
        backoff.reset();
        assert_eq!(backoff.next(), Duration::from_secs(5));
    }

    #[test]
    fn wait_interruptible_returns_promptly_when_stop_is_set() {
        let started = std::time::Instant::now();
        wait_interruptible(Duration::from_secs(10), || true);
        assert!(started.elapsed() < Duration::from_millis(50));
    }
}
