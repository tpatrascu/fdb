//! Drops materialized views that users stopped using, after the TTL the view was given.
//!
//! The TTL is written once, by `CREATE` or `ALTER`. How long a view has been unused is known
//! in memory only, so every open starts it again.

use super::view_drop::{CatalogChange, ViewDropper};
use super::*;
use crate::dbsp::usage::{ViewUse, ViewUses};

const MIN_POLL: Duration = Duration::from_secs(1);
const MAX_POLL: Duration = Duration::from_secs(60);

/// The TTL of a view and how long nobody has used it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ViewTtl {
    pub ttl: Duration,
    /// Zero while the view is in use. Starts again when the database opens.
    pub idle: Duration,
}

/// Work of the thread that drops unused views, since the database was opened.
#[derive(Debug, Clone, Default)]
pub struct ViewTtlStats {
    pub expired: u64,
    pub failures: u64,
    /// Name of the view that expired last.
    pub last_expired: Option<String>,
    pub last_error: Option<String>,
}

#[derive(Default)]
struct Control {
    stop: bool,
    poked: bool,
    thread: Option<std::thread::JoinHandle<()>>,
}

/// Shared by the database and its expiry thread. Holds no reference to the `Database`.
pub(super) struct ViewTtlSweeper {
    dropper: Arc<ViewDropper>,
    control: Mutex<Control>,
    wake: Condvar,
    /// Held during a sweep, so that one that returns has seen every earlier drop finished.
    sweeping: Mutex<()>,
    stats: Mutex<ViewTtlStats>,
}

impl ViewTtlSweeper {
    pub(super) fn new(dropper: Arc<ViewDropper>) -> Self {
        Self {
            dropper,
            control: Mutex::default(),
            wake: Condvar::new(),
            sweeping: Mutex::default(),
            stats: Mutex::default(),
        }
    }

    pub(super) fn stats(&self) -> ViewTtlStats {
        self.stats.lock().unwrap().clone()
    }

    /// Start the thread unless it runs.
    pub(super) fn ensure_running(self: &Arc<Self>) -> Result<()> {
        let mut control = self.control.lock().unwrap();
        if control.thread.is_none() && !control.stop {
            let this = Arc::clone(self);
            control.thread = Some(
                std::thread::Builder::new()
                    .name("fdb-view-ttl".into())
                    .spawn(move || this.run())?,
            );
        }
        Ok(())
    }

    /// Have the thread look at the TTLs again.
    pub(super) fn poke(&self) {
        self.control.lock().unwrap().poked = true;
        self.wake.notify_all();
    }

    pub(super) fn stop(&self) {
        let thread = {
            let mut control = self
                .control
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            control.stop = true;
            control.thread.take()
        };
        self.wake.notify_all();
        if let Some(thread) = thread {
            let _ = thread.join();
        }
    }

    fn run(&self) {
        loop {
            // A TTL that changes after this has poked the thread by the time it would wait.
            let interval = self.poll_interval();
            {
                let mut control = self.control.lock().unwrap();
                if !control.stop && !control.poked {
                    control = match interval {
                        Some(delay) => self.wake.wait_timeout(control, delay).unwrap().0,
                        None => self.wake.wait(control).unwrap(),
                    };
                }
                if control.stop {
                    return;
                }
                control.poked = false;
            }
            self.sweep();
        }
    }

    /// `None` when no view has a TTL.
    fn poll_interval(&self) -> Option<Duration> {
        self.dropper
            .views
            .views_in_order()
            .iter()
            .filter_map(|v| v.usage().ttl_secs())
            .min()
            .map(|secs| (Duration::from_secs(secs.into()) / 10).clamp(MIN_POLL, MAX_POLL))
    }

    /// Drop every view that is past its TTL, dependents before the views they read.
    pub(super) fn sweep(&self) {
        let _one = self.sweeping.lock().unwrap_or_else(|e| e.into_inner());
        for view in self.dropper.views.views_in_order().into_iter().rev() {
            if view.usage().ttl_secs().is_none() {
                continue;
            }
            // A durable slot is a user of the view for as long as it exists.
            if self.dropper.cdc.references_view(view.view_id()) {
                view.usage().touch();
                continue;
            }
            if !view.usage().is_expired() {
                continue;
            }
            // An error from `begin_expiry` left the view as it was, and the next sweep tries
            // again. After that the view is no longer registered, and a reopen decides about
            // it like after a failed DROP.
            let dropped = self
                .dropper
                .begin_expiry(&view)
                .and_then(|pending| pending.map_or(Ok(false), |p| self.dropper.finish(p)));
            let mut stats = self.stats.lock().unwrap();
            match dropped {
                Ok(true) => {
                    stats.expired += 1;
                    stats.last_expired = Some(view.name().to_string());
                }
                Ok(false) => {}
                Err(err) => {
                    stats.failures += 1;
                    stats.last_error = Some(format!("view '{}': {err}", view.name()));
                }
            }
        }
    }
}

/// Whole seconds, rounded up.
fn ttl_secs(ttl: Duration) -> Result<u32> {
    let secs = ttl.as_secs() + u64::from(ttl.subsec_nanos() > 0);
    match u32::try_from(secs) {
        Ok(secs) if secs > 0 => Ok(secs),
        _ => Err(Error::InvalidConfig(format!(
            "the TTL of a view must be from 1 to {} seconds",
            u32::MAX
        ))),
    }
}

impl Database {
    /// Drop view `name` once no user has used it for `ttl`. `None` keeps it until it is
    /// dropped by hand, which is the default.
    ///
    /// Reads, deltas applied to the view, open subscriptions, durable slots and `ALTER` count as
    /// use. Changes to the source tables do not. A view that another view reads does not expire. The expiry is a real
    /// drop: **the definition and all saved state are deleted**. A reopened database gives
    /// every view its full TTL again.
    pub fn set_view_ttl(&self, name: &str, ttl: Option<Duration>) -> Result<()> {
        let secs = ttl.map(ttl_secs).transpose()?;
        let (view, one) = self.use_view(name)?;
        if secs.is_some() {
            // Before the TTL is logged, so that a view never has one that nobody enforces.
            self.view_ttl.ensure_running()?;
        }
        let set = one.finish(self.log_view_ttl(&view, secs));
        self.view_ttl.poke();
        set
    }

    fn log_view_ttl(&self, view: &MaterializedView, secs: Option<u32>) -> Result<()> {
        let _reserve = may_use_reserve();
        let id = view.view_id();
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        if !view.is_in_memory()
            && let Some(tid) = self.catalog.read().unwrap().incomplete_drop
        {
            return Err(Error::RecoveryRequired(RecoveryCause::Table(tid)));
        }
        // `begin` of a drop takes the persist lock too, so the view stays until this is logged.
        if self.views.is_being_dropped(view)
            || self
                .views
                .get_view_by_id(id)
                .is_none_or(|v| v.registration_id() != view.registration_id())
        {
            return Err(view_not_found(view.name()));
        }
        if view.is_in_memory() {
            view.usage().set_ttl_secs(secs);
            return Ok(());
        }
        let writer = &self.view_dropper.writer;
        let image = writer.page(&CatalogChange {
            view_ttl: Some((id, secs)),
            ..CatalogChange::default()
        })?;
        let lsn = writer.log(&image)?;
        {
            let mut cat = self.catalog.write().unwrap();
            match secs {
                Some(secs) => _ = cat.view_ttl.insert(id, secs),
                None => _ = cat.view_ttl.remove(&id),
            }
        }
        view.usage().set_ttl_secs(secs);
        writer.install_logged(image, lsn)?;
        self.wal.sync_up_to(lsn)
    }

    /// The TTL of view `name`, or `None` if it never expires. Asking is not a use.
    pub fn view_ttl(&self, name: &str) -> Result<Option<ViewTtl>> {
        let view = self.get_view(name).ok_or_else(|| view_not_found(name))?;
        Ok(view.usage().ttl_secs().map(|secs| ViewTtl {
            ttl: Duration::from_secs(secs.into()),
            idle: view.usage().idle(),
        }))
    }

    /// Look up view `name` for a user operation, which keeps it from expiring until the
    /// returned guard drops.
    pub(crate) fn use_view(&self, name: &str) -> Result<(Arc<MaterializedView>, ViewUse)> {
        if let Some(err) = self.blocked_view_error(name) {
            return Err(err);
        }
        self.try_use_view(name).ok_or_else(|| view_not_found(name))
    }

    pub(super) fn try_use_view(&self, name: &str) -> Option<(Arc<MaterializedView>, ViewUse)> {
        loop {
            let view = self.views.get_view(name)?;
            if let Some(one) = view.usage().begin() {
                return Some((view, one));
            }
            // Expiry closed the view under the registry lock, so this waits for its decision.
            if self.views.is_being_dropped(&view) {
                return None;
            }
        }
    }

    /// Start using every view a statement was planned against.
    pub(crate) fn use_views(&self, stamps: &[(String, u64)]) -> Result<ViewUses> {
        let mut uses = ViewUses::default();
        for (name, registration_id) in stamps {
            match self.try_use_view(name) {
                Some((view, one)) if view.registration_id() == *registration_id => uses.push(one),
                other => {
                    if let Some((_, one)) = other {
                        one.discard();
                    }
                    uses.discard();
                    self.check_view_not_revoked(name, *registration_id)?;
                    return Err(crate::sql::executor::stale_view(name));
                }
            }
        }
        Ok(uses)
    }
}

fn view_not_found(name: &str) -> Error {
    Error::SqlPlan(format!("materialized view '{name}' not found"))
}
