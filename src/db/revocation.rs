//! Dropping the views that a change of users and rights affects (UP-21 and UP-22).
//!
//! A materialized view contains what its creator could read when it was built. If that changes,
//! the view becomes unreadable at once, together with all views above it, and is then dropped with
//! its slots. This runs after the new rights are in effect, so a crash can come before it. Then
//! [`Database::open`] makes the same comparison before it accepts calls.
//!
//! Other users may follow a view that shows them the same as its creator. If their rights change,
//! only their readers end, see [`crate::sql::ViewReader`].
//!
//! An ordinary view contains nothing. It is dropped only with the user that created it.

use super::view_drop::LoggedImage;
use super::views::view_sources;
use super::*;
use crate::ingest::RelationId;
use crate::rights::{Rights, ViewSources, rights_changed};
use crate::types::UserId;

/// How long to wait for somebody else who drops the same view, before leaving the rest to them.
const OTHER_DROP: Duration = Duration::from_secs(5);

impl Database {
    /// Fail unless a new view over `sources` still has the rights that it was bound with, as
    /// `creator` says. `None` for a view of the host, which needs none.
    ///
    /// Counts for the view if `catalog_persist_lock` is held from here until it is registered. A
    /// change of rights is in effect before it takes this lock to look for the views that it
    /// affects, so either it finds the view or this fails.
    pub(super) fn check_view_creator(
        &self,
        sources: &ViewSources,
        name: &str,
        creator: Option<ViewCreator>,
    ) -> Result<()> {
        let mut creators = sources.views().map(|id| self.relation_creator(id));
        if creators.any(|user| self.rights().is_being_dropped(user)) {
            return Err(rights_changed(name));
        }
        let Some(creator) = creator else {
            return Ok(());
        };
        let rights = self.rights().current();
        if rights.creates_views(creator.user)
            && rights.view_creator(self, creator.user, sources) == creator
        {
            Ok(())
        } else {
            Err(rights_changed(name))
        }
    }

    /// The first view of somebody else that reads a view of one of `users`, and that view.
    pub(crate) fn view_over_views_of(&self, users: &[UserId]) -> Option<(String, String)> {
        let _persist = self.catalog_persist_lock.lock().unwrap();
        let theirs = |id| {
            self.relation_creator(id)
                .is_some_and(|u| users.contains(&u))
        };
        let above = |id: ViewId, sources: &[ViewId]| {
            if theirs(RelationId::View(id)) {
                return None;
            }
            let mut sources = sources.iter().map(|id| RelationId::View(*id));
            self.relation_name(sources.find(|id| theirs(*id))?)
        };
        let ordinary = self.catalog.read().unwrap().ordinary_views.clone();
        let ordinary = ordinary.into_iter().map(|view| {
            let below = above(view.view_id, &view.source_view_ids);
            (view.name, below)
        });
        let materialized = self.views.views_in_order();
        let catalog_views = self.catalog.read().unwrap().views_catalog.clone();
        let materialized = materialized
            .into_iter()
            .map(|view| {
                let below = above(view.view_id(), view.source_view_ids());
                (view.name().to_string(), below)
            })
            .chain(catalog_views.into_iter().map(|entry| {
                let below = above(entry.view_id, &entry.source_view_ids);
                (entry.name, below)
            }));
        (ordinary.chain(materialized)).find_map(|(name, below)| Some((name, below?)))
    }

    /// Drop the views that do not fit the current rights. They are unreadable when this returns,
    /// even if dropping one fails. The next change tries again then, and so does the next open.
    ///
    /// Returns whether there was one. Call without any lock but the one that serializes changes of
    /// rights.
    pub(crate) fn drop_views_without_rights(&self) -> bool {
        // Their creators do not exist anymore, so they are unreadable already.
        let ordinary = self.drop_ordinary_views_without_creator().unwrap_or(true);
        #[cfg(test)]
        self.run_test_rights_hook("ordinary views dropped");
        let revoked = self.revoke_views();
        #[cfg(test)]
        self.run_test_rights_hook("views unreadable");
        for view in revoked.iter().rev() {
            let _ = self.drop_revoked_view(view);
            #[cfg(test)]
            self.run_test_rights_hook("view dropped");
        }
        let blocked_stale = self.drop_blocked_views_without_rights();
        ordinary || !revoked.is_empty() || blocked_stale
    }

    /// Drop any blocked stored materialized views whose creator lost rights (UP-21), e.g. while
    /// native functions are disabled or after a recovery block.
    fn drop_blocked_views_without_rights(&self) -> bool {
        let (mut entries, blocked_ids) = {
            let cat = self.catalog.read().unwrap();
            if cat.blocked_runtime.by_id.is_empty() {
                return false;
            }
            (
                cat.views_catalog.clone(),
                cat.blocked_runtime
                    .by_id
                    .keys()
                    .copied()
                    .collect::<HashSet<_>>(),
            )
        };
        entries.sort_by_key(|e| e.view_id);
        let mut stale = Vec::new();
        for entry in &entries {
            if !blocked_ids.contains(&entry.view_id) {
                continue;
            }
            if self.is_stale_view(entry, &stale, &blocked_ids) {
                stale.push(entry.view_id);
            }
        }
        if stale.is_empty() {
            return false;
        }
        let _ = self.drop_stale_views(&stale);
        true
    }

    #[cfg(test)]
    pub(crate) fn run_test_rights_hook(&self, step: &'static str) {
        // Taken out while it runs, so that it can use the database.
        let hook = self.test_rights_hook.lock().unwrap().take();
        if let Some(mut hook) = hook {
            hook(step);
            *self.test_rights_hook.lock().unwrap() = Some(hook);
        }
    }

    /// Make materialized views unreadable. Returns them, each before those above it. Of the others,
    /// end the readers of users who do not read the same as the creator anymore.
    fn revoke_views(&self) -> Vec<Arc<MaterializedView>> {
        let _persist = self.catalog_persist_lock.lock().unwrap();
        let rights = self.rights().current();
        let creators = self.catalog.read().unwrap().view_creators.clone();
        let mut ids = HashSet::new();
        let mut views = self.views.views_in_order();
        views.retain(|view| {
            let sources = || view_sources(view);
            let creator = creators.get(&view.view_id());
            let affected = view.source_view_ids().iter().any(|id| ids.contains(id))
                || creator.is_some_and(|c| self.differs(&rights, c, &sources()));
            if affected {
                ids.insert(view.view_id());
                return true;
            }
            for user in view.cdc_hub.reading_users() {
                if !creator.is_some_and(|c| rights.reads_like(self, user, &sources(), c)) {
                    view.cdc_hub.revoke_user(user);
                }
            }
            false
        });
        for view in &views {
            self.cdc.revoke_view(view.view_id(), view.name());
            self.views.revoke(view);
            if let Some(epoch) = view.epoch() {
                epoch.wake_readers();
            }
        }
        if !views.is_empty() {
            self.view_dropper.wake_view_barriers();
        }
        views
    }

    /// Whether a view was built with other rights than its creator has now.
    fn differs(&self, rights: &Rights, creator: &ViewCreator, sources: &ViewSources) -> bool {
        !rights.users.contains_key(&creator.user)
            || rights.view_creator(self, creator.user, sources) != *creator
    }

    fn drop_revoked_view(&self, view: &Arc<MaterializedView>) -> Result<()> {
        // A slot that was being created exists now or has failed, and there are no new ones.
        drop(view.lock_enrollment());
        for slot in self.cdc.list_slots() {
            if slot.view_id() == Some(view.view_id()) {
                self.drop_cdc_slot(&slot.name, slot.generation)?;
            }
        }
        #[cfg(test)]
        self.run_test_rights_hook("slots dropped");
        if let Some(pending) = (self.view_dropper).begin_if(view.name(), Some(view.view_id()))? {
            self.view_dropper.finish(pending)?;
            return Ok(());
        }
        // The views below this one can only be dropped after it.
        let start = Instant::now();
        while self.view_by_id(view.view_id()).is_some() && start.elapsed() < OTHER_DROP {
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(())
    }

    /// Returns whether there was one. A view that somebody else still uses stays, which only a
    /// damaged catalog can contain.
    pub(super) fn drop_ordinary_views_without_creator(&self) -> Result<bool> {
        let _reserve = may_use_reserve();
        let _checkpoint = self.checkpoint_gate.read().unwrap();
        let _order = self.commit_ddl_gate.write().unwrap();
        let _persist = self.catalog_persist_lock.lock().unwrap();
        let rights = self.rights().current();
        let mut entries = self.catalog.read().unwrap().ordinary_views.clone();
        let before = entries.len();
        let gone = |entry: &OrdinaryViewEntry| {
            (entry.creator).is_some_and(|user| !rights.users.contains_key(&user))
        };
        // Dependents have higher IDs than what they read.
        entries.sort_by_key(|entry| entry.view_id);
        for i in (0..before).rev() {
            let id = entries[i].view_id;
            if gone(&entries[i]) && !entries.iter().any(|e| e.source_view_ids.contains(&id)) {
                entries.remove(i);
            }
        }
        if entries.len() == before {
            return Ok(false);
        }
        self.publish_ordinary_views(entries, None)?;
        Ok(true)
    }

    /// Whether [`Self::open`] has to drop the materialized view of `entry` instead of restoring it:
    /// its creator has other rights now, or it reads one of `dropped`. The rights to all non-blocked
    /// views that it reads must be loaded. Dependents of non-stale `blocked` views are not dropped
    /// merely because their upstream view is unloaded (N8c).
    pub(super) fn is_stale_view(
        &self,
        entry: &ViewCatalogEntry,
        dropped: &[ViewId],
        blocked: &HashSet<ViewId>,
    ) -> bool {
        if entry.source_view_ids.iter().any(|id| dropped.contains(id)) {
            return true;
        }
        let creator = (self.catalog.read().unwrap().view_creators)
            .get(&entry.view_id)
            .copied();
        let Some(c) = creator else {
            return false;
        };
        let rights = self.rights().current();
        if !rights.users.contains_key(&c.user) {
            return true;
        }
        if entry.source_view_ids.iter().any(|id| blocked.contains(id)) {
            // An unloaded blocked upstream view has `VIEW_NOT_LOADED` on its grants, so comparing
            // the full `view_creator` hash would falsely mark healthy dependents stale when UDFs
            // are disabled. Still drop if the creator directly lost `EXECUTE` on any function this
            // view names.
            return entry
                .function_ids
                .iter()
                .any(|&fid| !rights.can_execute(c.user, fid));
        }
        let sources = ViewSources::new(
            &entry.table_bindings,
            &entry.source_view_ids,
            &entry.function_ids,
        );
        self.differs(&rights, &c, &sources)
    }

    /// Drop materialized views that [`Self::open`] has not restored, given in the order of their
    /// IDs. After a crash in between, the next open goes on.
    pub(super) fn drop_stale_views(&self, views: &[ViewId]) -> Result<()> {
        for &id in views.iter().rev() {
            for slot in self.cdc.list_slots() {
                if slot.view_id() == Some(id) {
                    self.cdc.drop_slot(&slot.name, slot.generation)?;
                }
            }
            let _persist = self.catalog_persist_lock.lock().unwrap();
            let (image, lsn): LoggedImage = self.view_dropper.log_removal(id)?;
            self.install_logged_catalog_image(image, lsn)?;
            self.wal.sync_up_to(lsn)?;
            let config = {
                let mut catalog = self.catalog.write().unwrap();
                catalog.event_time.remove(&id);
                catalog.cdc_config.clone()
            };
            self.cdc.apply_config(config);
            self.cdc.release_view(id)?;
            crate::dbsp::checkpoint::destroy_view_dir(&self.dir, id);
        }
        Ok(())
    }

    /// The views that read the table `id` directly, or have a trigger that writes to it.
    pub(crate) fn views_over_table(&self, id: TableId) -> Vec<RelationId> {
        let (ordinary, catalog_views) = {
            let cat = self.catalog.read().unwrap();
            (cat.ordinary_views.clone(), cat.views_catalog.clone())
        };
        let ordinary = (ordinary.iter())
            .filter(|view| {
                let mut actions = view.triggers.iter().flat_map(|trigger| &trigger.actions);
                view.table_bindings.iter().any(|b| b.table_id == id)
                    || actions.any(|action| action.table_id == id)
            })
            .map(|view| view.view_id);
        let materialized = self.views.views_in_order();
        let materialized = (materialized.iter())
            .filter(|view| view.source_table_ids().contains(&id))
            .map(|view| view.view_id());
        let blocked = catalog_views
            .iter()
            .filter(|entry| {
                entry.source_table_ids.contains(&id)
                    || entry.table_bindings.iter().any(|b| b.table_id == id)
            })
            .map(|entry| entry.view_id);
        let ids: BTreeSet<ViewId> = ordinary.chain(materialized).chain(blocked).collect();
        ids.into_iter().map(RelationId::View).collect()
    }

    /// The relations that read the view `id` directly.
    pub(crate) fn views_over(&self, id: ViewId) -> Vec<RelationId> {
        let (ordinary, catalog_views) = {
            let cat = self.catalog.read().unwrap();
            (cat.ordinary_views.clone(), cat.views_catalog.clone())
        };
        let ordinary = (ordinary.iter())
            .filter(|view| view.source_view_ids.contains(&id))
            .map(|view| view.view_id);
        let materialized = self.views.views_in_order();
        let materialized = (materialized.iter())
            .filter(|view| view.source_view_ids().contains(&id))
            .map(|view| view.view_id());
        let blocked = catalog_views
            .iter()
            .filter(|entry| entry.source_view_ids.contains(&id))
            .map(|entry| entry.view_id);
        let ids: BTreeSet<ViewId> = ordinary.chain(materialized).chain(blocked).collect();
        ids.into_iter().map(RelationId::View).collect()
    }
}
