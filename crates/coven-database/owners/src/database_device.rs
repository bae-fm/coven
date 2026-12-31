//! Device-reset notices and committed member lists (§19.3, E5).

use super::{DbError, StoreDatabase};
use coven_database_base::{LiveQuery, PendingValue};
use coven_database_domains::{NewOperation, ProviderAccessChange};
use coven_foundation::files::DeviceReset;
use coven_foundation::locks::read_unpoisoned;

impl StoreDatabase {
    /// Commit carried provider cleanup with the replacement notice before
    /// publication. A resumed bootstrap cannot import the same work twice.
    pub async fn record_device_reset<P: PendingValue>(
        &self,
        reset: DeviceReset,
        operations: Vec<NewOperation>,
        provider_access: Vec<ProviderAccessChange>,
    ) -> Result<(), DbError> {
        self.call(move |inner| {
            inner.access.with_writer(|writer, call| {
                writer.transaction(|db| {
                    if coven_database_base::device_reset::read(db)? == Some(reset) {
                        return Ok(());
                    }
                    for operation in &operations {
                        coven_database_domains::sending::operation::insert(db, operation)?;
                    }
                    coven_database_domains::sending::provider_access::adopt::<P>(
                        db,
                        call,
                        &provider_access,
                    )?;
                    coven_database_base::device_reset::record(db, &reset)
                })
            })
        })
        .await
    }

    /// This installation's device id, or `StoreClosed` once closed.
    pub(crate) fn local_device(&self) -> Result<coven_foundation::id_source::DeviceId, DbError> {
        let guard = read_unpoisoned(&self.inner);
        Ok(guard.as_ref().ok_or(DbError::StoreClosed)?.access.device)
    }

    /// The folder of the store's storage, which exists on disk only when this
    /// computer keeps the store (§20.3). The writer lock this
    /// database holds is the folder's too.
    pub fn kept_storage(&self) -> Result<coven_foundation::files::KeptStorage, DbError> {
        let inner = read_unpoisoned(&self.inner);
        Ok(inner.as_ref().ok_or(DbError::StoreClosed)?.access.lock.kept_storage())
    }

    /// Store members and every device they registered, from the committed
    /// sequence prefix (E9). `subscribe_members` runs the same query.
    pub async fn members(&self) -> Result<Vec<coven_database_domains::MemberInfo>, DbError> {
        let device = self.local_device()?;
        self.read_committed(move |db| coven_database_domains::store::members::members(db, device))
            .await
    }

    /// The same members query, live (E4).
    pub fn subscribe_members<E>(&self) -> LiveQuery<Vec<coven_database_domains::MemberInfo>, E>
    where
        E: From<DbError> + coven_foundation::task::CarriesBug + Send + 'static,
    {
        self.subscribe(coven_database_domains::store::members::members_read(
            self.local_device().ok(),
        ))
    }

    /// The circles this installation's member belongs to (E12).
    pub async fn circles(&self) -> Result<Vec<coven_database_domains::Circle>, DbError> {
        let device = self.local_device()?;
        self.read_committed(move |db| coven_database_domains::store::members::circles(db, device))
            .await
    }

    /// The same circle-list query, live (E4).
    pub fn subscribe_circles<E>(&self) -> LiveQuery<Vec<coven_database_domains::Circle>, E>
    where
        E: From<DbError> + coven_foundation::task::CarriesBug + Send + 'static,
    {
        self.subscribe(coven_database_domains::store::members::circles_read(
            self.local_device().ok(),
        ))
    }

    /// A circle's members who remain in the store; none for an absent or
    /// deleted circle (E12).
    pub async fn circle_members(
        &self,
        circle: coven_foundation::id_source::CircleId,
    ) -> Result<Vec<coven_database_domains::CircleMemberInfo>, DbError> {
        let device = self.local_device()?;
        self.read_committed(move |db| {
            coven_database_domains::store::members::circle_members(db, device, circle)
        })
        .await
    }

    /// The same circle-members query, live (E4).
    pub fn subscribe_circle_members<E>(
        &self,
        circle: coven_foundation::id_source::CircleId,
    ) -> LiveQuery<Vec<coven_database_domains::CircleMemberInfo>, E>
    where
        E: From<DbError> + coven_foundation::task::CarriesBug + Send + 'static,
    {
        self.subscribe(coven_database_domains::store::members::circle_members_read(
            self.local_device().ok(),
            circle,
        ))
    }

    /// The latest completed replacement of this installation, or None (E5).
    pub async fn device_reset(&self) -> Result<Option<DeviceReset>, DbError> {
        self.read_committed(coven_database_base::device_reset::read).await
    }

    /// The same pre-built query, observing committed changes (E4).
    pub fn subscribe_device_reset<E>(&self) -> LiveQuery<Option<DeviceReset>, E>
    where
        E: From<DbError> + coven_foundation::task::CarriesBug + Send + 'static,
    {
        self.subscribe(coven_database_base::device_reset::reset_read())
    }
}

#[cfg(test)]
#[path = "database_device_tests.rs"]
pub(crate) mod tests;
