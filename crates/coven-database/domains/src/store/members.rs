//! Members, devices and circles as the committed prefix has them (E9, E12).
//! Each call and its live subscription run the same query.

use coven_database_base::live_reads::{bound, CovenRead};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_state::DeviceState;
use coven_database_base::DbError;
use coven_format::admin::{MemberPublicKeys, MemberRole};
use coven_foundation::id_source::{CircleId, DeviceId, MemberId};

/// A live member and every device they registered (E9).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberInfo {
    /// The stable member id, independent of its keys (§10).
    pub id: MemberId,
    /// The current public signing and sealing pair.
    pub keys: MemberPublicKeys,
    /// Current store role.
    pub role: MemberRole,
    /// How the member reaches storage: their provider account, or the id of
    /// the S3 key they use, never its secret (§14.3). `None` for the store's
    /// creator before Set up storage records theirs (§10.3).
    pub access: Option<coven_format::MemberAccess>,
    /// Every registered device, including removed and replaced ids.
    pub devices: Vec<DeviceInfo>,
    /// Whether this is the local member.
    pub is_self: bool,
}

/// One of a member's device ids in the committed prefix (E9).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeviceInfo {
    /// The device id.
    pub id: DeviceId,
    /// Its name from its registration.
    pub name: String,
    /// Active, removed, or replaced by a kept registration (§14.1).
    pub state: DeviceState,
    /// Whether this is the local installation, regardless of registration state.
    pub is_self: bool,
    /// Whether this device is on the computer that keeps the store: nobody can
    /// remove it, nor the member it belongs to (§10.1). False for each device
    /// of a store on another provider.
    pub keeps_store: bool,
}

/// A circle the local member belongs to (E12).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Circle {
    /// Circle identity.
    pub id: CircleId,
    /// Current name.
    pub name: String,
}

/// An active store member in a circle (E12).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CircleMemberInfo {
    /// The stable member id, independent of its keys (§10).
    pub member: MemberId,
    /// Whether this is the local member.
    pub is_self: bool,
}

use crate::store::store_state_tables::{circle, member};

/// Every active member with each device they registered, and the member the
/// local device registered under, as one statement: a member without a device
/// has one row whose device columns are NULL.
pub const MEMBERS: &str = "SELECT m.member,m.signing,m.sealing,m.role,m.removed,m.access,m.joined_circle,m.joined_person,m.keys_by,
        d.device,d.name,d.state,d.keeps_store,
        (SELECT x.member FROM _coven_devices x WHERE x.device=?1)
     FROM _coven_members m LEFT JOIN _coven_devices d ON d.member=m.member
     WHERE m.removed=0
     ORDER BY m.member,d.device";

/// The store's members, with each one's devices.
pub fn members(db: &StoreSql, device: DeviceId) -> Result<Vec<MemberInfo>, DbError> {
    coven_database_base::live_reads::once(&members_read(Some(device)), db)
}

/// Every active member with their devices, as `device`, the local device,
/// reads them: none while the store is closed.
pub fn members_read(device: Option<DeviceId>) -> CovenRead<impl Send + 'static, Vec<MemberInfo>> {
    let values = move || bound(&[&device.ok_or(DbError::StoreClosed)?]);
    CovenRead::new(MEMBERS, values, move |r| {
        let (id, member) = crate::store::store_state_tables::stored_member(r)?;
        let listed = match r.get::<_, Option<DeviceId>>(9)? {
            Some(id) => Some(DeviceInfo {
                id,
                is_self: Some(id) == device,
                name: r.get(10)?,
                state: coven_database_base::write_encoding::stored(
                    r,
                    11,
                    sqlive::rusqlite::types::Type::Text,
                )?,
                keeps_store: coven_database_base::write_encoding::stored(
                    r,
                    12,
                    sqlive::rusqlite::types::Type::Integer,
                )?,
            }),
            None => None,
        };
        let me = match r.get_ref(13)? {
            sqlive::rusqlite::types::ValueRef::Null => None,
            _ => Some(crate::store::store_state_tables::member(r, 13)?),
        };
        Ok((id, member, listed, me))
    })
    .then(member_infos)
}

/// The members `rows`, the rows of `MEMBERS`, list.
pub fn member_infos(
    rows: Vec<(MemberId, coven_database_base::StoreMember, Option<DeviceInfo>, Option<MemberId>)>,
) -> Result<Vec<MemberInfo>, DbError> {
    let mut members: Vec<MemberInfo> = Vec::new();
    for (id, coven_database_base::StoreMember { keys, access, role, .. }, listed, me) in rows {
        if members.last().is_none_or(|last| last.id != id) {
            members.push(MemberInfo {
                is_self: me.as_ref() == Some(&id),
                keys,
                id,
                role,
                access,
                devices: Vec::new(),
            });
        }
        if let (Some(device), Some(last)) = (listed, members.last_mut()) {
            last.devices.push(device);
        }
    }
    Ok(members)
}

/// The circles of the member the local device registered under, as one
/// statement: none while the device has no registration. The first arm reads
/// the device's member, so a registration that doesn't decode fails the read
/// whether or not the member has circles.
pub fn circles(db: &StoreSql, device: DeviceId) -> Result<Vec<Circle>, DbError> {
    coven_database_base::live_reads::once(&circles_read(Some(device)), db)
}

/// The circles of the member `device`, the local device, registered under:
/// none while the store is closed.
pub fn circles_read(device: Option<DeviceId>) -> CovenRead<Option<Circle>, Vec<Circle>> {
    CovenRead::new(
        "SELECT x.member,NULL,NULL FROM _coven_devices x WHERE x.device=?1
         UNION ALL
         SELECT NULL,c.circle,c.name FROM _coven_devices x
         JOIN _coven_circle_members m ON m.member=x.member
         JOIN _coven_circles c ON c.circle=m.circle
         WHERE x.device=?1 AND NOT EXISTS(SELECT 1 FROM _coven_circle_deletions d WHERE d.circle=c.circle)",
        move || bound(&[&device.ok_or(DbError::StoreClosed)?]),
        |r| {
            Ok(match r.get_ref(0)? {
                sqlive::rusqlite::types::ValueRef::Null => {
                    Some(Circle { id: circle(r, 1)?, name: r.get(2)? })
                }
                _ => {
                    member(r, 0)?;
                    None
                }
            })
        },
    )
    .then(|rows| {
        let mut circles: Vec<Circle> = rows.into_iter().flatten().collect();
        circles.sort_by_key(|circle| circle.id);
        Ok(circles)
    })
}

/// A circle's members who remain in the store; none for an absent or deleted
/// circle. One statement, whose first arm reads the member the local device
/// registered under, so a registration that doesn't decode fails the read
/// whether or not the circle has members.
pub fn circle_members(
    db: &StoreSql,
    device: DeviceId,
    circle: CircleId,
) -> Result<Vec<CircleMemberInfo>, DbError> {
    coven_database_base::live_reads::once(&circle_members_read(Some(device), circle), db)
}

/// `circle`'s members who remain in the store, as `device`, the local device,
/// reads them: none while the store is closed.
pub fn circle_members_read(
    device: Option<DeviceId>,
    circle: CircleId,
) -> CovenRead<(Option<MemberId>, Option<MemberId>), Vec<CircleMemberInfo>> {
    CovenRead::new(
        "SELECT NULL,x.member FROM _coven_devices x WHERE x.device=?1
         UNION ALL
         SELECT m.member,NULL
         FROM _coven_circle_members m JOIN _coven_members s ON s.member=m.member
         WHERE m.circle=?2 AND s.removed=0
           AND NOT EXISTS(SELECT 1 FROM _coven_circle_deletions d WHERE d.circle=m.circle)",
        move || bound(&[&device.ok_or(DbError::StoreClosed)?, &circle]),
        |r| {
            Ok(match r.get_ref(0)? {
                sqlive::rusqlite::types::ValueRef::Null => (None, Some(member(r, 1)?)),
                _ => (Some(member(r, 0)?), None),
            })
        },
    )
    .then(|rows| {
        let me = rows.iter().find_map(|(_, me)| *me);
        let mut members: Vec<MemberId> =
            rows.into_iter().filter_map(|(member, _)| member).collect();
        members.sort();
        Ok(members
            .into_iter()
            .map(|member| CircleMemberInfo { is_self: me.as_ref() == Some(&member), member })
            .collect())
    })
}
