//! SQLite representation of committed membership and audience state.
use coven_crypto::{MemberPublicKeys, SealingKey, SigningKey};
use coven_database_base::sqlite::StoreSql;
use coven_database_base::store_state::*;
use coven_database_base::write_encoding::{audience, counter, damaged, stored};
use coven_database_base::DbError;
use coven_format::admin::SnapshotFileId;
use coven_foundation::id_source::{CircleId, DeviceId, MemberId, StoreId};
use coven_merge::{Audience, Slot};
use sqlive::rusqlite::{params, types::Type, Row};
use std::collections::{BTreeMap, BTreeSet};

/// The slot that `row` holds in `column`.
pub fn slot(row: &Row<'_>, column: usize) -> sqlive::rusqlite::Result<Slot> {
    coven_database_base::write_encoding::slot_counter(row.get(column)?)
}

/// A member id as the membership tables hold it: its canonical text.
pub fn member(row: &Row<'_>, column: usize) -> sqlive::rusqlite::Result<MemberId> {
    stored(row, column, Type::Text)
}

/// The member a device registered under, once its registration has applied.
pub fn device_member(db: &StoreSql, device: DeviceId) -> Result<Option<MemberId>, DbError> {
    Ok(db
        .query("SELECT member FROM _coven_devices WHERE device=?1", [device], |r| member(r, 0))?
        .pop())
}

/// Record that this installation, whose device isn't registered, is
/// `member`'s: what its loads and slots apply is judged by the audiences they
/// read (§18.3). A registered device's member is its registration's.
pub fn record_installation(
    database: &StoreSql,
    device: DeviceId,
    member: MemberId,
) -> Result<(), DbError> {
    if device_member(database, device)?.is_none() {
        database.execute("UPDATE _coven_store SET installation=?1 WHERE singleton=1", [member])?;
    }
    Ok(())
}

/// The member this installation is for: the one `device` is registered to, or
/// until it is registered the one its loads and slots recorded. None before
/// either.
pub fn installation_member(
    database: &StoreSql,
    device: DeviceId,
) -> Result<Option<MemberId>, DbError> {
    if let Some(registered) = device_member(database, device)? {
        return Ok(Some(registered));
    }
    Ok(database
        .query(
            "SELECT installation FROM _coven_store WHERE singleton=1 AND installation IS NOT NULL",
            [],
            |r| member(r, 0),
        )?
        .pop())
}

/// Check a write's rows, its file records among them, against the same
/// committed membership. A deleted circle refuses every write into it, as its
/// deletion, before any question of who is in it (§15.9). This is the
/// deletion check for a local write's rows and file records; a migration
/// write's rows, which never reach it, are checked in `migration_run`.
/// Membership is the device's member's: a device its own removal, or its
/// member's, stopped keeps writing into its member's circles, and never
/// sends those writes. A member's removal leaves its own devices' circles
/// as they were, so it needs no check of its own here (§14.1).
/// The caller must keep its write transaction open until the authorized work commits.
pub fn check_membership(
    database: &StoreSql,
    device: DeviceId,
    audience: &Audience,
) -> Result<(), DbError> {
    if let Audience::Circle(circle) = audience {
        let deleted: bool = database.query_row(
            "SELECT EXISTS(SELECT 1 FROM _coven_circle_deletions WHERE circle=?1)",
            params![circle],
            |row| row.get(0),
        )?;
        if deleted {
            return Err(DbError::DeletedCircle(*circle));
        }
        if !in_circle(database, device, *circle)? {
            return Err(DbError::NotInCircle(*circle));
        }
    }
    Ok(())
}

/// Whether `device`'s member is in `circle`, in the committed membership.
pub fn in_circle(database: &StoreSql, device: DeviceId, circle: CircleId) -> Result<bool, DbError> {
    Ok(database.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM _coven_circle_members cm
            JOIN _coven_circles c ON c.circle=cm.circle
            JOIN _coven_devices d ON d.member=cm.member
            WHERE cm.circle=?1 AND d.device=?2
        )",
        params![circle, device],
        |row| row.get(0),
    )?)
}

/// Whether `member` is an active admin in the counted state.
pub(crate) fn is_admin(db: &StoreSql, member: MemberId) -> Result<bool, DbError> {
    let role = db
        .query("SELECT role FROM _coven_members WHERE member=?1 AND removed=0", [member], |r| {
            stored::<coven_format::admin::MemberRole>(r, 0, Type::Text)
        })?
        .pop();
    Ok(role == Some(coven_format::admin::MemberRole::Admin))
}

/// Set the role of `member` and whether they are removed, as of a slot that a
/// load replays.
pub fn set_role(
    db: &StoreSql,
    member: MemberId,
    role: coven_format::admin::MemberRole,
    removed: bool,
) -> Result<(), DbError> {
    db.execute(
        "UPDATE _coven_members SET role=?2,removed=?3 WHERE member=?1",
        params![member, role, removed],
    )?;
    Ok(())
}

/// A public key pair as the membership tables hold it: the signing key at
/// `signing`, the sealing key in the column after it.
fn member_keys(row: &Row<'_>, signing: usize) -> sqlive::rusqlite::Result<MemberPublicKeys> {
    Ok(MemberPublicKeys {
        signing: SigningKey::from_bytes(stored(row, signing, Type::Blob)?)
            .map_err(|_not_a_key| damaged(signing, Type::Blob))?,
        sealing: SealingKey::from_bytes(stored(row, signing + 1, Type::Blob)?),
    })
}

/// A `_coven_members` row, read as
/// `SELECT member,signing,sealing,role,removed,access,joined_circle,joined_person,keys_by`.
/// A fact that doesn't
/// decode is `DamagedDatabase`.
pub fn stored_member(row: &Row<'_>) -> sqlive::rusqlite::Result<(MemberId, StoreMember)> {
    stored_member_at(row, 0)
}

/// [`stored_member`], whose nine columns start at column `first`.
fn stored_member_at(
    row: &Row<'_>,
    first: usize,
) -> sqlive::rusqlite::Result<(MemberId, StoreMember)> {
    let joined =
        Joined { person: stored(row, first + 7, Type::Text)?, circle: circle(row, first + 6)? };
    Ok((
        member(row, first)?,
        StoreMember {
            keys: member_keys(row, first + 1)?,
            keys_by: row.get(first + 8)?,
            role: stored(row, first + 3, Type::Text)?,
            removed: stored(row, first + 4, Type::Integer)?,
            access: stored::<Option<Vec<u8>>>(row, first + 5, Type::Blob)?
                .map(|bytes| serde_json::from_slice(&bytes))
                .transpose()
                .map_err(|_not_access| damaged(first + 5, Type::Blob))?,
            joined,
        },
    ))
}

/// A circle id as the membership and audience tables hold it: its canonical
/// text.
pub fn circle(row: &Row<'_>, column: usize) -> sqlive::rusqlite::Result<CircleId> {
    stored(row, column, Type::Text)
}

/// Each deleted circle with the slot of its deletion.
pub fn deleted_circles(db: &StoreSql) -> Result<BTreeMap<CircleId, Slot>, DbError> {
    Ok(db
        .query("SELECT circle,slot FROM _coven_circle_deletions", [], |r| {
            Ok((circle(r, 0)?, slot(r, 1)?))
        })?
        .into_iter()
        .collect())
}

/// The store's name.
pub fn name(database: &StoreSql) -> Result<String, DbError> {
    coven_database_base::live_reads::once(&name_read(), database)
}

/// The store's name.
pub fn name_read() -> coven_database_base::live_reads::CovenRead<String, String> {
    let sql = "SELECT name FROM _coven_store WHERE singleton=1";
    coven_database_base::live_reads::CovenRead::new(
        sql,
        coven_database_base::live_reads::unbound,
        |row| row.get(0),
    )
    .then(|mut names| names.pop().ok_or(DbError::DamagedDatabase))
}

/// The current name and the slot that set it; a local creation's name counts
/// as set by slot 1, which will publish it (§13.1).
pub fn named(database: &StoreSql) -> Result<(String, Slot), DbError> {
    database
        .query("SELECT name,named_at FROM _coven_store WHERE singleton=1", [], |row| {
            Ok((row.get(0)?, slot(row, 1)?))
        })?
        .pop()
        .ok_or(DbError::DamagedDatabase)
}

/// Save the name a store has before its applied history creates it, with
/// the slot that set it: a local store's chosen name, which slot 1 will set
/// (§10.3), or the name a join's invite carried, current at the slot the
/// inviting device had applied, for a store a join published before it
/// loaded (§13.2). Once the applied history has created the store, its name
/// is the one the slots set. `joined` marks a store a join published: its
/// device is registered only by the admission its first load applies, and
/// until then it refuses synced writes (`awaiting_registration`).
pub fn name_before_creation(
    database: &StoreSql,
    store: StoreId,
    name: &str,
    named_at: Slot,
    joined: bool,
) -> Result<(), DbError> {
    database.execute(
        "INSERT INTO _coven_store(singleton,store,name,named_at,created,joined) VALUES(1,?1,?2,?3,0,?4) ON CONFLICT(singleton) DO UPDATE SET name=excluded.name,named_at=excluded.named_at,joined=excluded.joined WHERE created=0",
        params![store, name, named_at.get().to_be_bytes().as_slice(), joined],
    )?;
    Ok(())
}

/// Whether this store was published by a join and the state it has applied
/// does not yet register `device`. A synced write made now would record the
/// slot it had applied, below the registration, and every other device would
/// refuse it for lack of a device to author it (§7.1, §13.4).
pub fn awaiting_registration(database: &StoreSql, device: DeviceId) -> Result<bool, DbError> {
    Ok(database.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_store WHERE singleton=1 AND joined=1)
            AND NOT EXISTS(SELECT 1 FROM _coven_devices WHERE device=?1)",
        [device],
        |r| r.get(0),
    )?)
}

/// Whether the applied history has created the store.
pub fn created(database: &StoreSql) -> Result<bool, DbError> {
    Ok(database.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_store WHERE singleton=1 AND created=1)",
        [],
        |r| r.get(0),
    )?)
}

/// Every fact of the applied state, one row each, as one statement: the
/// first column names the part a row belongs to, and the others hold the part's
/// columns in the order the part's reader decodes them.
const STATE: &str = "SELECT 'store',store,name,named_at,NULL,NULL,NULL,NULL,NULL,NULL
     FROM _coven_store WHERE singleton=1 AND created=1
   UNION ALL
     SELECT 'member',member,signing,sealing,role,removed,access,joined_circle,joined_person,keys_by
     FROM _coven_members
   UNION ALL
     SELECT 'bound_key',signing,sealing,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_bound_keys
   UNION ALL
     SELECT 'device',device,member,name,state,keeps_store,NULL,NULL,NULL,NULL FROM _coven_devices
   UNION ALL
     SELECT 'circle',circle,name,base,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circles
   UNION ALL
     SELECT 'circle_member',circle,member,NULL,NULL,NULL,NULL,NULL,NULL,NULL
     FROM _coven_circle_members
   UNION ALL
     SELECT 'circle_deletion',circle,slot,NULL,NULL,NULL,NULL,NULL,NULL,NULL
     FROM _coven_circle_deletions
   UNION ALL
     SELECT 'boundary',kind,version,audience,snapshot_device,snapshot_number,slot,included,applied,NULL
     FROM _coven_boundaries";

/// A boundary this device keeps.
pub struct RetainedBoundary {
    /// The boundary itself.
    pub boundary: Boundary,
    /// The last slot it includes, if any.
    pub included: Option<u64>,
    /// Whether it has been applied.
    pub applied: bool,
}

/// A `_coven_boundaries` row, read as
/// `SELECT kind,version,audience,snapshot_device,snapshot_number,slot,included,applied`
/// from column `first`.
pub fn retained_boundary(
    row: &sqlive::rusqlite::Row<'_>,
    first: usize,
) -> sqlive::rusqlite::Result<RetainedBoundary> {
    let snapshot = SnapshotFileId {
        audience: audience(row, first + 2)?,
        device: row.get::<_, DeviceId>(first + 3)?,
        number: counter(row.get(first + 4)?)?,
    };
    let entry = crate::store::store_state_tables::slot(row, first + 5)?;
    let boundary =
        match (row.get::<_, String>(first)?.as_str(), row.get::<_, Option<u32>>(first + 1)?) {
            ("schema", Some(number)) => {
                Boundary::SchemaChange(StoreVersion { number, snapshot, entry })
            }
            ("reset", None) => Boundary::Reset { entry, snapshot },
            _ => return Err(damaged(first, sqlive::rusqlite::types::Type::Text)),
        };
    let included = row.get::<_, Option<Vec<u8>>>(first + 6)?.map(counter).transpose()?;
    Ok(RetainedBoundary { boundary, included, applied: row.get(first + 7)? })
}

/// One row of [`STATE`], decoded.
enum Fact {
    Store(StoreIdentity),
    Member(MemberId, StoreMember),
    BoundKey(MemberPublicKeys),
    /// A device, and whether it keeps the store.
    Device(DeviceId, StoreDevice, bool),
    Circle(CircleId, StoreCircle),
    CircleMember(CircleId, MemberId),
    CircleDeletion(CircleId, Slot),
    Boundary(RetainedBoundary),
}

fn fact(row: &Row<'_>) -> sqlive::rusqlite::Result<Fact> {
    Ok(match row.get::<_, String>(0)?.as_str() {
        "store" => Fact::Store(StoreIdentity {
            id: row.get(1)?,
            name: row.get(2)?,
            named_at: slot(row, 3)?,
        }),
        "member" => {
            let (id, member) = stored_member_at(row, 1)?;
            Fact::Member(id, member)
        }
        "bound_key" => Fact::BoundKey(member_keys(row, 1)?),
        "device" => Fact::Device(
            row.get(1)?,
            StoreDevice {
                member: member(row, 2)?,
                name: row.get(3)?,
                state: stored(row, 4, Type::Text)?,
            },
            stored(row, 5, Type::Integer)?,
        ),
        "circle" => Fact::Circle(
            circle(row, 1)?,
            StoreCircle { name: row.get(2)?, members: BTreeSet::new(), base: row.get(3)? },
        ),
        "circle_member" => Fact::CircleMember(circle(row, 1)?, member(row, 2)?),
        "circle_deletion" => Fact::CircleDeletion(circle(row, 1)?, slot(row, 2)?),
        "boundary" => Fact::Boundary(retained_boundary(row, 1)?),
        _ => return Err(damaged(0, Type::Text)),
    })
}

/// The applied state, from one statement over the membership and audience
/// tables and the retained boundaries.
pub fn read(database: &StoreSql) -> Result<StoreState, DbError> {
    coven_database_base::live_reads::once(&state_read(), database)
}

/// The applied state, from one statement over the membership and audience
/// tables and the retained boundaries.
pub fn state_read() -> coven_database_base::live_reads::CovenRead<impl Send + 'static, StoreState> {
    coven_database_base::live_reads::CovenRead::new(
        STATE,
        coven_database_base::live_reads::unbound,
        fact,
    )
    .then(state_of)
}

/// The applied state `facts`, the rows of `STATE`, give.
fn state_of(facts: Vec<Fact>) -> Result<StoreState, DbError> {
    let mut state = StoreState::default();
    let mut circle_members = Vec::new();
    let mut boundaries = Vec::new();
    for fact in facts {
        match fact {
            Fact::Store(store) => state.store = Some(store),
            Fact::Member(id, member) => {
                state.members.insert(id, member);
            }
            Fact::BoundKey(keys) => {
                state.bound_keys.insert(keys);
            }
            Fact::Device(id, device, keeps_store) => {
                state.devices.insert(id, device);
                if keeps_store {
                    state.keeper = Some(id);
                }
            }
            Fact::Circle(id, circle) => {
                state.circles.insert(id, circle);
            }
            Fact::CircleMember(circle, member) => circle_members.push((circle, member)),
            Fact::CircleDeletion(circle, slot) => {
                state.circle_deletions.insert(circle, slot);
            }
            Fact::Boundary(boundary) => boundaries.push(boundary),
        }
    }
    for (circle, member) in circle_members {
        state.circles.get_mut(&circle).ok_or(DbError::DamagedDatabase)?.members.insert(member);
    }
    // Later boundaries of an audience replace earlier ones.
    boundaries.sort_by_key(|row| row.boundary.entry());
    for row in boundaries {
        row.boundary.apply(&mut state);
    }
    Ok(state)
}
/// The statement that stores one member, with the values [`member_values`] binds.
pub const INSERT_MEMBER: &str =
    "INSERT INTO _coven_members(member,signing,sealing,role,removed,access,joined_circle,joined_person,keys_by)
     VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)";

/// `member`'s values for [`INSERT_MEMBER`], in the order its placeholders take them.
pub fn member_values<'a>(
    id: &'a MemberId,
    member: &'a StoreMember,
) -> impl sqlive::rusqlite::Params + 'a {
    (
        id,
        member.keys.signing.as_bytes().as_slice(),
        member.keys.sealing.as_bytes().as_slice(),
        member.role,
        member.removed,
        member
            .access
            .as_ref()
            .map(|access| serde_json::to_vec(access).expect("member access encoding")),
        member.joined.circle,
        member.joined.person.as_deref(),
        member.keys_by,
    )
}

/// Whether this device's joining write is owed from its registration
/// (§13.2).
pub fn joining_owed(database: &StoreSql) -> Result<bool, DbError> {
    Ok(database.query_row(
        "SELECT EXISTS(SELECT 1 FROM _coven_store WHERE singleton=1 AND joining_owed=1)",
        [],
        |r| r.get(0),
    )?)
}

/// Record whether this device's joining write is owed.
pub fn set_joining_owed(database: &StoreSql, owed: bool) -> Result<(), DbError> {
    database.execute("UPDATE _coven_store SET joining_owed=?1 WHERE singleton=1", [owed])?;
    Ok(())
}

/// Replace the store's state with `state`.
pub fn replace(database: &StoreSql, state: &StoreState) -> Result<(), DbError> {
    if let Some(store) = &state.store {
        database.execute("INSERT INTO _coven_store(singleton,store,name,named_at,created,joined) VALUES(1,?1,?2,?3,1,0) ON CONFLICT(singleton) DO UPDATE SET store=excluded.store,name=excluded.name,named_at=excluded.named_at,created=1",params![store.id,store.name,store.named_at.get().to_be_bytes().as_slice()])?;
    }
    for table in [
        "_coven_circle_deletions",
        "_coven_circle_members",
        "_coven_devices",
        "_coven_bound_keys",
        "_coven_circles",
        "_coven_members",
    ] {
        database.execute(&format!("DELETE FROM {table}"), [])?;
    }
    for (id, member) in &state.members {
        database.execute(INSERT_MEMBER, member_values(id, member))?;
    }
    for keys in &state.bound_keys {
        database.execute(
            "INSERT INTO _coven_bound_keys(signing,sealing) VALUES(?1,?2)",
            params![keys.signing.as_bytes().as_slice(), keys.sealing.as_bytes().as_slice()],
        )?;
    }
    for (id, device) in &state.devices {
        coven_database_base::sequence::note_device(database, *id)?;
        database.execute(
            "INSERT INTO _coven_devices(device,member,name,state,keeps_store)
             VALUES(?1,?2,?3,?4,?5)",
            params![id, device.member, device.name, device.state, state.keeper == Some(*id)],
        )?;
    }
    for (id, circle) in &state.circles {
        database.execute(
            "INSERT INTO _coven_circles(circle,name,base) VALUES(?1,?2,?3)",
            params![id, circle.name, circle.base],
        )?;
        for member in &circle.members {
            database.execute(
                "INSERT INTO _coven_circle_members(circle,member) VALUES(?1,?2)",
                (id, member),
            )?;
        }
    }
    for (circle, entry) in &state.circle_deletions {
        database.execute(
            "INSERT INTO _coven_circle_deletions(circle,slot) VALUES(?1,?2)",
            (circle, entry.get().to_be_bytes().as_slice()),
        )?;
    }
    Ok(())
}

/// Fill the membership and audience tables, thousands of rows each,
/// from the rows of the plan audit's `fixture` table, inside its transaction
/// (the store's plan audit).
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_for_plans(db: &sqlive::rusqlite::Connection) {
    db.execute_batch(
        "INSERT INTO _coven_store VALUES(1,zeroblob(16),'fixture',x'0000000000000001',1,0,NULL,0);
         INSERT INTO _coven_bound_keys SELECT key,key FROM fixture;
         INSERT INTO _coven_devices SELECT n,member,'device ' || i,CASE i%3 WHEN 0 THEN 'active' WHEN 1 THEN 'removed' ELSE 'replaced' END,i=1 FROM fixture;
         INSERT INTO _coven_circles SELECT 'circle_' || i,'circle ' || i,i%3 FROM fixture;
         INSERT INTO _coven_circle_members SELECT 'circle_' || i,member FROM fixture;
         INSERT INTO _coven_circle_deletions SELECT 'circle_' || i,n FROM fixture;",
    )
    .unwrap();
    fill_members(db);
}

/// Store one member for each row of the plan audit's `fixture` table, through
/// the write that stores members, so a change to what a member holds reaches
/// the fixture as a compile error.
#[cfg(any(test, feature = "test-utils"))]
pub fn fill_members(db: &sqlive::rusqlite::Connection) {
    let ids: Vec<String> = db
        .prepare("SELECT member FROM fixture ORDER BY i")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<sqlive::rusqlite::Result<_>>()
        .unwrap();
    let mut insert = db.prepare(crate::store::store_state_tables::INSERT_MEMBER).unwrap();
    for (index, id) in ids.iter().enumerate() {
        let member = coven_database_base::StoreMember {
            keys: coven_format::test_utils::keys_from_seed(1).public_keys(),
            keys_by: coven_foundation::id_source::DeviceId(1),
            access: None,
            role: coven_format::admin::MemberRole::Member,
            removed: index % 2 == 0,
            joined: coven_database_base::store_state::Joined {
                person: None,
                circle: coven_foundation::id_source::CircleId(
                    format!("{:032x}", index + 1).parse().unwrap(),
                ),
            },
        };
        let id: coven_foundation::id_source::MemberId = id.parse().unwrap();
        insert.execute(crate::store::store_state_tables::member_values(&id, &member)).unwrap();
    }
}

/// Each way damaged storage can break a stored member fact, or the member a
/// device registered under, past the tables' constraints.
#[cfg(any(test, feature = "test-utils"))]
pub const MEMBER_DAMAGE: [&str; 6] = [
    "UPDATE _coven_members SET role='owner'",
    "UPDATE _coven_members SET signing=x'00'",
    "UPDATE _coven_members SET sealing=x'00'",
    "UPDATE _coven_members SET access=x'00'",
    "UPDATE _coven_devices SET state='lost'",
    "UPDATE _coven_devices SET member='00'",
];

/// Each way damaged storage can break a stored circle or slot past the
/// tables' constraints: a circle stored as the store, an audience no
/// spelling names, and a slot counter that isn't eight bytes.
#[cfg(any(test, feature = "test-utils"))]
pub const CIRCLE_DAMAGE: [&str; 3] = [
    "UPDATE _coven_circles SET circle='store' WHERE name='Old'",
    "UPDATE _coven_circle_members SET circle='Gifts'",
    "UPDATE _coven_circle_deletions SET slot=x'01'",
];

/// Damage the membership tables with one of [`MEMBER_DAMAGE`], as broken
/// storage would, for tests of what reading members does.
#[cfg(any(test, feature = "test-utils"))]
pub fn damage(db: &StoreSql, damage: &str) {
    db.batch(&format!(
        "PRAGMA foreign_keys=OFF; PRAGMA ignore_check_constraints=ON; {damage};
         PRAGMA ignore_check_constraints=OFF; PRAGMA foreign_keys=ON;"
    ))
    .unwrap()
}

/// The full scans the membership and audience tables' statements'
/// plans may contain, each with its reason, as the plan audit asks
/// (the store's plan audit): `template` is the statement as
/// written, `sql` as run.
#[cfg(any(test, feature = "test-utils"))]
pub fn scan_reason(file: &str, template: &str, sql: &str, relation: &str) -> Option<&'static str> {
    match (file, template, relation) {
("store_state_tables.rs", "SELECT 'store',store,name,named_at,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_store WHERE singleton=1 AND created=1 UNION ALL SELECT 'member',member,signing,sealing,role,removed,access,joined_circle,joined_person,keys_by FROM _coven_members UNION ALL SELECT 'bound_key',signing,sealing,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_bound_keys UNION ALL SELECT 'device',device,member,name,state,keeps_store,NULL,NULL,NULL,NULL FROM _coven_devices UNION ALL SELECT 'circle',circle,name,base,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circles UNION ALL SELECT 'circle_member',circle,member,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circle_members UNION ALL SELECT 'circle_deletion',circle,slot,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circle_deletions UNION ALL SELECT 'boundary',kind,version,audience,snapshot_device,snapshot_number,slot,included,applied,NULL FROM _coven_boundaries", "_coven_members") =>
    Some("store_state() returns the complete member map"),
("store_state_tables.rs", "SELECT 'store',store,name,named_at,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_store WHERE singleton=1 AND created=1 UNION ALL SELECT 'member',member,signing,sealing,role,removed,access,joined_circle,joined_person,keys_by FROM _coven_members UNION ALL SELECT 'bound_key',signing,sealing,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_bound_keys UNION ALL SELECT 'device',device,member,name,state,keeps_store,NULL,NULL,NULL,NULL FROM _coven_devices UNION ALL SELECT 'circle',circle,name,base,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circles UNION ALL SELECT 'circle_member',circle,member,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circle_members UNION ALL SELECT 'circle_deletion',circle,slot,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circle_deletions UNION ALL SELECT 'boundary',kind,version,audience,snapshot_device,snapshot_number,slot,included,applied,NULL FROM _coven_boundaries", "_coven_bound_keys") =>
    Some("store_state() returns every registered key pair"),
("store_state_tables.rs", "SELECT 'store',store,name,named_at,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_store WHERE singleton=1 AND created=1 UNION ALL SELECT 'member',member,signing,sealing,role,removed,access,joined_circle,joined_person,keys_by FROM _coven_members UNION ALL SELECT 'bound_key',signing,sealing,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_bound_keys UNION ALL SELECT 'device',device,member,name,state,keeps_store,NULL,NULL,NULL,NULL FROM _coven_devices UNION ALL SELECT 'circle',circle,name,base,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circles UNION ALL SELECT 'circle_member',circle,member,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circle_members UNION ALL SELECT 'circle_deletion',circle,slot,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circle_deletions UNION ALL SELECT 'boundary',kind,version,audience,snapshot_device,snapshot_number,slot,included,applied,NULL FROM _coven_boundaries", "_coven_devices") =>
    Some("store_state() returns the complete device map"),
("store_state_tables.rs", "SELECT 'store',store,name,named_at,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_store WHERE singleton=1 AND created=1 UNION ALL SELECT 'member',member,signing,sealing,role,removed,access,joined_circle,joined_person,keys_by FROM _coven_members UNION ALL SELECT 'bound_key',signing,sealing,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_bound_keys UNION ALL SELECT 'device',device,member,name,state,keeps_store,NULL,NULL,NULL,NULL FROM _coven_devices UNION ALL SELECT 'circle',circle,name,base,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circles UNION ALL SELECT 'circle_member',circle,member,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circle_members UNION ALL SELECT 'circle_deletion',circle,slot,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circle_deletions UNION ALL SELECT 'boundary',kind,version,audience,snapshot_device,snapshot_number,slot,included,applied,NULL FROM _coven_boundaries", "_coven_circles") =>
    Some("store_state() returns the complete circle map"),
("store_state_tables.rs", "SELECT 'store',store,name,named_at,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_store WHERE singleton=1 AND created=1 UNION ALL SELECT 'member',member,signing,sealing,role,removed,access,joined_circle,joined_person,keys_by FROM _coven_members UNION ALL SELECT 'bound_key',signing,sealing,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_bound_keys UNION ALL SELECT 'device',device,member,name,state,keeps_store,NULL,NULL,NULL,NULL FROM _coven_devices UNION ALL SELECT 'circle',circle,name,base,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circles UNION ALL SELECT 'circle_member',circle,member,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circle_members UNION ALL SELECT 'circle_deletion',circle,slot,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circle_deletions UNION ALL SELECT 'boundary',kind,version,audience,snapshot_device,snapshot_number,slot,included,applied,NULL FROM _coven_boundaries", "_coven_circle_members") =>
    Some("store_state() returns every circle membership"),
("store_state_tables.rs", "SELECT 'store',store,name,named_at,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_store WHERE singleton=1 AND created=1 UNION ALL SELECT 'member',member,signing,sealing,role,removed,access,joined_circle,joined_person,keys_by FROM _coven_members UNION ALL SELECT 'bound_key',signing,sealing,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_bound_keys UNION ALL SELECT 'device',device,member,name,state,keeps_store,NULL,NULL,NULL,NULL FROM _coven_devices UNION ALL SELECT 'circle',circle,name,base,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circles UNION ALL SELECT 'circle_member',circle,member,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circle_members UNION ALL SELECT 'circle_deletion',circle,slot,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circle_deletions UNION ALL SELECT 'boundary',kind,version,audience,snapshot_device,snapshot_number,slot,included,applied,NULL FROM _coven_boundaries", "_coven_circle_deletions") =>
    Some("store_state() returns every circle deletion and its cause"),
("store_state_tables.rs", "SELECT 'store',store,name,named_at,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_store WHERE singleton=1 AND created=1 UNION ALL SELECT 'member',member,signing,sealing,role,removed,access,joined_circle,joined_person,keys_by FROM _coven_members UNION ALL SELECT 'bound_key',signing,sealing,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_bound_keys UNION ALL SELECT 'device',device,member,name,state,keeps_store,NULL,NULL,NULL,NULL FROM _coven_devices UNION ALL SELECT 'circle',circle,name,base,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circles UNION ALL SELECT 'circle_member',circle,member,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circle_members UNION ALL SELECT 'circle_deletion',circle,slot,NULL,NULL,NULL,NULL,NULL,NULL,NULL FROM _coven_circle_deletions UNION ALL SELECT 'boundary',kind,version,audience,snapshot_device,snapshot_number,slot,included,applied,NULL FROM _coven_boundaries", "_coven_boundaries") =>
    Some("store_state() returns every retained boundary"),
("store_state_tables.rs", "SELECT circle,slot FROM _coven_circle_deletions", "_coven_circle_deletions") =>
    Some("the list of every deleted circle with its deciding slot"),
("store_state_tables.rs", "DELETE FROM {table}", table)
    if sql == format!("DELETE FROM {table}") =>
    Some("applying a slot replaces the entire derived table; foreign-key lookups must be indexed"),
_ => None,
    }
}

#[cfg(test)]
#[path = "store_state_tables_tests.rs"]
mod tests;
