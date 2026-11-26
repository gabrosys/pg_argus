//! Steps 2 to 4 of a planning round (design section 3.2): the server, the
//! databases and the role, read without SQL and without detoasting.
#![expect(unsafe_code, reason = "catalog scans and settings of PostgreSQL")]

use std::ffi::CStr;

use argus_core::plan::{Connect, Database, Server};
use argus_core::version::PgVersion;
use pgrx::pg_sys;

use crate::guc;
use crate::hooks::launcher as hooks;

#[derive(Debug, Clone, Default)]
pub(crate) struct Catalogs {
    pub(crate) databases: Vec<Database>,
    pub(crate) role: Option<RoleCheck>,
    pub(crate) server: Option<Server>,
    /// The settings that the built-in metrics report (step 2).
    #[cfg_attr(
        not(feature = "test-hooks"),
        expect(dead_code, reason = "the built-in metrics read it, from task T9 on")
    )]
    pub(crate) reported: Vec<(&'static str, String)>,
}

impl Catalogs {
    /// A role that planning refuses (S7).
    pub(crate) fn superuser(&self) -> bool {
        self.role
            .is_some_and(|r| r.superuser || r.superuser_privileges)
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct RoleCheck {
    pub(crate) superuser: bool,
    pub(crate) superuser_privileges: bool,
    #[cfg_attr(
        not(feature = "test-hooks"),
        expect(dead_code, reason = "the self-checks read it, from task T9 on")
    )]
    pub(crate) monitor: bool,
}

/// # Safety
/// In a transaction; `f` receives a tuple that is valid until it returns.
unsafe fn scan(relation: pg_sys::Oid, mut f: impl FnMut(pg_sys::HeapTuple)) {
    // SAFETY: the caller is in a transaction; the relation is a catalog, and
    // the scan is closed before the relation.
    unsafe {
        let rel = pg_sys::table_open(relation, pg_sys::AccessShareLock as pg_sys::LOCKMODE);
        let scan = pg_sys::systable_beginscan(
            rel,
            pg_sys::InvalidOid,
            false,
            std::ptr::null_mut(),
            0,
            std::ptr::null_mut(),
        );
        loop {
            let tuple = pg_sys::systable_getnext(scan);
            if tuple.is_null() {
                break;
            }
            f(tuple);
        }
        pg_sys::systable_endscan(scan);
        pg_sys::table_close(rel, pg_sys::AccessShareLock as pg_sys::LOCKMODE);
    }
}

/// `HeapTupleHasExternal`, read from the header so that no shim is needed.
///
/// # Safety
/// `tuple` is a valid heap tuple.
unsafe fn has_external(tuple: pg_sys::HeapTuple) -> bool {
    // SAFETY: the caller passes a tuple of a scan, whose header is valid.
    unsafe { u32::from((*(*tuple).t_data).t_infomask) & pg_sys::HEAP_HASEXTERNAL != 0 }
}

/// A setting as text, copied at once (`GetConfigOption` returns its buffer).
fn setting(name: &CStr) -> String {
    // SAFETY: missing_ok, so an unknown name gives NULL and no ERROR; the
    // value is copied before anything can change the setting.
    unsafe {
        let value = pg_sys::GetConfigOption(name.as_ptr(), true, false);
        if value.is_null() {
            String::new()
        } else {
            CStr::from_ptr(value).to_string_lossy().into_owned()
        }
    }
}

pub(crate) fn read() -> Catalogs {
    let version = setting(c"server_version_num").parse().unwrap_or(0);
    // SAFETY: a plain read of the shared recovery state.
    let in_recovery = unsafe { pg_sys::RecoveryInProgress() };
    let reported = [
        ("wal_segment_size", c"wal_segment_size"),
        ("track_io_timing", c"track_io_timing"),
        ("track_wal_io_timing", c"track_wal_io_timing"),
        ("track_functions", c"track_functions"),
    ]
    .into_iter()
    .map(|(name, c)| (name, setting(c)))
    .collect();
    let name = guc::text(&guc::ROLE);
    // SAFETY: in the transaction; missing_ok, so a missing role is no ERROR.
    let role = unsafe { pg_sys::get_role_oid(name.as_ptr(), true) };
    let mut databases = Vec::new();
    let mut first = true;
    // SAFETY: in the round's transaction; the tuple is a pg_database row.
    unsafe {
        scan(pg_sys::DatabaseRelationId, |tuple| {
            if std::mem::take(&mut first) {
                hooks::in_scan();
            }
            let form = pg_sys::GETSTRUCT(tuple).cast::<pg_sys::FormData_pg_database>();
            let connectable = (*form).datallowconn && !pg_sys::database_is_invalid_form(form);
            // The check goes through the system cache, which detoasts: a
            // process without a database cannot (design section 3.2 step 3).
            let connect = if role == pg_sys::InvalidOid {
                Connect::Denied
            } else if has_external(tuple) {
                Connect::Unknown
            } else if pg_sys::object_aclcheck(
                pg_sys::DatabaseRelationId,
                (*form).oid,
                role,
                pg_sys::AclMode::from(pg_sys::ACL_CONNECT),
            ) == pg_sys::AclResult::ACLCHECK_OK
            {
                Connect::Granted
            } else {
                Connect::Denied
            };
            databases.push(Database {
                name: CStr::from_ptr((*form).datname.data.as_ptr())
                    .to_bytes()
                    .to_vec(),
                template: (*form).datistemplate,
                connectable,
                connect,
            });
        });
    }
    let server = Some(Server {
        version: PgVersion::from_num(version),
        in_recovery,
    });
    if role == pg_sys::InvalidOid {
        return Catalogs {
            databases,
            role: None,
            server,
            reported,
        };
    }
    let mut superusers = Vec::new();
    // SAFETY: in the transaction; the tuple is a pg_authid row.
    unsafe {
        scan(pg_sys::AuthIdRelationId, |tuple| {
            let form = pg_sys::GETSTRUCT(tuple).cast::<pg_sys::FormData_pg_authid>();
            if (*form).rolsuper {
                superusers.push((*form).oid);
            }
        });
    }
    // SAFETY: in the transaction, with OIDs of roles read above.
    let check = unsafe {
        RoleCheck {
            superuser: pg_sys::superuser_arg(role),
            superuser_privileges: superusers
                .iter()
                .any(|su| *su != role && pg_sys::has_privs_of_role(role, *su)),
            monitor: pg_sys::has_privs_of_role(role, pg_sys::Oid::from(pg_sys::ROLE_PG_MONITOR)),
        }
    };
    Catalogs {
        databases,
        role: Some(check),
        server,
        reported,
    }
}
