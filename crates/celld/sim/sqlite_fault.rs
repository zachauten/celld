// Copyright 2026 Deno Land Inc. Apache-2.0 license.

use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, Ordering};

static WRITE_FAULT: AtomicBool = AtomicBool::new(false);

thread_local! {
    static CURRENT_ROLE: RefCell<Option<String>> = const { RefCell::new(None) };
}

pub fn open_database(path: &str) -> rusqlite::Result<rusqlite::Connection> {
    let conn = rusqlite::Connection::open(path)?;
    conn.authorizer(Some(|ctx: AuthContext<'_>| {
        if write_fault_enabled() {
            match ctx.action {
                AuthAction::Insert { .. } | AuthAction::Update { .. } | AuthAction::Delete { .. } => {
                    Authorization::Deny
                }
                _ => Authorization::Allow,
            }
        } else {
            Authorization::Allow
        }
    }));
    conn.commit_hook(Some(|| write_fault_enabled()));
    Ok(conn)
}

pub fn set_write_fault(enabled: bool) {
    WRITE_FAULT.store(enabled, Ordering::SeqCst);
}

pub fn write_fault_enabled() -> bool {
    WRITE_FAULT.load(Ordering::SeqCst)
}

pub fn with_connection_role<R>(role: &str, f: impl FnOnce() -> R) -> R {
    CURRENT_ROLE.with(|r| {
        let prev = r.borrow_mut().replace(role.to_string());
        let res = f();
        *r.borrow_mut() = prev;
        res
    })
}

pub fn current_connection_role() -> Option<String> {
    CURRENT_ROLE.with(|r| r.borrow().clone())
}
