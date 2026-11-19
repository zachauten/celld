use celld_ltx::{ltx, Db};
use rusqlite::Connection;

#[test]
fn sync_capturing_returns_bytes_and_respects_sync_l0_fsync_flag() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("cell.sqlite");

    // Seed an empty database with WAL via Db first (matching celld startup order).
    let mut db = Db::open(&db_path).unwrap();
    db.sync_l0_fsync = false;

    let app = Connection::open(&db_path).unwrap();
    app.pragma_update(None, "journal_mode", "WAL").unwrap();
    app.pragma_update(None, "synchronous", "NORMAL").unwrap();
    app.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT);")
        .unwrap();

    // First capture should return encoded bytes identical to the staged L0 file,
    // with zero local staging fsync time recorded.
    let (tx1, bytes1) = db.sync_capturing().unwrap().expect("expected initial L0");
    assert_eq!(db.last_sync_timing().fsync_us, 0);
    assert_eq!(db.read_ltx_file(0, tx1, tx1).unwrap(), bytes1);
    let decoded1 = ltx::decode_file(&bytes1).unwrap();
    assert_eq!(decoded1.header.max_txid, tx1);

    // Repeating with no new WAL writes should return None.
    assert!(db.sync_capturing().unwrap().is_none());

    // Subsequent write must advance TXID cleanly without fsync and remain valid.
    app.execute("INSERT INTO t (val) VALUES (?1)", ["hello"])
        .unwrap();
    let (tx2, bytes2) = db.sync_capturing().unwrap().expect("expected second L0");
    assert!(tx2 > tx1);
    assert_eq!(db.last_sync_timing().fsync_us, 0);
    assert_eq!(db.read_ltx_file(0, tx2, tx2).unwrap(), bytes2);
    let decoded2 = ltx::decode_file(&bytes2).unwrap();
    assert_eq!(decoded2.header.min_txid, tx2);
    assert_eq!(decoded2.header.max_txid, tx2);
}
