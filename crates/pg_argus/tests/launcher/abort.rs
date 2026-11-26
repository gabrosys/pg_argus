//! A SIGTERM that arrives while the abort of a failed round runs.

use super::*;

primary!(sigterm_during_the_abort_of_a_round, sigterm_in_abort);

/// The abort of the failed round sends the launcher SIGTERM from its
/// XACT_EVENT_ABORT callback: the launcher ends at its next interrupt check
/// with exit code 1, runs no further round, and is restarted with the next
/// epoch, without a crash restart of the server.
fn sigterm_in_abort(standby: bool) {
    let cluster = Cluster::new(standby, &[]);
    let server = cluster.target();
    let before = running(server);
    let pid = before.pid("pid");
    // In this order: an abort before the failing round is impossible, so the
    // armed signal waits for it.
    set(server, "term_on_abort", 1);
    set(server, "fail_rounds", 1);
    wait_until("the launcher ends", || !runs_in(pid, &server.data()));
    let after = wait_state(server, "a new launcher", |s| {
        s.n("starts") == before.n("starts") + 1 && s.n("pid") == s.n("block_pid")
    });
    assert_eq!(after.n("epoch"), before.n("epoch") + 1, "{after:?}");
    assert_eq!(after.n("fail_rounds_left"), 0, "{after:?}");
    let log = server.log();
    assert!(
        log.contains(&format!(
            "[{pid}] LOG:  pg_argus test: SIGTERM sent during the abort"
        )),
        "{log}"
    );
    assert!(
        log.contains(&format!(
            "[{pid}] FATAL:  terminating background worker \"{NAME}\" due to administrator command"
        )),
        "{log}"
    );
    assert_eq!(exit_lines(&log, pid), 1, "{log}");
    server.assert_no_crash_restart();
}
