//! S2 from `strace -f -e trace=clone,clone3 -o FILE` of the server (design
//! section 13.2): no clone call has `CLONE_THREAD`. A call counts whatever
//! it returned, so a `clone3` that seccomp refuses with `ENOSYS` counts too.
//! With `-f` every line starts with the PID; a call that another process
//! interrupts is split, and its flags are in the first part.

/// What one trace holds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Trace {
    /// `clone` and `clone3` calls: at least one shows that the trace worked.
    pub clones: u64,
    /// The calls with `CLONE_THREAD`.
    pub threads: Vec<String>,
}

impl Trace {
    /// Adds the lines of `text`.
    pub fn add(&mut self, text: &str) {
        for line in text.lines() {
            let call = line
                .trim_start_matches(|c: char| c.is_ascii_digit())
                .trim_start();
            if call.starts_with("clone(") || call.starts_with("clone3(") {
                self.clones = self.clones.saturating_add(1);
                if call.contains("CLONE_THREAD") {
                    self.threads.push(line.to_owned());
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A trace of a Python thread and a fork, from strace 6.8 in the dev
    /// image.
    const THREAD: &str = "\
11    clone3({flags=CLONE_VM|CLONE_FS|CLONE_FILES|CLONE_SIGHAND|CLONE_THREAD|CLONE_SYSVSEM|CLONE_SETTLS|CLONE_PARENT_SETTID|CLONE_CHILD_CLEARTID, child_tid=0x7f3094d34990, parent_tid=0x7f3094d34990, exit_signal=0, stack=0x7f3094534000, stack_size=0x7fff80, tls=0x7f3094d346c0}, 88) = -1 ENOSYS (Function not implemented)
11    clone(child_stack=0x7f3094d33f70, flags=CLONE_VM|CLONE_FS|CLONE_FILES|CLONE_SIGHAND|CLONE_THREAD|CLONE_SYSVSEM|CLONE_SETTLS|CLONE_PARENT_SETTID|CLONE_CHILD_CLEARTID, parent_tid=[12], tls=0x7f3094d346c0, child_tidptr=0x7f3094d34990) = 12
11    clone(child_stack=NULL, flags=CLONE_CHILD_CLEARTID|CLONE_CHILD_SETTID|SIGCHLD, child_tidptr=0x7f3094ffc350) = 13
12    +++ exited with 0 +++
13    +++ exited with 0 +++
11    --- SIGCHLD {si_signo=SIGCHLD, si_code=CLD_EXITED, si_pid=13, si_uid=502, si_status=0, si_utime=0, si_stime=0} ---
";

    #[test]
    fn s2_strace_parse() {
        let mut trace = Trace::default();
        trace.add(THREAD);
        assert_eq!(trace.clones, 3);
        assert_eq!(trace.threads.len(), 2);
        assert!(
            trace
                .threads
                .iter()
                .all(|line| line.contains("CLONE_THREAD"))
        );

        // Forks only, one of them split by another process's line.
        let mut forks = Trace::default();
        forks.add(
            "14    clone(child_stack=NULL, flags=CLONE_CHILD_CLEARTID|CLONE_CHILD_SETTID|SIGCHLD <unfinished ...>\n\
             15    +++ exited with 0 +++\n\
             14    <... clone resumed>, child_tidptr=0x7103adf9ba10) = 16\n",
        );
        assert_eq!(forks.clones, 1);
        assert!(forks.threads.is_empty());
        let mut empty = Trace::default();
        empty.add("");
        assert_eq!(empty, Trace::default());
    }
}
