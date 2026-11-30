/*
 * LD_PRELOAD library of tests/exporter.rs: every program that loads it, the
 * postmaster included, makes itself a child subreaper before main, as a
 * wrapper that sets the flag and then executes postgres would.
 */
#include <sys/prctl.h>

__attribute__((constructor)) static void
become_subreaper(void)
{
	(void) prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0);
}
