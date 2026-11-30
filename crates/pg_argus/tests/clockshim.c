/*
 * LD_PRELOAD library of tests/collector.rs: gettimeofday() shifted by a
 * number of seconds that the test writes to a file, as a signed 64-bit
 * integer in the byte order of the machine. PostgreSQL's timestamps and
 * timers read gettimeofday(); CLOCK_MONOTONIC is not touched.
 *
 * The file is named by PG_ARGUS_TEST_CLOCK_FILE. Without it, or when it
 * cannot be mapped, the clock is not shifted.
 */
#define _GNU_SOURCE
#include <fcntl.h>
#include <stdint.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

static volatile int64_t *offset;

__attribute__((constructor)) static void
map_offset(void)
{
	const char *path = getenv("PG_ARGUS_TEST_CLOCK_FILE");
	int			fd;
	void	   *p;

	if (path == NULL)
		return;
	fd = open(path, O_RDONLY | O_CLOEXEC);
	if (fd < 0)
		return;
	p = mmap(NULL, sizeof(int64_t), PROT_READ, MAP_SHARED, fd, 0);
	if (p != MAP_FAILED)
		offset = p;
	close(fd);
}

int
gettimeofday(struct timeval *tv, void *tz)
{
	struct timespec ts;

	(void) tz;
	if (clock_gettime(CLOCK_REALTIME, &ts) != 0)
		return -1;
	tv->tv_sec = ts.tv_sec + (offset ? *offset : 0);
	tv->tv_usec = ts.tv_nsec / 1000;
	return 0;
}
