#include "logger.h"

#include <fcntl.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define AUDIT_LOG_PATH "dispatch_audit.log"

int write_audit_log(const char *fmt, ...) {
    int fd = -1;
    int rc = -1;
    struct flock lock;
    char line[512];
    char timebuf[64];
    time_t now;
    struct tm tm_now;
    va_list args;
    int n;

    fd = open(AUDIT_LOG_PATH, O_CREAT | O_WRONLY | O_APPEND, 0644);
    if (fd < 0) {
        return -1;
    }

    memset(&lock, 0, sizeof(lock));
    lock.l_type = F_WRLCK;
    lock.l_whence = SEEK_SET;
    lock.l_start = 0;
    lock.l_len = 0;
    if (fcntl(fd, F_SETLKW, &lock) < 0) {
        close(fd);
        return -1;
    }

    now = time(NULL);
    localtime_r(&now, &tm_now);
    strftime(timebuf, sizeof(timebuf), "%Y-%m-%d %H:%M:%S", &tm_now);

    n = snprintf(line, sizeof(line), "[%s] ", timebuf);
    if (n < 0 || (size_t)n >= sizeof(line)) {
        goto unlock_and_close;
    }

    va_start(args, fmt);
    n += vsnprintf(line + n, sizeof(line) - (size_t)n, fmt, args);
    va_end(args);

    if (n < 0) {
        goto unlock_and_close;
    }

    if ((size_t)n >= sizeof(line) - 1) {
        n = (int)sizeof(line) - 2;
    }
    line[n++] = '\n';

    if (write(fd, line, (size_t)n) == n) {
        rc = 0;
    }

unlock_and_close:
    lock.l_type = F_UNLCK;
    (void)fcntl(fd, F_SETLKW, &lock);
    close(fd);
    return rc;
}
