/*
 * For powercut.py: keeps, in the directory $POWERCUT_DISK, what a disk would
 * hold if the power were cut now. Loaded into a server, it notes the contents
 * of a file, or the names in a directory, each time the server syncs it.
 */
#include <dirent.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/syslimits.h>
#include <unistd.h>

static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;

/* Copies the first `size` bytes of the file at `path` to the disk. */
static void keep_file(const char *disk, const char *path, ino_t ino, off_t size) {
    char temp[PATH_MAX], name[PATH_MAX], chunk[1 << 16];
    snprintf(temp, sizeof temp, "%s/new", disk);
    snprintf(name, sizeof name, "%s/ino-%llu", disk, (unsigned long long)ino);
    int in = open(path, O_RDONLY);
    int out = open(temp, O_WRONLY | O_CREAT | O_TRUNC, 0600);

    while (in >= 0 && out >= 0 && size > 0) {
        size_t want = size < (off_t)sizeof chunk ? (size_t)size : sizeof chunk;
        ssize_t got = read(in, chunk, want);

        if (got <= 0 || write(out, chunk, (size_t)got) != got) {
            break;
        }
        size -= got;
    }
    close(in);
    close(out);
    rename(temp, name);
}

/* Notes which files the directory at `path` names. */
static void keep_names(const char *disk, const char *path) {
    char temp[PATH_MAX], name[PATH_MAX], entry_path[PATH_MAX];
    snprintf(temp, sizeof temp, "%s/new", disk);
    snprintf(name, sizeof name, "%s/names", disk);
    DIR *dir = opendir(path);
    FILE *out = fopen(temp, "w");
    struct dirent *entry;

    while (dir && out && (entry = readdir(dir))) {
        struct stat info;
        snprintf(entry_path, sizeof entry_path, "%s/%s", path, entry->d_name);

        if (stat(entry_path, &info) == 0 && S_ISREG(info.st_mode)) {
            fprintf(out, "%llu %s\n", (unsigned long long)info.st_ino, entry->d_name);
        }
    }
    if (dir) {
        closedir(dir);
    }
    if (out) {
        fclose(out);
        rename(temp, name);
    }
}

static int synced(int fd, int command) {
    const char *disk = getenv("POWERCUT_DISK");
    struct stat before;
    char path[PATH_MAX];
    /* What is written while it syncs may miss it. */
    int known = disk && fstat(fd, &before) == 0 && fcntl(fd, F_GETPATH, path) == 0;
    int result = command ? fcntl(fd, command) : fsync(fd);

    if (result == 0 && known) {
        pthread_mutex_lock(&lock);

        if (S_ISDIR(before.st_mode)) {
            keep_names(disk, path);
        } else {
            keep_file(disk, path, before.st_ino, before.st_size);
        }
        pthread_mutex_unlock(&lock);
    }
    return result;
}

static int my_fsync(int fd) { return synced(fd, 0); }

static int my_fcntl(int fd, int command, ...) {
    va_list args;
    va_start(args, command);
    void *arg = va_arg(args, void *);
    va_end(args);

    if (command == F_FULLFSYNC || command == F_BARRIERFSYNC) {
        return synced(fd, command);
    }
    return fcntl(fd, command, arg);
}

__attribute__((used, section("__DATA,__interpose"))) static struct {
    const void *with, *replaced;
} interposed[] = {
    {(const void *)my_fsync, (const void *)fsync},
    {(const void *)my_fcntl, (const void *)fcntl},
};
