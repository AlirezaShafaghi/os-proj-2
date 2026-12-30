#define _POSIX_C_SOURCE 200809L
#include "lab.h"
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

/* Implement all marked TODO regions. Provided functions and signatures are fixed. */
int queue_init(Queue *q,size_t capacity){
/* STUDENT_BEGIN queue_init */
    /* TODO: implement queue_init. See lab.h and README.md. */
    if (q == NULL || capacity == 0) {
        return -1;
    }
    if (capacity > SIZE_MAX / sizeof(Record)) {
        return -1;
    }
    q->items[0] = calloc(capacity, sizeof(Record));
    q->items[1] = calloc(capacity, sizeof(Record));
    if (!q->items[0] || !q->items[1]) {
        free(q->items[0]);
        free(q->items[1]);
        return -1;
    }
    q->capacity = capacity;
    q->head[0] = q->head[1] = 0;
    q->lane_count[0] = q->lane_count[1] = 0;
    q->count = 0;
    q->peak = 0;
    q->high_streak = 0;
    q->accepted = 0;
    q->closed = 0;
    if(pthread_mutex_init(&q->lock, NULL) != 0) {
        free(q->items[0]);
        free(q->items[1]);
        return -1;
    }
    if(pthread_cond_init(&q->not_empty, NULL) != 0) {
        pthread_mutex_destroy(&q->lock);
        free(q->items[0]);
        free(q->items[1]);
        return -1;
    }
    if(pthread_cond_init(&q->not_full, NULL) != 0) {
        pthread_cond_destroy(&q->not_empty);
        pthread_mutex_destroy(&q->lock);
        free(q->items[0]);
        free(q->items[1]);
        return -1;
    }
    return 0;
/* STUDENT_END queue_init */
}
int queue_push(Queue *q,const Record *r){
/* STUDENT_BEGIN queue_push */
    /* TODO: implement queue_push. See lab.h and README.md. */
    int lane = (strcmp(r->severity, "ERROR") == 0 || strcmp(r->severity, "WARN") == 0) ? 1 : 0;
    pthread_mutex_lock(&q->lock);
    while (q->count >= q->capacity && !q->closed) {
        pthread_cond_wait(&q->not_full, &q->lock);
    }
    if (q->closed) {
        pthread_mutex_unlock(&q->lock);
        return 0;
    }
    size_t tail = (q->head[lane] + q->lane_count[lane]) % q->capacity;
    q->items[lane][tail] = *r;
    q->lane_count[lane]++;
    q->count++;
    q->accepted++;
    if (q->count > q->peak) {
        q->peak = q->count;
    }
    pthread_cond_signal(&q->not_empty);
    pthread_mutex_unlock(&q->lock);
    return 1;
/* STUDENT_END queue_push */
}
int queue_pop(Queue *q,Record *r){
/* STUDENT_BEGIN queue_pop */
    /* TODO: implement queue_pop. See lab.h and README.md. */
    pthread_mutex_lock(&q->lock);
    while (q->count == 0 && !q->closed) {
        pthread_cond_wait(&q->not_empty, &q->lock);
    }
    if(q->closed && q->count == 0) {
        pthread_mutex_unlock(&q->lock);
        return 0;
    }
    int lane;
    if(q->lane_count[1]==0) {
        lane = 0;
        q->high_streak = 0;
    }
    else if(q->lane_count[0]==0) {
        lane = 1;
        q->high_streak = 0;
    }
    else if(q->high_streak < HIGH_BURST) {
        lane = 1;
        q->high_streak++;
    }
    else {
        lane = 0;
        q->high_streak = 0;        
    }
    *r = q->items[lane][q->head[lane]];
    q->head[lane] = (q->head[lane] + 1) % q->capacity;
    q->lane_count[lane]--;
    q->count--;
    pthread_cond_signal(&q->not_full);
    pthread_mutex_unlock(&q->lock);
    return 1;
/* STUDENT_END queue_pop */
}
void queue_close(Queue *q){
/* STUDENT_BEGIN queue_close */
    /* TODO: implement queue_close. See lab.h and README.md. */
    pthread_mutex_lock(&q->lock);
    q->closed = 1;
    pthread_cond_broadcast(&q->not_empty);
    pthread_cond_broadcast(&q->not_full);
    pthread_mutex_unlock(&q->lock);
/* STUDENT_END queue_close */
}
void queue_destroy(Queue *q){
/* STUDENT_BEGIN queue_destroy */
    /* TODO: implement queue_destroy. See lab.h and README.md. */
    free(q->items[0]);
    free(q->items[1]);
    pthread_mutex_destroy(&q->lock);
    pthread_cond_destroy(&q->not_empty);
    pthread_cond_destroy(&q->not_full);
/* STUDENT_END queue_destroy */
}
int engine_init(Engine *e,Clock clock,void *arg){
/* STUDENT_BEGIN engine_init */
    /* TODO: implement engine_init. See lab.h and README.md. */
    if (e == NULL) {
        return -1;
    }
    memset(e, 0, sizeof(*e));
    e->clock = (clock != NULL) ? clock : monotonic_ns;
    e->clock_arg = arg;
    e->audit = NULL;

    for (int i = 0; i < MAX_SERVERS; i++) {
        if (pthread_mutex_init(&e->lock[i], NULL) != 0) {
            for (int j = 0; j < i; j++) {
                pthread_mutex_destroy(&e->lock[j]);
            }
            return -1;
        }
    }
    return 0;
/* STUDENT_END engine_init */
}
/* Caller holds the corresponding server lock. */
static int rule_update(Rule *r, unsigned k, int64_t t) {
/* STUDENT_BEGIN rule_update */
    if (r == NULL || k == 0 || k > 5) {
        return 0;
    }

    const int64_t window_ns = 10LL * NS;
    const int64_t cooldown_ns = 60LL * NS;

    /* Keep only timestamps strictly inside (t - 10s, t]. */
    unsigned kept = 0;
    for (unsigned i = 0; i < r->count && i < 5; i++) {
        int64_t ts = r->recent[i];
        if (ts > t - window_ns && ts <= t) {
            r->recent[kept++] = ts;
        }
    }

    /* Append current timestamp; if over k, drop oldest to retain last k. */
    if (kept < k) {
        r->recent[kept++] = t;
    } else {
        if (k > 1) {
            memmove(r->recent, r->recent + 1, (k - 1) * sizeof(int64_t));
        }
        r->recent[k - 1] = t;
    }
    r->count = kept;

    if (r->count < k) {
        return 0;
    }

    if (!r->has_alert || (t - r->last_alert >= cooldown_ns)) {
        r->has_alert = 1;
        r->last_alert = t;
        r->alerts++;
        return 1;
    }

    r->suppressed++;
    return 0;
/* STUDENT_END rule_update */
}
void engine_process(Engine *e,const Record *r){
/* STUDENT_BEGIN engine_process */
    /* TODO: implement engine_process. See lab.h and README.md. */
    if (e == NULL || r == NULL) {
        return;
    }
    int idx = r ->server - 1;
    if (idx < 0 || idx >= MAX_SERVERS) {
        return;
    }

    int fired_rules[2] = {0, 0};
    int64_t t = 0;
    Audit *audit = NULL;

    pthread_mutex_lock(&e->lock[idx]);
    Clock clk = (e->clock != NULL) ? e->clock : monotonic_ns;
    t = clk(e->clock_arg);
    audit = e->audit;

    Stats *st = &e->server[idx];
    st->total++;

    if (strcmp(r->severity, "ERROR") == 0) {
        st->errors++;
        fired_rules[0] = rule_update(&st->rules[0], 5, t);
    } else if (strcmp(r->severity, "WARN") == 0) {
        st->warns++;
        if (strcmp(r->service, "auth") == 0 && strcmp(r->message, "Login failed") == 0) {
            fired_rules[1] = rule_update(&st->rules[1], 3, t);
        }
    }
    pthread_mutex_unlock(&e->lock[idx]);

    for (int rule_id = 0; rule_id < 2; rule_id++) {
        if (!fired_rules[rule_id]) {
            continue;
        }
        Alert ev = {
            .server = r->server,
            .rule = rule_id,
            .time_ns = t
        };
        if (audit != NULL) {
            (void)audit_send(audit, &ev);
        } else {
            const char *rule_name = (rule_id == 0) ? "ERROR" : "LOGIN";
            printf("ALERT server=%d rule=%s time_ns=%lld\n",
                   ev.server, rule_name, (long long)ev.time_ns);
        }
    }
/* STUDENT_END engine_process */
}
void engine_destroy(Engine *e){
/* STUDENT_BEGIN engine_destroy */
    /* TODO: implement engine_destroy. See lab.h and README.md. */
    if (e == NULL) {
        return;
    }
    for (int i = 0; i < MAX_SERVERS; i++) {
        pthread_mutex_destroy(&e->lock[i]);
    }
/* STUDENT_END engine_destroy */
}

static ssize_t read_full(int fd, void *buf, size_t count) {
    unsigned char *p = (unsigned char *)buf;
    size_t total = 0;
    while (total < count) {
        ssize_t n = read(fd, p + total, count - total);
        if (n < 0) {
            if (errno == EINTR) {
                continue; // Retry on interrupt
            }
            return -1; // Error
        }
        if (n == 0) {
            return (total == 0) ? 0 : -1; // EOF
        }
        total += (ssize_t)n;
    }
    return (ssize_t)total;
}

static int set_cloexec(int fd) {
    int flags = fcntl(fd, F_GETFD);
    if (flags < 0) {
        return -1;
    }
    return fcntl(fd, F_SETFD, flags | FD_CLOEXEC);
}

/* Fixed-size events are small enough for an atomic blocking pipe write.
 * The reader must still tolerate arbitrary short reads and EINTR. */
_Static_assert(sizeof(Alert) <= PIPE_BUF, "Alert must fit in PIPE_BUF");
static int audit_read_loop(int fd) {
/* STUDENT_BEGIN audit_read_loop */
    /* TODO: implement audit_read_loop. See lab.h and README.md. */
    for (;;) {
        Alert ev;
        ssize_t r = read_full(fd, &ev, sizeof(ev));
        if (r == 0) {
            fflush(stdout);
            return 0; // EOF
        }
        if (r < 0) {
            perror("read");
            return -1; // Error
        }
        if (ev.server < 1 || ev.server > MAX_SERVERS || (ev.rule != 0 && ev.rule != 1)) {
            return -1; // Invalid event
        }
        const char *rule_name = (ev.rule == 0) ? "ERROR" : "LOGIN";
        printf("ALERT server=%d rule=%s time_ns=%lld\n",
               ev.server, rule_name, (long long)ev.time_ns);
        fflush(stdout);
    }
/* STUDENT_END audit_read_loop */
}
int audit_start(Audit *a) {
/* STUDENT_BEGIN audit_start */
    /* TODO: implement audit_start. See lab.h and README.md. */
    if (a == NULL) {
        return -1;
    }
    a->fd = -1;
    a->pid = -1;
    atomic_init(&a->failed, 0);

    int pipefd[2];
    if (pipe(pipefd) != 0) {
        return -1;
    }
    if (set_cloexec(pipefd[0]) != 0 || set_cloexec(pipefd[1]) != 0) {
        close(pipefd[0]);
        close(pipefd[1]);
        return -1;
    }
    
    struct sigaction sa_ign;
    memset(&sa_ign, 0, sizeof(sa_ign));
    sa_ign.sa_handler = SIG_IGN;
    sigemptyset(&sa_ign.sa_mask);
    (void)sigaction(SIGPIPE, &sa_ign, NULL);

    pid_t pid = fork();
    if (pid < 0) {
        close(pipefd[0]);
        close(pipefd[1]);
        return -1;
    }

    if (pid == 0) {
        close(pipefd[1]);

        sigset_t block_set;
        sigemptyset(&block_set);
        sigaddset(&block_set, SIGINT);
        sigaddset(&block_set, SIGTERM);
        (void)sigprocmask(SIG_BLOCK, &block_set, NULL);

        int rc = audit_read_loop(pipefd[0]);
        close(pipefd[0]);
        _exit(rc == 0 ? 0 : 1);
    }

    close(pipefd[0]);
    a->fd = pipefd[1];
    a->pid = pid;
    return 0;
/* STUDENT_END audit_start */
}
int audit_send(Audit *a, const Alert *event) {
/* STUDENT_BEGIN audit_send */
    if (a == NULL || a->fd < 0 || event == NULL) {
        if (a != NULL) {
            atomic_store(&a->failed, 1);
        }
        return -1;
    }

    const unsigned char *p = (const unsigned char *)event;
    size_t total = 0;
    while (total < sizeof(*event)) {
        ssize_t w = write(a->fd, p + total, sizeof(*event) - total);
        if (w < 0) {
            if (errno == EINTR) {
                continue;
            }
            atomic_store(&a->failed, 1);
            return -1;
        }
        if (w == 0) {
            atomic_store(&a->failed, 1);
            return -1;
        }
        total += (size_t)w;
    }
    return 0;
/* STUDENT_END audit_send */
}

int audit_finish(Audit *a) {
/* STUDENT_BEGIN audit_finish */
    if (a == NULL) {
        return -1;
    }

    int rc = 0;
    if (a->fd >= 0) {
        if (close(a->fd) != 0) {
            atomic_store(&a->failed, 1);
            rc = -1;
        }
        a->fd = -1;
    }

    if (a->pid > 0) {
        int status = 0;
        pid_t w;
        do {
            w = waitpid(a->pid, &status, 0);
        } while (w < 0 && errno == EINTR);

        if (w < 0 || !WIFEXITED(status) || WEXITSTATUS(status) != 0) {
            rc = -1;
        }
        a->pid = -1;
    }

    if (atomic_load(&a->failed) != 0) {
        rc = -1;
    }
    return rc;
/* STUDENT_END audit_finish */
}
void *worker(void *p){
/* STUDENT_BEGIN worker */
    /* TODO: implement worker. See lab.h and README.md. */
    (void)p; return NULL;
/* STUDENT_END worker */
}
int children_spawn(Children *c,int n,int port,int records,unsigned delay,unsigned seed){
/* STUDENT_BEGIN children_spawn */
    /* TODO: implement children_spawn. See lab.h and README.md. */
    (void)c; (void)n; (void)port; (void)records; (void)delay; (void)seed; return -1;
/* STUDENT_END children_spawn */
}
void children_poll(Children *c){
/* STUDENT_BEGIN children_poll */
    /* TODO: implement children_poll. See lab.h and README.md. */
    (void)c;
/* STUDENT_END children_poll */
}
void children_stop(Children *c){
/* STUDENT_BEGIN children_stop */
    /* TODO: implement children_stop. See lab.h and README.md. */
    (void)c;
/* STUDENT_END children_stop */
}
void children_join(Children *c){
/* STUDENT_BEGIN children_join */
    /* TODO: implement children_join. See lab.h and README.md. */
    (void)c;
/* STUDENT_END children_join */
}
/* Provided callback adapter; queue_push copies the temporary input record. */
static int on_record(void *p,const Record *r){return queue_push(p,r);}
int run_project(int n,int workers,size_t capacity,int records,unsigned delay,unsigned seed,unsigned work_us){
/* STUDENT_BEGIN run_project */
    /* TODO: implement run_project. See lab.h and README.md. */
    (void)n; (void)workers; (void)capacity; (void)records; (void)delay; (void)seed; (void)work_us; (void)on_record;
    fprintf(stderr,"TODO: implement run_project\n"); return 1;
/* STUDENT_END run_project */
}
