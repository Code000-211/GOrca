#include "../oracle_shim.h"

#include <lean/lean.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>

extern void lean_initialize_runtime_module(void);
extern lean_object* initialize_OracleExport(uint8_t builtin, lean_object* w);

extern lean_object* orca_lean_version(uint8_t);

extern lean_object* orca_lean_persistence_init(uint8_t);
extern lean_object* orca_lean_persistence_step(lean_object*, lean_object*);
extern uint8_t orca_lean_persistence_is_sqlite_wal_reset_unsafe(uint64_t, uint64_t, uint64_t);
extern lean_object* orca_lean_persistence_wal_checkpoint_safe(uint8_t, lean_object*);

extern lean_object* orca_lean_instancelock_init(uint8_t);
extern lean_object* orca_lean_instancelock_step(lean_object*, lean_object*);

extern lean_object* orca_lean_worktree_init(uint8_t);
extern lean_object* orca_lean_worktree_step(lean_object*, lean_object*);

extern lean_object* orca_lean_gitcache_init(uint8_t);
extern lean_object* orca_lean_gitcache_step(lean_object*, lean_object*);
extern uint8_t orca_lean_gitcache_can_mark_fresh(uint64_t, uint64_t);

extern lean_object* orca_lean_pty_init(uint8_t);
extern lean_object* orca_lean_pty_step(lean_object*, lean_object*);

extern lean_object* orca_lean_browser_init(uint8_t);
extern lean_object* orca_lean_browser_step(lean_object*, lean_object*);

extern lean_object* orca_lean_orchestration_init(uint8_t);
extern lean_object* orca_lean_orchestration_step(lean_object*, lean_object*);
extern lean_object* orca_lean_orchestration_eval_dag_convergence(
    uint64_t, uint64_t, uint64_t, uint64_t, uint64_t, uint64_t);

extern lean_object* orca_lean_approvals_init(uint8_t);
extern lean_object* orca_lean_approvals_step(lean_object*, lean_object*);

extern lean_object* orca_lean_oauth_init(uint8_t);
extern lean_object* orca_lean_oauth_step(lean_object*, lean_object*);

extern lean_object* orca_lean_relay_init(uint8_t);
extern lean_object* orca_lean_relay_step(lean_object*, lean_object*);

extern lean_object* orca_lean_window_init(uint8_t);
extern lean_object* orca_lean_window_step(lean_object*, lean_object*);

extern lean_object* orca_lean_plugins_init(uint8_t);
extern lean_object* orca_lean_plugins_step(lean_object*, lean_object*);

extern lean_object* orca_lean_places_init(uint8_t);
extern lean_object* orca_lean_places_step(lean_object*, lean_object*);

static pthread_once_t g_init_once = PTHREAD_ONCE_INIT;
static int g_init_rc = -1;

static void do_lean_init(void) {
    lean_initialize_runtime_module();
    lean_set_panic_messages(false);
    lean_object* res = initialize_OracleExport(1 /* builtin */, lean_io_mk_world());
    lean_set_panic_messages(true);
    lean_io_mark_end_initialization();
    if (lean_io_result_is_ok(res)) {
        lean_dec_ref(res);
        g_init_rc = 0;
    } else {
        lean_io_result_show_error(res);
        lean_dec_ref(res);
        g_init_rc = -1;
    }
}

static char* copy_and_dec_lean_string(lean_object* s) {
    if (s == NULL) {
        return NULL;
    }
    const char* cstr = lean_string_cstr(s);
    size_t n = lean_string_size(s);
    char* out = (char*)malloc(n);
    if (out != NULL) {
        memcpy(out, cstr, n);
    }
    lean_dec_ref(s);
    return out;
}

int orca_oracle_init(void) {
    pthread_once(&g_init_once, do_lean_init);
    return g_init_rc;
}

void orca_oracle_free(char* s) {
    free(s);
}

char* orca_oracle_version(void) {
    return copy_and_dec_lean_string(orca_lean_version(0));
}

#define DEFINE_MOD_WRAPPERS(mod)                                                \
    char* orca_oracle_##mod##_init(void) {                                      \
        return copy_and_dec_lean_string(orca_lean_##mod##_init(0));             \
    }                                                                           \
    char* orca_oracle_##mod##_step(const char* state, const char* action) {     \
        if (state == NULL || action == NULL) {                                  \
            return NULL;                                                        \
        }                                                                       \
        lean_object* ls = lean_mk_string(state);                                \
        lean_object* la = lean_mk_string(action);                               \
        return copy_and_dec_lean_string(orca_lean_##mod##_step(ls, la));        \
    }

DEFINE_MOD_WRAPPERS(persistence)
DEFINE_MOD_WRAPPERS(instancelock)
DEFINE_MOD_WRAPPERS(worktree)
DEFINE_MOD_WRAPPERS(gitcache)
DEFINE_MOD_WRAPPERS(pty)
DEFINE_MOD_WRAPPERS(browser)
DEFINE_MOD_WRAPPERS(orchestration)
DEFINE_MOD_WRAPPERS(approvals)
DEFINE_MOD_WRAPPERS(oauth)
DEFINE_MOD_WRAPPERS(relay)
DEFINE_MOD_WRAPPERS(window)
DEFINE_MOD_WRAPPERS(plugins)
DEFINE_MOD_WRAPPERS(places)

uint8_t orca_oracle_persistence_is_sqlite_wal_reset_unsafe(
    uint64_t major, uint64_t minor, uint64_t patch) {
    return orca_lean_persistence_is_sqlite_wal_reset_unsafe(major, minor, patch);
}

char* orca_oracle_persistence_wal_checkpoint_safe(
    uint8_t wal_reset_unsafe, const char* requested) {
    if (requested == NULL) {
        return NULL;
    }
    lean_object* lr = lean_mk_string(requested);
    return copy_and_dec_lean_string(
        orca_lean_persistence_wal_checkpoint_safe(wal_reset_unsafe, lr));
}

uint8_t orca_oracle_gitcache_can_mark_fresh(
    uint64_t scan_time_ms, uint64_t file_mtime_ms) {
    return orca_lean_gitcache_can_mark_fresh(scan_time_ms, file_mtime_ms);
}

char* orca_oracle_orchestration_eval_dag_convergence(
    uint64_t pending, uint64_t ready, uint64_t dispatched,
    uint64_t completed, uint64_t failed, uint64_t blocked) {
    return copy_and_dec_lean_string(
        orca_lean_orchestration_eval_dag_convergence(
            pending, ready, dispatched, completed, failed, blocked));
}
