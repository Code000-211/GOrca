#ifndef ORCA_LEAN_ORACLE_SHIM_H
#define ORCA_LEAN_ORACLE_SHIM_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Initializes the Lean runtime and all 12 Orca oracle modules once.
 * Returns 0 on success, non-zero on failure.
 * Callers must invoke all entrypoints from the same single OS thread.
 */
int orca_oracle_init(void);

/* Releases a NUL-terminated UTF-8 string returned by any orca_oracle_* call. */
void orca_oracle_free(char* s);

char* orca_oracle_version(void);

/* 1. PersistenceCutover */
char* orca_oracle_persistence_init(void);
char* orca_oracle_persistence_step(const char* state, const char* action);
uint8_t orca_oracle_persistence_is_sqlite_wal_reset_unsafe(uint64_t major, uint64_t minor, uint64_t patch);
char* orca_oracle_persistence_wal_checkpoint_safe(uint8_t wal_reset_unsafe, const char* requested);

/* 2. InstanceLockStop */
char* orca_oracle_instancelock_init(void);
char* orca_oracle_instancelock_step(const char* state, const char* action);

/* 3. WorktreeLifecycle */
char* orca_oracle_worktree_init(void);
char* orca_oracle_worktree_step(const char* state, const char* action);

/* 4. GitCache */
char* orca_oracle_gitcache_init(void);
char* orca_oracle_gitcache_step(const char* state, const char* action);
uint8_t orca_oracle_gitcache_can_mark_fresh(uint64_t scan_time_ms, uint64_t file_mtime_ms);

/* 5. PtyMultiplexer */
char* orca_oracle_pty_init(void);
char* orca_oracle_pty_step(const char* state, const char* action);

/* 6. BrowserPool */
char* orca_oracle_browser_init(void);
char* orca_oracle_browser_step(const char* state, const char* action);

/* 7. OrchestrationDispatch */
char* orca_oracle_orchestration_init(void);
char* orca_oracle_orchestration_step(const char* state, const char* action);
char* orca_oracle_orchestration_eval_dag_convergence(
    uint64_t pending, uint64_t ready, uint64_t dispatched,
    uint64_t completed, uint64_t failed, uint64_t blocked);

/* 8. ApprovalHolds */
char* orca_oracle_approvals_init(void);
char* orca_oracle_approvals_step(const char* state, const char* action);

/* 9. OAuthPairing */
char* orca_oracle_oauth_init(void);
char* orca_oracle_oauth_step(const char* state, const char* action);

/* 10. RelayAckCursor */
char* orca_oracle_relay_init(void);
char* orca_oracle_relay_step(const char* state, const char* action);

/* 11. WindowOwnership */
char* orca_oracle_window_init(void);
char* orca_oracle_window_step(const char* state, const char* action);

/* 12. PluginSupervision */
char* orca_oracle_plugins_init(void);
char* orca_oracle_plugins_step(const char* state, const char* action);

/* 13. PlacesThingsRoles */
char* orca_oracle_places_init(void);
char* orca_oracle_places_step(const char* state, const char* action);

#ifdef __cplusplus
}
#endif

#endif /* ORCA_LEAN_ORACLE_SHIM_H */
