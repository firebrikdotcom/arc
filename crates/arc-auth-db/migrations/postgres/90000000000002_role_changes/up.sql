-- One row per change of a user's roles. `id` gives the order; no foreign key, so the
-- history outlives a deleted user or role.
CREATE TABLE IF NOT EXISTS role_changes (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  user_id TEXT NOT NULL,
  changed_by_kind TEXT NOT NULL CHECK (changed_by_kind IN ('user', 'system')),
  changed_by TEXT,
  old_roles TEXT NOT NULL,
  new_roles TEXT NOT NULL,
  changed_at BIGINT NOT NULL,
  CHECK ((changed_by_kind = 'system') = (changed_by IS NULL))
);
CREATE INDEX IF NOT EXISTS role_changes_user ON role_changes(user_id, id);
