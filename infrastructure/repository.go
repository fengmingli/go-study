package infrastructure

import "database/sql"

/**
 * @Author: LFM
 * @Date: 2025/2/25 23:51
 * @Since: 1.0.0
 * @Desc: TODO
 */

type SQLRepository struct {
	db *sql.DB
}

func (r *SQLRepository) UpdateJobState(id string, state JobState, version int) error {
	result, err := r.db.Exec(
		"UPDATE jobs SET state = ?, version = ? WHERE id = ? AND version = ?",
		state, version+1, id, version,
	)

	if rowsAffected, _ := result.RowsAffected(); rowsAffected == 0 {
		return ErrConcurrentModification
	}
	return err
}
