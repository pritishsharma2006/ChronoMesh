//go:build performance

package postgres

// Expose the exact repository statements only to the isolated plan runner.
func PerformanceStatements() map[string]string {
	return map[string]string{
		"claim": lockJobsSQL, "schedule": promoteSQL, "retry": promoteRetriesSQL,
		"expired": lockExpiredSQL, "consistent": inconsistentSQL, "recover": recoverLockedSQL,
		"dead": deadLettersSQL, "list": summarySQL + " ORDER BY created_at DESC,id DESC LIMIT $1 OFFSET $2",
		"recurring": candidatesSQL,
	}
}
