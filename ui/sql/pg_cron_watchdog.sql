/* Optional, recommended: keep the orchestrator alive with pg_cron.
 * async.main() returns immediately if an orchestrator already holds the lock,
 * so running it every minute acts as a watchdog.  Run as the owner role in the
 * database where pg_cron is installed (cron.database_name).
 */
SELECT cron.schedule('pgflow-orchestrator', '* * * * *', 'CALL async.main()');
