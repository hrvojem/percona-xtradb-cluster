# Sets $hung = 1 if the replica's gtid_executed doesn't change for 90 seconds
# while received transactions are still waiting to be applied.
--let $_e1 = `SELECT GTID_SUBTRACT(@@GLOBAL.gtid_executed, '')`
--sleep 90
--let $_e2 = `SELECT GTID_SUBTRACT(@@GLOBAL.gtid_executed, '')`
--let $_pending = `SELECT NOT GTID_SUBSET(received_transaction_set, @@GLOBAL.gtid_executed) FROM performance_schema.replication_connection_status`
if ($_e1 == $_e2)
{
  if ($_pending)
  {
    --let $hung = 1
  }
}
