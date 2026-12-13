# Shared by galera_as_slave_async_monitor_crash_restart*.
#
# Set $clean_restart = 1 to restart with a clean shutdown instead of kill -9.
#
--let $cycles = 8

--connect node_2a, 127.0.0.1, root, , test, $NODE_MYPORT_2
--source include/galera_cluster_master_slave.inc
--disconnect node_2a

--connection node_2
--disable_query_log
--eval CHANGE REPLICATION SOURCE TO SOURCE_HOST = '127.0.0.1', SOURCE_PORT = $NODE_MYPORT_1, SOURCE_USER = 'root', SOURCE_AUTO_POSITION = 1;
--enable_query_log
START REPLICA;

--connection node_1
CREATE TABLE t1 (id INT PRIMARY KEY, v BIGINT NOT NULL DEFAULT 0) ENGINE = InnoDB;
CREATE TABLE stop_flag (a INT) ENGINE = InnoDB;
SET SESSION cte_max_recursion_depth = 100000;
INSERT INTO t1 (id) WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < 8000) SELECT n FROM s;
# Small transactions on disjoint rows, so write-set tracking makes them parallel.
--delimiter //
CREATE PROCEDURE workload(IN base INT) BEGIN DECLARE i INT DEFAULT 0; DECLARE lo INT; DECLARE CONTINUE HANDLER FOR SQLEXCEPTION ROLLBACK; WHILE (SELECT COUNT(*) FROM stop_flag) = 0 DO SET lo = base + (i % 400) * 5; UPDATE t1 SET v = v + 1 WHERE id BETWEEN lo AND lo + 4; SET i = i + 1; END WHILE; END//
--delimiter ;

--connection node_2
--let $wait_condition = SELECT COUNT(*) = 1 FROM information_schema.routines WHERE routine_name = 'workload'
--source include/wait_condition.inc
--let $wait_condition = SELECT COUNT(*) = 8000 FROM t1
--source include/wait_condition.inc

--connect node_1b, 127.0.0.1, root, , test, $NODE_MYPORT_1
--send CALL workload(1)
--connect node_1c, 127.0.0.1, root, , test, $NODE_MYPORT_1
--send CALL workload(2001)
--connect node_1d, 127.0.0.1, root, , test, $NODE_MYPORT_1
--send CALL workload(4001)
--connect node_1e, 127.0.0.1, root, , test, $NODE_MYPORT_1
--send CALL workload(6001)

--let $c = 0
--let $hung = 0
while ($c < $cycles)
{
  --connection node_2
  --sleep 8
  SET SESSION wsrep_sync_wait = 0;
  if ($clean_restart)
  {
    --source include/restart_mysqld.inc
  }
  if (!$clean_restart)
  {
    --source include/kill_galera.inc
    # The node crashed, so Galera marks it unsafe to bootstrap; an operator
    # sets safe_to_bootstrap: 1 for a single-node cluster.
    --exec sed -i 's/^safe_to_bootstrap: 0/safe_to_bootstrap: 1/' $MYSQLTEST_VARDIR/mysqld.2/data/grastate.dat
    --source include/start_mysqld.inc
  }
  --source include/wait_until_connected_again.inc
  SET SESSION wsrep_sync_wait = 0;
  --disable_warnings
  START REPLICA;
  --enable_warnings
  --exec echo "cycle $c: `grep -c 'Pending to replicate MySQL GTID event' $MYSQLTEST_VARDIR/log/mysqld.2.err`" >> $MYSQLTEST_VARDIR/log/crash_restart_skips.log

  # The replica must keep applying. (processlist TIME is replication lag for
  # replica threads, so it can't tell a stuck worker from a busy one; use
  # progress instead.) Hung: gtid_executed doesn't change for 90 seconds
  # while received transactions are still waiting to be applied.
  --sleep 20
  --source suite/galera/include/async_monitor_crash_restart_progress.inc
  if ($hung)
  {
    --echo # cycle $c: the replica stopped applying after the restart
    --exec echo "cycle $c: HUNG (gtid_executed unchanged for 90 s)" >> $MYSQLTEST_VARDIR/log/crash_restart_skips.log
    # Diagnostics: thread stacks of the replica (needs passwordless sudo gdb).
    --let $pidfile_2 = `SELECT @@pid_file`
    --exec sudo -n gdb -p `cat $pidfile_2` -batch -ex "set pagination off" -ex "thread apply all bt" > $MYSQLTEST_VARDIR/log/crash_restart_hang_stacks.txt 2>&1 || true
    --let $c = $cycles
  }
  --inc $c
}

# After a hang: does another kill and restart (what an operator would do; the
# stuck worker can't be stopped, ticket 8) get replication going again?
--let $recovered = -1
if ($hung)
{
  --connection node_2
  --source include/kill_galera.inc
  --exec sed -i 's/^safe_to_bootstrap: 0/safe_to_bootstrap: 1/' $MYSQLTEST_VARDIR/mysqld.2/data/grastate.dat
  --source include/start_mysqld.inc
  --source include/wait_until_connected_again.inc
  SET SESSION wsrep_sync_wait = 0;
  --disable_warnings
  START REPLICA;
  --enable_warnings
  --sleep 20
  --let $hung_before = $hung
  --let $hung = 0
  --source suite/galera/include/async_monitor_crash_restart_progress.inc
  --let $recovered = 1
  if ($hung)
  {
    --let $recovered = 0
  }
  --let $hung = $hung_before
  --exec echo "after the hang, one more kill and restart: recovered=$recovered" >> $MYSQLTEST_VARDIR/log/crash_restart_skips.log
}

--let $assert_text = The replica kept applying after every restart
--let $assert_cond = $hung = 0
--source include/assert.inc

# Stop the workload; the replica must catch up.
--connection node_1
INSERT INTO stop_flag VALUES (1);
--connection node_1b
--reap
--connection node_1c
--reap
--connection node_1d
--reap
--connection node_1e
--reap
--connection node_1
--let $source_gtids = `SELECT @@GLOBAL.gtid_executed`
--connection node_2
--let $wait_timeout = 900
--let $wait_condition = SELECT GTID_SUBSET('$source_gtids', @@GLOBAL.gtid_executed)
--source include/wait_condition.inc
--let $assert_text = The replica caught up with the source
--let $assert_cond = [SELECT GTID_SUBSET("$source_gtids", @@GLOBAL.gtid_executed)] = 1
--source include/assert.inc

#
# Cleanup
#
STOP REPLICA;
RESET REPLICA ALL;
CALL mtr.add_suppression("Pending to replicate MySQL GTID event");
CALL mtr.add_suppression("Recovery from source pos");
CALL mtr.add_suppression("Replica SQL for channel");
--connection node_1
DROP PROCEDURE workload;
DROP TABLE t1, stop_flag;
