Nodetool cluster listsnapshots
==============================

**cluster listsnapshots** - Lists the cluster snapshots and the tables each of them contains.

The command lists the snapshots taken with :doc:`cluster snapshot </operating-scylla/nodetool-commands/cluster/snapshot>`. They are read from the snapshot catalog, so every node returns the same list. A snapshot that failed before completion is not listed. A snapshot whose clear did not finish is listed as not committed, with no tables: clear the whole snapshot to remove it. Snapshots taken on one node only are listed by :doc:`listsnapshots </operating-scylla/nodetool-commands/listsnapshots>`.

  For example:

  ::

     nodetool cluster listsnapshots

Example output:

.. code-block:: none

   Snapshot name Created at           Committed Keyspace name Table name
   snap1         2026-11-26T10:00:00Z yes       ks1           tbl1
   snap1         2026-11-26T10:00:00Z yes       ks1           tbl2
   snap2         2026-11-26T11:00:00Z no

A snapshot is cleared with :doc:`cluster clearsnapshot </operating-scylla/nodetool-commands/cluster/clearsnapshot>`.
