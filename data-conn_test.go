package sabi

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/sttk/errs"
)

func TestDataConn(t *testing.T) {
	t.Run("new and add", func(t *testing.T) {
		t.Run("new", func(t *testing.T) {
			manager := newDataConnManager()

			assert.Empty(t, manager.list)
			assert.Empty(t, manager.indexMap)
			assert.Equal(t, manager.orderedCount, 0)
			assert.False(t, manager.committed)
		})

		t.Run("new with commit order", func(t *testing.T) {
			manager := newDataConnManagerWithCommitOrder([]string{"bar", "baz", "foo"})

			assert.Len(t, manager.list, 3)
			assert.Nil(t, manager.list[0].conn)
			assert.Nil(t, manager.list[1].conn)
			assert.Nil(t, manager.list[2].conn)
			assert.Len(t, manager.indexMap, 3)
			assert.Equal(t, manager.indexMap["foo"], 2)
			assert.Equal(t, manager.indexMap["bar"], 0)
			assert.Equal(t, manager.indexMap["baz"], 1)
			assert.Equal(t, manager.orderedCount, 3)
			assert.False(t, manager.committed)
		})

		t.Run("new with empty commit order", func(t *testing.T) {
			manager := newDataConnManagerWithCommitOrder([]string{})

			assert.Empty(t, manager.list)
			assert.Empty(t, manager.indexMap)
			assert.Equal(t, manager.orderedCount, 0)
			assert.False(t, manager.committed)
		})

		t.Run("getOrAdd", func(t *testing.T) {
			logger := NewLogger()

			manager := newDataConnManager()

			assert.Empty(t, manager.list)
			assert.Empty(t, manager.indexMap)
			assert.Equal(t, manager.orderedCount, 0)
			assert.False(t, manager.committed)

			conn1 := NewSyncDataConn(1, logger, Fail_None)
			c1, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
				return conn1, errs.Ok()
			})
			assert.True(t, err.IsOk())
			assert.Equal(t, c1, conn1)

			assert.Len(t, manager.list, 1)
			assert.Equal(t, manager.list[0].conn, conn1)
			assert.Len(t, manager.indexMap, 1)
			assert.Equal(t, manager.indexMap["foo"], 0)

			conn2 := NewAsyncDataConn(2, logger, Fail_None)
			c2, err := manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
				return conn2, errs.Ok()
			})
			assert.True(t, err.IsOk())
			assert.Equal(t, c2, conn2)

			assert.Len(t, manager.list, 2)
			assert.Equal(t, manager.list[0].conn, conn1)
			assert.Equal(t, manager.list[1].conn, conn2)
			assert.Len(t, manager.indexMap, 2)
			assert.Equal(t, manager.indexMap["foo"], 0)
			assert.Equal(t, manager.indexMap["bar"], 1)
		})

		t.Run("getOrAdd but a name already exist", func(t *testing.T) {
			logger := NewLogger()

			manager := newDataConnManager()
			assert.Empty(t, manager.list)
			assert.Empty(t, manager.indexMap)
			assert.Equal(t, manager.orderedCount, 0)
			assert.Empty(t, manager.committed)

			conn1 := NewSyncDataConn(1, logger, Fail_None)
			c1, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
				return conn1, errs.Ok()
			})
			assert.True(t, err.IsOk())
			assert.Equal(t, c1, conn1)

			assert.Len(t, manager.list, 1)
			assert.Equal(t, manager.list[0].conn, conn1)
			assert.Len(t, manager.indexMap, 1)
			assert.Equal(t, manager.indexMap["foo"], 0)
			assert.Equal(t, manager.orderedCount, 0)
			assert.False(t, manager.committed)

			conn2 := NewSyncDataConn(2, logger, Fail_None)
			c2, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
				return conn2, errs.Ok()
			})
			assert.True(t, err.IsOk())
			assert.Equal(t, c2, conn1)

			assert.Len(t, manager.list, 1)
			assert.Equal(t, manager.list[0].conn, conn1)
			assert.Len(t, manager.indexMap, 1)
			assert.Equal(t, manager.indexMap["foo"], 0)
			assert.Equal(t, manager.orderedCount, 0)
			assert.False(t, manager.committed)
		})

		t.Run("new with commit order and getOrAdd", func(t *testing.T) {
			logger := NewLogger()

			manager := newDataConnManagerWithCommitOrder([]string{"bar", "baz", "foo"})
			assert.Len(t, manager.list, 3)
			assert.Nil(t, manager.list[0].conn)
			assert.Nil(t, manager.list[1].conn)
			assert.Nil(t, manager.list[2].conn)
			assert.Len(t, manager.indexMap, 3)
			assert.Equal(t, manager.indexMap["foo"], 2)
			assert.Equal(t, manager.indexMap["bar"], 0)
			assert.Equal(t, manager.indexMap["baz"], 1)
			assert.Equal(t, manager.orderedCount, 3)
			assert.False(t, manager.committed)

			conn1 := NewSyncDataConn(1, logger, Fail_None)
			c1, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
				return conn1, errs.Ok()
			})
			assert.Equal(t, c1, conn1)
			assert.True(t, err.IsOk())

			assert.Len(t, manager.list, 3)
			assert.Nil(t, manager.list[0].conn)
			assert.Nil(t, manager.list[1].conn)
			assert.Equal(t, manager.list[2].conn, conn1)
			assert.Len(t, manager.indexMap, 3)
			assert.Equal(t, manager.indexMap["foo"], 2)
			assert.Equal(t, manager.indexMap["bar"], 0)
			assert.Equal(t, manager.indexMap["baz"], 1)
			assert.Equal(t, manager.orderedCount, 3)
			assert.False(t, manager.committed)

			conn2 := NewAsyncDataConn(2, logger, Fail_None)
			c2, err := manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
				return conn2, errs.Ok()
			})
			assert.Equal(t, c2, conn2)
			assert.True(t, err.IsOk())

			assert.Len(t, manager.list, 3)
			assert.Equal(t, manager.list[0].conn, conn2)
			assert.Nil(t, manager.list[1].conn)
			assert.Equal(t, manager.list[2].conn, conn1)
			assert.Len(t, manager.indexMap, 3)
			assert.Equal(t, manager.indexMap["foo"], 2)
			assert.Equal(t, manager.indexMap["bar"], 0)
			assert.Equal(t, manager.indexMap["baz"], 1)
			assert.Equal(t, manager.orderedCount, 3)
			assert.False(t, manager.committed)

			conn3 := NewAsyncDataConn(3, logger, Fail_None)
			c3, err := manager.getOrAdd("qux", func() (*AsyncDataConn, errs.Err) {
				return conn3, errs.Ok()
			})
			assert.Equal(t, c3, conn3)
			assert.True(t, err.IsOk())

			assert.Len(t, manager.list, 4)
			assert.Equal(t, manager.list[0].conn, conn2)
			assert.Nil(t, manager.list[1].conn)
			assert.Equal(t, manager.list[2].conn, conn1)
			assert.Equal(t, manager.list[3].conn, conn3)
			assert.Len(t, manager.indexMap, 4)
			assert.Equal(t, manager.indexMap["foo"], 2)
			assert.Equal(t, manager.indexMap["bar"], 0)
			assert.Equal(t, manager.indexMap["baz"], 1)
			assert.Equal(t, manager.indexMap["qux"], 3)
			assert.Equal(t, manager.orderedCount, 3)
			assert.False(t, manager.committed)
		})

		t.Run("new with commit order and getOrAdd when a name already exists", func(t *testing.T) {
			logger := NewLogger()

			manager := newDataConnManagerWithCommitOrder([]string{"bar", "baz", "foo"})

			assert.Len(t, manager.list, 3)
			assert.Nil(t, manager.list[0].conn)
			assert.Nil(t, manager.list[1].conn)
			assert.Nil(t, manager.list[2].conn)
			assert.Len(t, manager.indexMap, 3)
			assert.Equal(t, manager.indexMap["foo"], 2)
			assert.Equal(t, manager.indexMap["bar"], 0)
			assert.Equal(t, manager.indexMap["baz"], 1)
			assert.Equal(t, manager.orderedCount, 3)
			assert.False(t, manager.committed)

			conn1 := NewSyncDataConn(1, logger, Fail_None)
			c1, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
				return conn1, errs.Ok()
			})
			assert.Equal(t, c1, conn1)
			assert.True(t, err.IsOk())

			assert.Len(t, manager.list, 3)
			assert.Nil(t, manager.list[0].conn)
			assert.Nil(t, manager.list[1].conn)
			assert.Equal(t, manager.list[2].conn, conn1)
			assert.Len(t, manager.indexMap, 3)
			assert.Equal(t, manager.indexMap["foo"], 2)
			assert.Equal(t, manager.indexMap["bar"], 0)
			assert.Equal(t, manager.indexMap["baz"], 1)
			assert.Equal(t, manager.orderedCount, 3)
			assert.False(t, manager.committed)

			conn2 := NewSyncDataConn(2, logger, Fail_None)
			c2, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
				return conn2, errs.Ok()
			})
			assert.Equal(t, c2, conn1)
			assert.True(t, err.IsOk())

			assert.Len(t, manager.list, 3)
			assert.Nil(t, manager.list[0].conn)
			assert.Nil(t, manager.list[1].conn)
			assert.Equal(t, manager.list[2].conn, conn1)
			assert.Len(t, manager.indexMap, 3)
			assert.Equal(t, manager.indexMap["foo"], 2)
			assert.Equal(t, manager.indexMap["bar"], 0)
			assert.Equal(t, manager.indexMap["baz"], 1)
			assert.Equal(t, manager.orderedCount, 3)
			assert.False(t, manager.committed)
		})

		t.Run("getOrAdd but fail to cast", func(t *testing.T) {
			logger := NewLogger()

			manager := newDataConnManager()

			conn1 := NewSyncDataConn(1, logger, Fail_None)
			c1, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
				return conn1, errs.Ok()
			})
			assert.Equal(t, c1, conn1)
			assert.True(t, err.IsOk())

			conn2 := NewAsyncDataConn(2, logger, Fail_None)
			_, err = manager.getOrAdd("foo", func() (*AsyncDataConn, errs.Err) {
				return conn2, errs.Ok()
			})

			switch r := err.Reason().(type) {
			case FailToCastDataConn:
				assert.Equal(t, r.Name, "foo")
				assert.Equal(t, r.FromTypeName, "*sabi.SyncDataConn")
				assert.Equal(t, r.ToTypeName, "*sabi.AsyncDataConn")
			}
		})

		t.Run("new and getOrAdd but a supply function return an error", func(t *testing.T) {
			manager := newDataConnManager()

			_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
				return nil, errs.New("error")
			})
			assert.Equal(t, err.Reason(), "error")
		})

		t.Run("new with commit order and getOrAdd but a supply function return an error", func(t *testing.T) {
			manager := newDataConnManagerWithCommitOrder([]string{"bar", "foo"})

			_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
				return nil, errs.New("error")
			})
			assert.Equal(t, err.Reason(), "error")
		})
	})

	t.Run("utils", func(t *testing.T) {
		t.Run("new TxnFailureReport list with no logic error", func(t *testing.T) {
			logger := NewLogger()

			manager := newDataConnManager()

			list := manager.newTxnFailureReports(errs.Ok())
			assert.Empty(t, list)

			//

			conn1 := NewSyncDataConn(1, logger, Fail_None)
			_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
				return conn1, errs.Ok()
			})
			assert.True(t, err.IsOk())

			conn2 := NewSyncDataConn(2, logger, Fail_None)
			_, err = manager.getOrAdd("bar", func() (*SyncDataConn, errs.Err) {
				return conn2, errs.Ok()
			})
			assert.True(t, err.IsOk())

			list = manager.newTxnFailureReports(errs.Ok())
			assert.Len(t, list, 2)

			assert.Equal(t, list[0].DataConnName, "foo")
			assert.Equal(t, list[0].DataConnType, "*sabi.SyncDataConn")
			assert.Equal(t, list[0].Cause.State, NoneByUncommitted)
			assert.Equal(t, list[0].Cause.Err, errs.Ok())
			assert.Equal(t, list[0].Rollback.State, NoneByNotRolledBack)
			assert.Equal(t, list[0].Rollback.Err, errs.Ok())

			assert.Equal(t, list[1].DataConnName, "bar")
			assert.Equal(t, list[1].DataConnType, "*sabi.SyncDataConn")
			assert.Equal(t, list[1].Cause.State, NoneByUncommitted)
			assert.Equal(t, list[1].Cause.Err, errs.Ok())
			assert.Equal(t, list[1].Rollback.State, NoneByNotRolledBack)
			assert.Equal(t, list[1].Rollback.Err, errs.Ok())
		})

		t.Run("skip a container which has no data conn", func(t *testing.T) {
			logger := NewLogger()

			manager := newDataConnManager()
			defer manager.close()

			conn1 := NewSyncDataConn(1, logger, Fail_None)
			_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
				return conn1, errs.Ok()
			})
			assert.True(t, err.IsOk())

			conn3 := NewSyncDataConn(3, logger, Fail_None)
			_, err = manager.getOrAdd("baz", func() (*SyncDataConn, errs.Err) {
				return conn3, errs.Ok()
			})
			assert.True(t, err.IsOk())

			list := manager.newTxnFailureReports(errs.Ok())
			assert.Len(t, list, 2)

			assert.Equal(t, list[0].DataConnName, "foo")
			assert.Equal(t, list[0].DataConnType, "*sabi.SyncDataConn")
			assert.Equal(t, list[0].Cause.State, NoneByUncommitted)
			assert.Equal(t, list[0].Cause.Err, err)
			assert.Equal(t, list[0].Rollback.State, NoneByNotRolledBack)
			assert.Equal(t, list[0].Rollback.Err, errs.Ok())

			assert.Equal(t, list[1].DataConnName, "baz")
			assert.Equal(t, list[1].DataConnType, "*sabi.SyncDataConn")
			assert.Equal(t, list[1].Cause.State, NoneByUncommitted)
			assert.Equal(t, list[1].Cause.Err, err)
			assert.Equal(t, list[1].Rollback.State, NoneByNotRolledBack)
			assert.Equal(t, list[1].Rollback.Err, errs.Ok())
		})
	})

	t.Run("commit and rollback", func(t *testing.T) {
		t.Run("commit and rollback ok", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_None)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewAsyncDataConn(2, logger, Fail_None)
				_, err = manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports := manager.newTxnFailureReports(errs.Ok())
				assert.Len(t, reports, 2)

				var panicked any
				err, panicked = manager.commit(reports)
				assert.True(t, err.IsOk())
				assert.Nil(t, panicked)

				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataConn#New 1",
				"AsyncDataConn#New 2",
				"SyncDataConn#PreCommit 1",
				"AsyncDataConn#PreCommit 2",
				"SyncDataConn#Commit 1",
				"AsyncDataConn#Commit 2",
				"SyncDataConn#PostCommit 1",
				"AsyncDataConn#PostCommit 2",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit with order and rollback ok", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManagerWithCommitOrder([]string{"bar", "baz", "foo"})
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_None)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewAsyncDataConn(2, logger, Fail_None)
				_, err = manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn3 := NewSyncDataConn(3, logger, Fail_None)
				_, err = manager.getOrAdd("qux", func() (*SyncDataConn, errs.Err) {
					return conn3, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports := manager.newTxnFailureReports(errs.Ok())
				assert.Len(t, reports, 3)

				var panicked any
				err, panicked = manager.commit(reports)
				assert.True(t, err.IsOk())
				assert.Nil(t, panicked)

				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataConn#New 1",
				"AsyncDataConn#New 2",
				"SyncDataConn#New 3",
				"SyncDataConn#PreCommit 1",
				"SyncDataConn#PreCommit 3",
				"AsyncDataConn#PreCommit 2",
				"SyncDataConn#Commit 1",
				"SyncDataConn#Commit 3",
				"AsyncDataConn#Commit 2",
				"SyncDataConn#PostCommit 1",
				"SyncDataConn#PostCommit 3",
				"AsyncDataConn#PostCommit 2",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:qux DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"SyncDataConn#OnTxnFailure 3",
				"TxnFailureReport=[{DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:qux DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:qux DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"SyncDataConn#Close 3",
				"SyncDataConn#Close 1",
				"AsyncDataConn#Close 2",
			})
		})

		t.Run("commit and rollback but fail first sync pre-commit", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_PreCommit)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})

				conn2 := NewAsyncDataConn(2, logger, Fail_PreCommit)
				_, err = manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Nil(t, panicked)

				switch r := err.Reason().(type) {
				case FailToPreCommitDataConn:
					assert.Len(t, r.Errors, 1)
					assert.Equal(t, r.Errors[0].Index, 0)
					assert.Equal(t, r.Errors[0].Name, "foo")
					assert.Equal(t, r.Errors[0].Err.Reason(), "zzz")
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"AsyncDataConn#New 2",
				"SyncDataConn#PreCommit 1 failed",
				"SyncDataConn#Rollback 1",
				"AsyncDataConn#Rollback 2",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:PreCommitFailure Err:github.com/sttk/errs.Err {reason:zzz file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:PreCommitFailure Err:github.com/sttk/errs.Err {reason:zzz file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback but fail first async pre-commit", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewAsyncDataConn(1, logger, Fail_PreCommit)
				_, err := manager.getOrAdd("foo", func() (*AsyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})

				conn2 := NewSyncDataConn(2, logger, Fail_PreCommit)
				_, err = manager.getOrAdd("bar", func() (*SyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Nil(t, panicked)

				switch r := err.Reason().(type) {
				case FailToPreCommitDataConn:
					assert.Len(t, r.Errors, 2)
					assert.Equal(t, r.Errors[0].Index, 1)
					assert.Equal(t, r.Errors[0].Name, "bar")
					assert.Equal(t, r.Errors[0].Err.Reason(), "zzz")
					assert.Equal(t, r.Errors[1].Index, 0)
					assert.Equal(t, r.Errors[1].Name, "foo")
					assert.Equal(t, r.Errors[1].Err.Reason(), "yyy")
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"AsyncDataConn#New 1",
				"SyncDataConn#New 2",
				"SyncDataConn#PreCommit 2 failed",
				"AsyncDataConn#PreCommit 1 failed",
				"SyncDataConn#Rollback 2",
				"AsyncDataConn#Rollback 1",
				"SyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.AsyncDataConn Cause:{State:PreCommitFailure Err:github.com/sttk/errs.Err {reason:yyy file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:PreCommitFailure Err:github.com/sttk/errs.Err {reason:zzz file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.AsyncDataConn Cause:{State:PreCommitFailure Err:github.com/sttk/errs.Err {reason:yyy file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:PreCommitFailure Err:github.com/sttk/errs.Err {reason:zzz file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"SyncDataConn#Close 2",
				"AsyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback but fail second pre-commit", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_None)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})

				conn2 := NewAsyncDataConn(2, logger, Fail_PreCommit)
				_, err = manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Nil(t, panicked)

				switch r := err.Reason().(type) {
				case FailToPreCommitDataConn:
					assert.Len(t, r.Errors, 1)
					assert.Equal(t, r.Errors[0].Index, 1)
					assert.Equal(t, r.Errors[0].Name, "bar")
					assert.Equal(t, r.Errors[0].Err.Reason(), "yyy")
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"AsyncDataConn#New 2",
				"SyncDataConn#PreCommit 1",
				"AsyncDataConn#PreCommit 2 failed",
				"SyncDataConn#Rollback 1",
				"AsyncDataConn#Rollback 2",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:PreCommitFailure Err:github.com/sttk/errs.Err {reason:yyy file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:PreCommitFailure Err:github.com/sttk/errs.Err {reason:yyy file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback but fail first sync commit", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_Commit)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})

				conn2 := NewAsyncDataConn(2, logger, Fail_Commit)
				_, err = manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Nil(t, panicked)

				switch r := err.Reason().(type) {
				case FailToCommitDataConn:
					assert.Len(t, r.Errors, 1)
					assert.Equal(t, r.Errors[0].Index, 0)
					assert.Equal(t, r.Errors[0].Name, "foo")
					assert.Equal(t, r.Errors[0].Err.Reason(), "ZZZ")
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"AsyncDataConn#New 2",
				"SyncDataConn#PreCommit 1",
				"AsyncDataConn#PreCommit 2",
				"SyncDataConn#Commit 1 failed",
				"SyncDataConn#Rollback 1",
				"AsyncDataConn#Rollback 2",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:ZZZ file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:ZZZ file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback but fail first async commit", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewAsyncDataConn(1, logger, Fail_Commit)
				_, err := manager.getOrAdd("foo", func() (*AsyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})

				conn2 := NewSyncDataConn(2, logger, Fail_Commit)
				_, err = manager.getOrAdd("bar", func() (*SyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Nil(t, panicked)

				switch r := err.Reason().(type) {
				case FailToCommitDataConn:
					assert.Len(t, r.Errors, 2)
					assert.Equal(t, r.Errors[0].Index, 1)
					assert.Equal(t, r.Errors[0].Name, "bar")
					assert.Equal(t, r.Errors[0].Err.Reason(), "ZZZ")
					assert.Equal(t, r.Errors[1].Index, 0)
					assert.Equal(t, r.Errors[1].Name, "foo")
					assert.Equal(t, r.Errors[1].Err.Reason(), "YYY")
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"AsyncDataConn#New 1",
				"SyncDataConn#New 2",
				"SyncDataConn#PreCommit 2",
				"AsyncDataConn#PreCommit 1",
				"SyncDataConn#Commit 2 failed",
				"AsyncDataConn#Commit 1 failed",
				"SyncDataConn#Rollback 2",
				"AsyncDataConn#Rollback 1",
				"SyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.AsyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:YYY file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:ZZZ file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.AsyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:YYY file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:ZZZ file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"SyncDataConn#Close 2",
				"AsyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback but fail second commit", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_None)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})

				conn2 := NewAsyncDataConn(2, logger, Fail_Commit)
				_, err = manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Nil(t, panicked)

				switch r := err.Reason().(type) {
				case FailToCommitDataConn:
					assert.Len(t, r.Errors, 1)
					assert.Equal(t, r.Errors[0].Index, 1)
					assert.Equal(t, r.Errors[0].Name, "bar")
					assert.Equal(t, r.Errors[0].Err.Reason(), "YYY")
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"AsyncDataConn#New 2",
				"SyncDataConn#PreCommit 1",
				"AsyncDataConn#PreCommit 2",
				"SyncDataConn#Commit 1",
				"AsyncDataConn#Commit 2 failed",
				"AsyncDataConn#Rollback 2",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:YYY file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:YYY file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback but fail first sync post-commit", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_PostCommit)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewAsyncDataConn(2, logger, Fail_PostCommit)
				_, err = manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Nil(t, panicked)

				switch r := err.Reason().(type) {
				case FailToPostCommitDataConn:
					assert.Len(t, r.Errors, 2)
					assert.Equal(t, r.Errors[0].Index, 0)
					assert.Equal(t, r.Errors[0].Name, "foo")
					assert.Equal(t, r.Errors[0].Err.Reason(), "!!!")
					assert.Equal(t, r.Errors[1].Index, 1)
					assert.Equal(t, r.Errors[1].Name, "bar")
					assert.Equal(t, r.Errors[1].Err.Reason(), "!!!")
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"AsyncDataConn#New 2",
				"SyncDataConn#PreCommit 1",
				"AsyncDataConn#PreCommit 2",
				"SyncDataConn#Commit 1",
				"AsyncDataConn#Commit 2",
				"SyncDataConn#PostCommit 1 failed",
				"AsyncDataConn#PostCommit 2 failed",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:!!! file:test-doubles_test.go line:***}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:!!! file:test-doubles_test.go line:***}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:!!! file:test-doubles_test.go line:***}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:!!! file:test-doubles_test.go line:***}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback but fail first async post-commit", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewAsyncDataConn(2, logger, Fail_PostCommit)
				_, err := manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewSyncDataConn(1, logger, Fail_PostCommit)
				_, err = manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Nil(t, panicked)

				switch r := err.Reason().(type) {
				case FailToPostCommitDataConn:
					assert.Len(t, r.Errors, 2)
					assert.Equal(t, r.Errors[0].Index, 1)
					assert.Equal(t, r.Errors[0].Name, "foo")
					assert.Equal(t, r.Errors[0].Err.Reason(), "!!!")
					assert.Equal(t, r.Errors[1].Index, 0)
					assert.Equal(t, r.Errors[1].Name, "bar")
					assert.Equal(t, r.Errors[1].Err.Reason(), "!!!")
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"AsyncDataConn#New 2",
				"SyncDataConn#New 1",
				"SyncDataConn#PreCommit 1",
				"AsyncDataConn#PreCommit 2",
				"SyncDataConn#Commit 1",
				"AsyncDataConn#Commit 2",
				"SyncDataConn#PostCommit 1 failed",
				"AsyncDataConn#PostCommit 2 failed",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:!!! file:test-doubles_test.go line:***}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:!!! file:test-doubles_test.go line:***}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:!!! file:test-doubles_test.go line:***}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:!!! file:test-doubles_test.go line:***}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"SyncDataConn#Close 1",
				"AsyncDataConn#Close 2",
			})
		})

		t.Run("commit and rollback but fail second post-commit", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_None)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewAsyncDataConn(2, logger, Fail_PostCommit)
				_, err = manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Nil(t, panicked)

				switch r := err.Reason().(type) {
				case FailToPostCommitDataConn:
					assert.Len(t, r.Errors, 1)
					assert.Equal(t, r.Errors[0].Index, 1)
					assert.Equal(t, r.Errors[0].Name, "bar")
					assert.Equal(t, r.Errors[0].Err.Reason(), "!!!")
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"AsyncDataConn#New 2",
				"SyncDataConn#PreCommit 1",
				"AsyncDataConn#PreCommit 2",
				"SyncDataConn#Commit 1",
				"AsyncDataConn#Commit 2",
				"SyncDataConn#PostCommit 1",
				"AsyncDataConn#PostCommit 2 failed",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:!!! file:test-doubles_test.go line:***}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:!!! file:test-doubles_test.go line:***}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback but fail second post-commit and contains no-commit", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_None)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewAsyncDataConn(2, logger, Fail_PostCommit)
				_, err = manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn3 := NewNoCommitDataConn(3, logger, Fail_None)
				_, err = manager.getOrAdd("baz", func() (*NoCommitDataConn, errs.Err) {
					return conn3, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Nil(t, panicked)

				switch r := err.Reason().(type) {
				case FailToPostCommitDataConn:
					assert.Len(t, r.Errors, 1)
					assert.Equal(t, r.Errors[0].Index, 1)
					assert.Equal(t, r.Errors[0].Name, "bar")
					assert.Equal(t, r.Errors[0].Err.Reason(), "!!!")
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"AsyncDataConn#New 2",
				"SyncDataConn#PreCommit 1",
				"NoCommitDataConn#PreCommit 3",
				"AsyncDataConn#PreCommit 2",
				"SyncDataConn#Commit 1",
				"NoCommitDataConn#Commit 3",
				"AsyncDataConn#Commit 2",
				"SyncDataConn#PostCommit 1",
				"NoCommitDataConn#PostCommit 3",
				"AsyncDataConn#PostCommit 2 failed",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:!!! file:test-doubles_test.go line:***}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:baz DataConnType:*sabi.NoCommitDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"NoCommitDataConn#OnTxnFailure 3",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:!!! file:test-doubles_test.go line:***}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:baz DataConnType:*sabi.NoCommitDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:!!! file:test-doubles_test.go line:***}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:baz DataConnType:*sabi.NoCommitDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"NoCommitDataConn#Close 3",
				"AsyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback and first commit failed then second rollback failed", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_Commit)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewAsyncDataConn(2, logger, Fail_Rollback)
				_, err = manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Nil(t, panicked)

				switch r := err.Reason().(type) {
				case FailToCommitDataConn:
					assert.Len(t, r.Errors, 1)
					assert.Equal(t, r.Errors[0].Index, 0)
					assert.Equal(t, r.Errors[0].Name, "foo")
					assert.Equal(t, r.Errors[0].Err.Reason(), "ZZZ")
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"AsyncDataConn#New 2",
				"SyncDataConn#PreCommit 1",
				"AsyncDataConn#PreCommit 2",
				"SyncDataConn#Commit 1 failed",
				"SyncDataConn#Rollback 1",
				"AsyncDataConn#Rollback 2 failed",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:ZZZ file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:RollbackFailure Err:github.com/sttk/errs.Err {reason:??? file:test-doubles_test.go line:***}}}]",
				"AsyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:ZZZ file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:RollbackFailure Err:github.com/sttk/errs.Err {reason:??? file:test-doubles_test.go line:***}}}]",
				"AsyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback and second commit failed then first rollback failed", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_Rollback)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewAsyncDataConn(2, logger, Fail_Commit)
				_, err = manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Nil(t, panicked)

				switch r := err.Reason().(type) {
				case FailToCommitDataConn:
					assert.Len(t, r.Errors, 1)
					assert.Equal(t, r.Errors[0].Index, 1)
					assert.Equal(t, r.Errors[0].Name, "bar")
					assert.Equal(t, r.Errors[0].Err.Reason(), "YYY")
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"AsyncDataConn#New 2",
				"SyncDataConn#PreCommit 1",
				"AsyncDataConn#PreCommit 2",
				"SyncDataConn#Commit 1",
				"AsyncDataConn#Commit 2 failed",
				"AsyncDataConn#Rollback 2",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:YYY file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:YYY file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback and second commit failed then first rollback failed", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_Rollback)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewAsyncDataConn(2, logger, Fail_Commit)
				_, err = manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Nil(t, panicked)

				switch r := err.Reason().(type) {
				case FailToCommitDataConn:
					assert.Len(t, r.Errors, 1)
					assert.Equal(t, r.Errors[0].Index, 1)
					assert.Equal(t, r.Errors[0].Name, "bar")
					assert.Equal(t, r.Errors[0].Err.Reason(), "YYY")
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"AsyncDataConn#New 2",
				"SyncDataConn#PreCommit 1",
				"AsyncDataConn#PreCommit 2",
				"SyncDataConn#Commit 1",
				"AsyncDataConn#Commit 2 failed",
				"AsyncDataConn#Rollback 2",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:YYY file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:YYY file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback and pre commit become committed and ok", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_PreCommitBecomeCommitted)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewAsyncDataConn(2, logger, Fail_PreCommitBecomeCommitted)
				_, err = manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Nil(t, panicked)
				assert.True(t, err.IsOk())

				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataConn#New 1",
				"AsyncDataConn#New 2",
				"SyncDataConn#PreCommit 1",
				"AsyncDataConn#PreCommit 2",
				"SyncDataConn#PostCommit 1",
				"AsyncDataConn#PostCommit 2",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback and pre commit become committed but failed", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_PreCommitBecomeCommitted)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewAsyncDataConn(2, logger, Fail_Commit)
				_, err = manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Nil(t, panicked)

				switch r := err.Reason().(type) {
				case FailToCommitDataConn:
					assert.Len(t, r.Errors, 1)
					assert.Equal(t, r.Errors[0].Index, 1)
					assert.Equal(t, r.Errors[0].Name, "bar")
					assert.Equal(t, r.Errors[0].Err.Reason(), "YYY")
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"AsyncDataConn#New 2",
				"SyncDataConn#PreCommit 1",
				"AsyncDataConn#PreCommit 2",
				"AsyncDataConn#Commit 2 failed",
				"AsyncDataConn#Rollback 2",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:YYY file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:YYY file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("preserve commit order after close", func(t *testing.T) {
			logger := NewLogger()

			manager := newDataConnManagerWithCommitOrder([]string{"baz", "bar"})

			assert.Len(t, manager.list, 2)
			assert.Equal(t, manager.list[0].name, "baz")
			assert.Equal(t, manager.list[1].name, "bar")
			assert.Nil(t, manager.list[0].conn)
			assert.Nil(t, manager.list[1].conn)
			assert.Len(t, manager.indexMap, 2)
			assert.Equal(t, manager.indexMap["bar"], 1)
			assert.Equal(t, manager.indexMap["baz"], 0)

			conn1 := NewSyncDataConn(1, logger, Fail_None)
			_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
				return conn1, errs.Ok()
			})
			assert.True(t, err.IsOk())

			assert.Len(t, manager.list, 3)
			assert.Equal(t, manager.list[0].name, "baz")
			assert.Equal(t, manager.list[1].name, "bar")
			assert.Equal(t, manager.list[2].name, "foo")
			assert.Nil(t, manager.list[0].conn)
			assert.Nil(t, manager.list[1].conn)
			assert.Equal(t, manager.list[2].conn, conn1)
			assert.Len(t, manager.indexMap, 3)
			assert.Equal(t, manager.indexMap["foo"], 2)
			assert.Equal(t, manager.indexMap["bar"], 1)
			assert.Equal(t, manager.indexMap["baz"], 0)

			conn2 := NewSyncDataConn(2, logger, Fail_None)
			_, err = manager.getOrAdd("bar", func() (*SyncDataConn, errs.Err) {
				return conn2, errs.Ok()
			})
			assert.True(t, err.IsOk())

			assert.Len(t, manager.list, 3)
			assert.Equal(t, manager.list[0].name, "baz")
			assert.Equal(t, manager.list[1].name, "bar")
			assert.Equal(t, manager.list[2].name, "foo")
			assert.Nil(t, manager.list[0].conn)
			assert.Equal(t, manager.list[1].conn, conn2)
			assert.Equal(t, manager.list[2].conn, conn1)
			assert.Len(t, manager.indexMap, 3)
			assert.Equal(t, manager.indexMap["foo"], 2)
			assert.Equal(t, manager.indexMap["bar"], 1)
			assert.Equal(t, manager.indexMap["baz"], 0)

			conn3 := NewSyncDataConn(3, logger, Fail_None)
			_, err = manager.getOrAdd("baz", func() (*SyncDataConn, errs.Err) {
				return conn3, errs.Ok()
			})
			assert.True(t, err.IsOk())

			assert.Len(t, manager.list, 3)
			assert.Equal(t, manager.list[0].name, "baz")
			assert.Equal(t, manager.list[1].name, "bar")
			assert.Equal(t, manager.list[2].name, "foo")
			assert.Equal(t, manager.list[0].conn, conn3)
			assert.Equal(t, manager.list[1].conn, conn2)
			assert.Equal(t, manager.list[2].conn, conn1)
			assert.Len(t, manager.indexMap, 3)
			assert.Equal(t, manager.indexMap["foo"], 2)
			assert.Equal(t, manager.indexMap["bar"], 1)
			assert.Equal(t, manager.indexMap["baz"], 0)

			conn4 := NewSyncDataConn(4, logger, Fail_None)
			_, err = manager.getOrAdd("qux", func() (*SyncDataConn, errs.Err) {
				return conn4, errs.Ok()
			})
			assert.True(t, err.IsOk())

			assert.Len(t, manager.list, 4)
			assert.Equal(t, manager.list[0].name, "baz")
			assert.Equal(t, manager.list[1].name, "bar")
			assert.Equal(t, manager.list[2].name, "foo")
			assert.Equal(t, manager.list[3].name, "qux")
			assert.Equal(t, manager.list[0].conn, conn3)
			assert.Equal(t, manager.list[1].conn, conn2)
			assert.Equal(t, manager.list[2].conn, conn1)
			assert.Equal(t, manager.list[3].conn, conn4)
			assert.Len(t, manager.indexMap, 4)
			assert.Equal(t, manager.indexMap["foo"], 2)
			assert.Equal(t, manager.indexMap["bar"], 1)
			assert.Equal(t, manager.indexMap["baz"], 0)
			assert.Equal(t, manager.indexMap["qux"], 3)

			manager.close()

			assert.Len(t, manager.list, 2)
			assert.Equal(t, manager.list[0].name, "baz")
			assert.Equal(t, manager.list[1].name, "bar")
			assert.Nil(t, manager.list[0].conn)
			assert.Nil(t, manager.list[1].conn)
			assert.Len(t, manager.indexMap, 2)
			assert.Equal(t, manager.indexMap["bar"], 1)
			assert.Equal(t, manager.indexMap["baz"], 0)
		})

		t.Run("new with commit order but not add and commit", func(t *testing.T) {
			func() {
				manager := newDataConnManager()
				defer manager.close()

				reports := manager.newTxnFailureReports(errs.Ok())
				manager.commit(reports)
			}()
		})
	})

	t.Run("only rollback", func(t *testing.T) {
		t.Run("only rollback and first is sync", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_None)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewAsyncDataConn(2, logger, Fail_None)
				_, err = manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"AsyncDataConn#New 2",
				"SyncDataConn#Rollback 1",
				"AsyncDataConn#Rollback 2",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("only rollback and first is async", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewAsyncDataConn(1, logger, Fail_None)
				_, err := manager.getOrAdd("foo", func() (*AsyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewSyncDataConn(2, logger, Fail_None)
				_, err = manager.getOrAdd("bar", func() (*SyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"AsyncDataConn#New 1",
				"SyncDataConn#New 2",
				"SyncDataConn#Rollback 2",
				"AsyncDataConn#Rollback 1",
				"SyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"SyncDataConn#Close 2",
				"AsyncDataConn#Close 1",
			})
		})

		t.Run("only rollback and second rollback failed", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewAsyncDataConn(1, logger, Fail_None)
				_, err := manager.getOrAdd("foo", func() (*AsyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewSyncDataConn(2, logger, Fail_Rollback)
				_, err = manager.getOrAdd("bar", func() (*SyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"AsyncDataConn#New 1",
				"SyncDataConn#New 2",
				"SyncDataConn#Rollback 2 failed",
				"AsyncDataConn#Rollback 1",
				"SyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:RollbackFailure Err:github.com/sttk/errs.Err {reason:??? file:test-doubles_test.go line:***}}}]",
				"AsyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:RollbackFailure Err:github.com/sttk/errs.Err {reason:??? file:test-doubles_test.go line:***}}}]",
				"SyncDataConn#Close 2",
				"AsyncDataConn#Close 1",
			})
		})

		t.Run("only rollback and first rollback failed", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_Rollback)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewAsyncDataConn(2, logger, Fail_None)
				_, err = manager.getOrAdd("bar", func() (*AsyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports := manager.newTxnFailureReports(errs.Ok())

				var panicked any
				panicked = manager.rollback(reports, panicked)
				assert.Nil(t, panicked)
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"AsyncDataConn#New 2",
				"SyncDataConn#Rollback 1 failed",
				"AsyncDataConn#Rollback 2",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:RollbackFailure Err:github.com/sttk/errs.Err {reason:??? file:test-doubles_test.go line:***}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:RollbackFailure Err:github.com/sttk/errs.Err {reason:??? file:test-doubles_test.go line:***}}} {DataConnName:bar DataConnType:*sabi.AsyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"AsyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("new with commit order but not add and rollback", func(t *testing.T) {
			func() {
				manager := newDataConnManager()
				defer manager.close()

				reports := manager.newTxnFailureReports(errs.New("logic error"))
				var panicked any
				manager.rollback(reports, panicked)
			}()
		})
	})

	t.Run("panic", func(t *testing.T) {
		t.Run("commit and rollback but preCommit panicked", func(t *testing.T) {
			logger := NewLogger()

			reports := make([]TxnFailureReport, 0)

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_PreCommitPanicked)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewSyncDataConn(2, logger, Fail_None)
				_, err = manager.getOrAdd("bar", func() (*SyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports = manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Equal(t, panicked, "preCommit panicked")

				switch r := err.Reason().(type) {
				case FailToPreCommitDataConn:
					assert.Len(t, r.Errors, 1)
					assert.Equal(t, r.Errors[0].Index, 0)
					assert.Equal(t, r.Errors[0].Name, "foo")

					switch rr := r.Errors[0].Err.Reason().(type) {
					case Panicked:
						assert.Equal(t, rr.Phase, PanicInPreCommit)
						assert.Equal(t, rr.Name, "foo")
						assert.Equal(t, rr.Payload, "preCommit panicked")
						assert.Contains(t, rr.Stack, "goroutine ")
					default:
						assert.Fail(t, err.Error())
					}
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Equal(t, panicked, "preCommit panicked")
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"SyncDataConn#New 2",
				"SyncDataConn#PreCommit 1 panicked",
				"SyncDataConn#Rollback 1",
				"SyncDataConn#Rollback 2",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:PreCommitFailure Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInPreCommit Name:foo Payload:preCommit panicked Stack:*****} file:panic.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"SyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:PreCommitFailure Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInPreCommit Name:foo Payload:preCommit panicked Stack:*****} file:panic.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"SyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback but isCommittted panicked", func(t *testing.T) {
			logger := NewLogger()

			reports := make([]TxnFailureReport, 0)

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_IsCommittedPanicked)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewSyncDataConn(2, logger, Fail_IsCommittedPanicked)
				_, err = manager.getOrAdd("bar", func() (*SyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports = manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Equal(t, panicked, "isCommitted panicked")

				switch r := err.Reason().(type) {
				case FailToCommitDataConn:
					assert.Equal(t, r.Errors[0].Index, 0)
					assert.Equal(t, r.Errors[0].Name, "foo")

					switch rr := r.Errors[0].Err.Reason().(type) {
					case Panicked:
						assert.Equal(t, rr.Phase, PanicInIsCommitted)
						assert.Equal(t, rr.Name, "foo")
						assert.Equal(t, rr.Payload, "isCommitted panicked")
						assert.Contains(t, rr.Stack, "goroutine ")
					default:
						assert.Fail(t, err.Error())
					}
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Equal(t, panicked, "isCommitted panicked")
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"SyncDataConn#New 2",
				"SyncDataConn#PreCommit 1",
				"SyncDataConn#PreCommit 2",
				"SyncDataConn#IsCommitted 1 panicked",
				"SyncDataConn#IsCommitted 1 panicked",
				"SyncDataConn#Rollback 1",
				"SyncDataConn#IsCommitted 2 panicked",
				"SyncDataConn#Rollback 2",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInIsCommitted Name:foo Payload:isCommitted panicked Stack:*****} file:panic.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInIsCommitted Name:foo Payload:isCommitted panicked Stack:*****} file:panic.go line:***}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInIsCommitted Name:bar Payload:isCommitted panicked Stack:*****} file:panic.go line:***}}}]",
				"SyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInIsCommitted Name:foo Payload:isCommitted panicked Stack:*****} file:panic.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInIsCommitted Name:foo Payload:isCommitted panicked Stack:*****} file:panic.go line:***}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInIsCommitted Name:bar Payload:isCommitted panicked Stack:*****} file:panic.go line:***}}}]",
				"SyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback but preCommit failed and isCommittted panicked", func(t *testing.T) {
			logger := NewLogger()

			reports := make([]TxnFailureReport, 0)

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_PreCommit)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewSyncDataConn(2, logger, Fail_IsCommittedPanicked)
				_, err = manager.getOrAdd("bar", func() (*SyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports = manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Nil(t, panicked)

				switch r := err.Reason().(type) {
				case FailToPreCommitDataConn:
					assert.Equal(t, r.Errors[0].Index, 0)
					assert.Equal(t, r.Errors[0].Name, "foo")
					assert.Equal(t, r.Errors[0].Err.Reason(), "zzz")
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Equal(t, panicked, "isCommitted panicked")
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"SyncDataConn#New 2",
				"SyncDataConn#PreCommit 1 failed",
				"SyncDataConn#Rollback 1",
				"SyncDataConn#IsCommitted 2 panicked",
				"SyncDataConn#Rollback 2",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:PreCommitFailure Err:github.com/sttk/errs.Err {reason:zzz file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInIsCommitted Name:bar Payload:isCommitted panicked Stack:*****} file:panic.go line:***}}}]",
				"SyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:PreCommitFailure Err:github.com/sttk/errs.Err {reason:zzz file:test-doubles_test.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInIsCommitted Name:bar Payload:isCommitted panicked Stack:*****} file:panic.go line:***}}}]",
				"SyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback but commit panicked", func(t *testing.T) {
			logger := NewLogger()

			reports := make([]TxnFailureReport, 0)

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_CommitPanicked)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewSyncDataConn(2, logger, Fail_None)
				_, err = manager.getOrAdd("bar", func() (*SyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports = manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Equal(t, panicked, "commit panicked")

				switch r := err.Reason().(type) {
				case FailToCommitDataConn:
					assert.Len(t, r.Errors, 1)
					assert.Equal(t, r.Errors[0].Index, 0)
					assert.Equal(t, r.Errors[0].Name, "foo")

					switch rr := r.Errors[0].Err.Reason().(type) {
					case Panicked:
						assert.Equal(t, rr.Phase, PanicInCommit)
						assert.Equal(t, rr.Name, "foo")
						assert.Equal(t, rr.Payload, "commit panicked")
						assert.Contains(t, rr.Stack, "goroutine ")
					default:
						assert.Fail(t, err.Error())
					}
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Equal(t, panicked, "commit panicked")
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"SyncDataConn#New 2",
				"SyncDataConn#PreCommit 1",
				"SyncDataConn#PreCommit 2",
				"SyncDataConn#Commit 1 panicked",
				"SyncDataConn#Rollback 1",
				"SyncDataConn#Rollback 2",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInCommit Name:foo Payload:commit panicked Stack:*****} file:panic.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"SyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:CommitFailure Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInCommit Name:foo Payload:commit panicked Stack:*****} file:panic.go line:***}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"SyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback but postCommit panicked", func(t *testing.T) {
			logger := NewLogger()

			reports := make([]TxnFailureReport, 0)

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_PostCommitPanicked)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewSyncDataConn(2, logger, Fail_None)
				_, err = manager.getOrAdd("bar", func() (*SyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports = manager.newTxnFailureReports(errs.Ok())

				var panicked any
				err, panicked = manager.commit(reports)
				assert.Equal(t, panicked, "postCommit panicked")

				switch r := err.Reason().(type) {
				case FailToPostCommitDataConn:
					assert.Len(t, r.Errors, 1)
					assert.Equal(t, r.Errors[0].Index, 0)
					assert.Equal(t, r.Errors[0].Name, "foo")

					switch rr := r.Errors[0].Err.Reason().(type) {
					case Panicked:
						assert.Equal(t, rr.Phase, PanicInPostCommit)
						assert.Equal(t, rr.Name, "foo")
						assert.Equal(t, rr.Payload, "postCommit panicked")
						assert.Contains(t, rr.Stack, "goroutine ")
					default:
						assert.Fail(t, err.Error())
					}
				default:
					assert.Fail(t, err.Error())
				}

				panicked = manager.rollback(reports, panicked)
				assert.Equal(t, panicked, "postCommit panicked")
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"SyncDataConn#New 2",
				"SyncDataConn#PreCommit 1",
				"SyncDataConn#PreCommit 2",
				"SyncDataConn#Commit 1",
				"SyncDataConn#Commit 2",
				"SyncDataConn#PostCommit 1 panicked",
				"SyncDataConn#PostCommit 2",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInPostCommit Name:foo Payload:postCommit panicked Stack:*****} file:panic.go line:***}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"SyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:PostCommitFailure Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInPostCommit Name:foo Payload:postCommit panicked Stack:*****} file:panic.go line:***}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:NoneByCommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:NoneByNotRolledBack Err:github.com/sttk/errs.Err {}}}]",
				"SyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback but rollback panicked", func(t *testing.T) {
			logger := NewLogger()

			reports := make([]TxnFailureReport, 0)

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_RollbackPanicked)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewSyncDataConn(2, logger, Fail_RollbackPanicked)
				_, err = manager.getOrAdd("bar", func() (*SyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports = manager.newTxnFailureReports(errs.Ok())

				var panicked any
				panicked = manager.rollback(reports, panicked)
				assert.Equal(t, panicked, "rollback panicked")
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"SyncDataConn#New 2",
				"SyncDataConn#Rollback 1 panicked",
				"SyncDataConn#Rollback 2 panicked",
				"SyncDataConn#OnTxnFailure 1",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:RollbackFailure Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInRollback Name:foo Payload:rollback panicked Stack:*****} file:panic.go line:***}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:RollbackFailure Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInRollback Name:bar Payload:rollback panicked Stack:*****} file:panic.go line:***}}}]",
				"SyncDataConn#OnTxnFailure 2",
				"TxnFailureReport=[{DataConnName:foo DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:RollbackFailure Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInRollback Name:foo Payload:rollback panicked Stack:*****} file:panic.go line:***}}} {DataConnName:bar DataConnType:*sabi.SyncDataConn Cause:{State:NoneByUncommitted Err:github.com/sttk/errs.Err {}} Rollback:{State:RollbackFailure Err:github.com/sttk/errs.Err {reason:github.com/sttk/sabi.Panicked{Phase:PanicInRollback Name:bar Payload:rollback panicked Stack:*****} file:panic.go line:***}}}]",
				"SyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback but onTxnFailure panicked", func(t *testing.T) {
			logger := NewLogger()

			reports := make([]TxnFailureReport, 0)

			func() {
				manager := newDataConnManager()
				defer manager.close()

				conn1 := NewSyncDataConn(1, logger, Fail_OnTxnFailurePanicked)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewSyncDataConn(2, logger, Fail_OnTxnFailurePanicked)
				_, err = manager.getOrAdd("bar", func() (*SyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				reports = manager.newTxnFailureReports(errs.Ok())

				var panicked any
				panicked = manager.rollback(reports, panicked)
				assert.Equal(t, panicked, "onTxnFailure panicked")
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"SyncDataConn#New 2",
				"SyncDataConn#Rollback 1",
				"SyncDataConn#Rollback 2",
				"SyncDataConn#OnTxnFailure 1 panicked",
				"SyncDataConn#OnTxnFailure 2 panicked",
				"SyncDataConn#Close 2",
				"SyncDataConn#Close 1",
			})
		})

		t.Run("commit and rollback but close panicked", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()

				conn1 := NewSyncDataConn(1, logger, Fail_ClosePanicked)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewSyncDataConn(2, logger, Fail_ClosePanicked)
				_, err = manager.getOrAdd("bar", func() (*SyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				panicked := manager.close()
				assert.Equal(t, panicked, "close panicked")

				manager.abend()
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"SyncDataConn#New 2",
				"SyncDataConn#Close 2 panicked",
				"SyncDataConn#Close 1 panicked",
			})
		})

		t.Run("commit and rollback but abend panicked", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataConnManager()

				conn1 := NewSyncDataConn(1, logger, Fail_AbendPanicked)
				_, err := manager.getOrAdd("foo", func() (*SyncDataConn, errs.Err) {
					return conn1, errs.Ok()
				})
				assert.True(t, err.IsOk())

				conn2 := NewSyncDataConn(2, logger, Fail_AbendPanicked)
				_, err = manager.getOrAdd("bar", func() (*SyncDataConn, errs.Err) {
					return conn2, errs.Ok()
				})
				assert.True(t, err.IsOk())

				manager.abend()
			}()

			assert.Equal(t, logger.LogsWithBlackOutLineNo(), []string{
				"SyncDataConn#New 1",
				"SyncDataConn#New 2",
				"SyncDataConn#Abend 2 panicked",
				"SyncDataConn#Abend 1 panicked",
			})
		})
	})
}
