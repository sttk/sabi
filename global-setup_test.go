package sabi

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/sttk/errs"
)

func ResetGlobals() {
	globalDataSrcsFixed.Store(false)
	globalDataSrcManager.close()
	globalDataSrcManager.isAbnormal = false
}

func TestGlobals(t *testing.T) {
	t.Run("setup with no ds", func(t *testing.T) {
		ResetGlobals()
		defer ResetGlobals()

		assert.Len(t, globalDataSrcManager.listUnready, 0)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.False(t, globalDataSrcsFixed.Load())

		func() {
			err := Setup()
			defer Shutdown()
			assert.True(t, err.IsOk())

			assert.Len(t, globalDataSrcManager.listUnready, 0)
			assert.Len(t, globalDataSrcManager.listReady, 0)
			assert.False(t, globalDataSrcManager.local)
			assert.False(t, globalDataSrcManager.isAbnormal)
			assert.True(t, globalDataSrcsFixed.Load())
		}()

		assert.Len(t, globalDataSrcManager.listUnready, 0)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.True(t, globalDataSrcsFixed.Load())
	})

	t.Run("Uses and Setup, and ok", func(t *testing.T) {
		ResetGlobals()
		defer ResetGlobals()

		logger := NewLogger()

		assert.Len(t, globalDataSrcManager.listUnready, 0)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.False(t, globalDataSrcsFixed.Load())

		ds1 := NewSyncDataSrc(1, logger, Fail_None)
		Uses("ds1", ds1)

		assert.Len(t, globalDataSrcManager.listUnready, 1)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.False(t, globalDataSrcsFixed.Load())

		ds2 := NewSyncDataSrc(2, logger, Fail_None)
		Uses("ds2", ds2)

		assert.Len(t, globalDataSrcManager.listUnready, 2)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.False(t, globalDataSrcsFixed.Load())

		func() {
			err := Setup()
			defer Shutdown()
			assert.True(t, err.IsOk())

			assert.Len(t, globalDataSrcManager.listUnready, 0)
			assert.Len(t, globalDataSrcManager.listReady, 2)
			assert.False(t, globalDataSrcManager.local)
			assert.False(t, globalDataSrcManager.isAbnormal)
			assert.True(t, globalDataSrcsFixed.Load())
		}()

		assert.Len(t, globalDataSrcManager.listUnready, 0)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.True(t, globalDataSrcsFixed.Load())

		assert.Equal(t, logger.Logs(), []string{
			"SyncDataSrc#New 1",
			"SyncDataSrc#New 2",
			"SyncDataSrc#Setup 1",
			"SyncDataSrc#Setup 2",
			"SyncDataSrc#Close 2",
			"SyncDataSrc#Close 1",
		})
	})

	t.Run("Uses and SetupWithOrder", func(t *testing.T) {
		ResetGlobals()
		defer ResetGlobals()

		logger := NewLogger()

		assert.Len(t, globalDataSrcManager.listUnready, 0)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.False(t, globalDataSrcsFixed.Load())

		ds1 := NewSyncDataSrc(1, logger, Fail_None)
		Uses("ds1", ds1)

		assert.Len(t, globalDataSrcManager.listUnready, 1)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.False(t, globalDataSrcsFixed.Load())

		ds2 := NewSyncDataSrc(2, logger, Fail_None)
		Uses("ds2", ds2)

		assert.Len(t, globalDataSrcManager.listUnready, 2)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.False(t, globalDataSrcsFixed.Load())

		func() {
			err := SetupWithOrder("ds2", "ds1")
			defer Shutdown()
			assert.True(t, err.IsOk())

			assert.Len(t, globalDataSrcManager.listUnready, 0)
			assert.Len(t, globalDataSrcManager.listReady, 2)
			assert.False(t, globalDataSrcManager.local)
			assert.False(t, globalDataSrcManager.isAbnormal)
			assert.True(t, globalDataSrcsFixed.Load())
		}()

		assert.Len(t, globalDataSrcManager.listUnready, 0)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.True(t, globalDataSrcsFixed.Load())

		assert.Equal(t, logger.Logs(), []string{
			"SyncDataSrc#New 1",
			"SyncDataSrc#New 2",
			"SyncDataSrc#Setup 2",
			"SyncDataSrc#Setup 1",
			"SyncDataSrc#Close 1",
			"SyncDataSrc#Close 2",
		})
	})

	t.Run("Uses but already fixed by Setup", func(t *testing.T) {
		ResetGlobals()
		defer ResetGlobals()

		logger := NewLogger()

		ds1 := NewSyncDataSrc(1, logger, Fail_None)
		Uses("ds1", ds1)

		assert.Len(t, globalDataSrcManager.listUnready, 1)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.False(t, globalDataSrcsFixed.Load())

		err := Setup()
		assert.True(t, err.IsOk())

		assert.Len(t, globalDataSrcManager.listUnready, 0)
		assert.Len(t, globalDataSrcManager.listReady, 1)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.True(t, globalDataSrcsFixed.Load())

		ds2 := NewSyncDataSrc(2, logger, Fail_None)
		Uses("ds2", ds2)

		assert.Len(t, globalDataSrcManager.listUnready, 0)
		assert.Len(t, globalDataSrcManager.listReady, 1)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.True(t, globalDataSrcsFixed.Load())

		Shutdown()

		assert.Len(t, globalDataSrcManager.listUnready, 0)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.True(t, globalDataSrcsFixed.Load())
	})

	t.Run("Uses but already fixed by SetupWithOrder", func(t *testing.T) {
		ResetGlobals()
		defer ResetGlobals()

		logger := NewLogger()

		ds1 := NewSyncDataSrc(1, logger, Fail_None)
		Uses("foo", ds1)

		assert.Len(t, globalDataSrcManager.listUnready, 1)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.False(t, globalDataSrcsFixed.Load())

		err := SetupWithOrder("bar", "foo")
		assert.True(t, err.IsOk())

		assert.Len(t, globalDataSrcManager.listUnready, 0)
		assert.Len(t, globalDataSrcManager.listReady, 1)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.True(t, globalDataSrcsFixed.Load())

		ds2 := NewSyncDataSrc(1, logger, Fail_None)
		Uses("foo", ds2)

		assert.Len(t, globalDataSrcManager.listUnready, 0)
		assert.Len(t, globalDataSrcManager.listReady, 1)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.True(t, globalDataSrcsFixed.Load())

		Shutdown()

		assert.Len(t, globalDataSrcManager.listUnready, 0)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.True(t, globalDataSrcsFixed.Load())
	})

	t.Run("Setup but fail", func(t *testing.T) {
		ResetGlobals()
		defer ResetGlobals()

		logger := NewLogger()

		assert.Len(t, globalDataSrcManager.listUnready, 0)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.False(t, globalDataSrcsFixed.Load())

		ds1 := NewSyncDataSrc(1, logger, Fail_None)
		Uses("ds1", ds1)

		assert.Len(t, globalDataSrcManager.listUnready, 1)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.False(t, globalDataSrcsFixed.Load())

		ds2 := NewSyncDataSrc(2, logger, Fail_Setup)
		Uses("ds2", ds2)

		assert.Len(t, globalDataSrcManager.listUnready, 2)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.False(t, globalDataSrcsFixed.Load())

		ds3 := NewSyncDataSrc(3, logger, Fail_Setup)
		Uses("ds3", ds3)

		assert.Len(t, globalDataSrcManager.listUnready, 3)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.False(t, globalDataSrcsFixed.Load())

		func() {
			err := Setup()
			defer Shutdown()
			assert.True(t, err.IsNotOk())

			switch rsn := err.Reason().(type) {
			case FailToSetupGlobalDataSrcs:
				assert.Len(t, rsn.Errors, 1)
				assert.Equal(t, rsn.Errors[0].Index, 1)
				assert.Equal(t, rsn.Errors[0].Name, "ds2")
				assert.Equal(t, rsn.Errors[0].Err.Reason(), "XXX")
			default:
				assert.Fail(t, err.Error())
			}

			assert.Len(t, globalDataSrcManager.listUnready, 0)
			assert.Len(t, globalDataSrcManager.listReady, 0)
			assert.False(t, globalDataSrcManager.local)
			assert.False(t, globalDataSrcManager.isAbnormal)
			assert.True(t, globalDataSrcsFixed.Load())
		}()

		assert.Len(t, globalDataSrcManager.listUnready, 0)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.True(t, globalDataSrcsFixed.Load())

		func() {
			err := Setup()
			defer Shutdown()
			switch err.Reason().(type) {
			case AlreadySetupGlobalDataSrcs:
			default:
				panic(err)
			}
		}()

		assert.Equal(t, logger.Logs(), []string{
			"SyncDataSrc#New 1",
			"SyncDataSrc#New 2",
			"SyncDataSrc#New 3",
			"SyncDataSrc#Setup 1",
			"SyncDataSrc#Setup 2 failed",
			"SyncDataSrc#Close 2",
			"SyncDataSrc#Close 1",
		})
	})

	t.Run("SetupWithOrder but fail", func(t *testing.T) {
		ResetGlobals()
		defer ResetGlobals()

		logger := NewLogger()

		assert.Len(t, globalDataSrcManager.listUnready, 0)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.False(t, globalDataSrcsFixed.Load())

		ds1 := NewSyncDataSrc(1, logger, Fail_None)
		Uses("ds1", ds1)

		assert.Len(t, globalDataSrcManager.listUnready, 1)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.False(t, globalDataSrcsFixed.Load())

		ds2 := NewSyncDataSrc(2, logger, Fail_Setup)
		Uses("ds2", ds2)

		assert.Len(t, globalDataSrcManager.listUnready, 2)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.False(t, globalDataSrcsFixed.Load())

		ds3 := NewSyncDataSrc(3, logger, Fail_None)
		Uses("ds3", ds3)

		assert.Len(t, globalDataSrcManager.listUnready, 3)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.False(t, globalDataSrcsFixed.Load())

		func() {
			err := SetupWithOrder("ds3", "ds2", "ds1")
			defer Shutdown()
			assert.True(t, err.IsNotOk())

			switch rsn := err.Reason().(type) {
			case FailToSetupGlobalDataSrcs:
				assert.Len(t, rsn.Errors, 1)
				assert.Equal(t, rsn.Errors[0].Index, 1)
				assert.Equal(t, rsn.Errors[0].Name, "ds2")
				assert.Equal(t, rsn.Errors[0].Err.Reason(), "XXX")
			default:
				assert.Fail(t, err.Error())
			}

			assert.Len(t, globalDataSrcManager.listUnready, 0)
			assert.Len(t, globalDataSrcManager.listReady, 0)
			assert.False(t, globalDataSrcManager.local)
			assert.False(t, globalDataSrcManager.isAbnormal)
			assert.True(t, globalDataSrcsFixed.Load())
		}()

		assert.Len(t, globalDataSrcManager.listUnready, 0)
		assert.Len(t, globalDataSrcManager.listReady, 0)
		assert.False(t, globalDataSrcManager.local)
		assert.False(t, globalDataSrcManager.isAbnormal)
		assert.True(t, globalDataSrcsFixed.Load())

		func() {
			err := SetupWithOrder("ds3", "ds2", "ds1")
			defer Shutdown()
			switch err.Reason().(type) {
			case AlreadySetupGlobalDataSrcs:
			default:
				panic(err)
			}
		}()

		assert.Equal(t, logger.Logs(), []string{
			"SyncDataSrc#New 1",
			"SyncDataSrc#New 2",
			"SyncDataSrc#New 3",
			"SyncDataSrc#Setup 3",
			"SyncDataSrc#Setup 2 failed",
			"SyncDataSrc#Close 2",
			"SyncDataSrc#Close 3",
		})
	})

	t.Run("using global and local ds", func(t *testing.T) {
		ResetGlobals()
		defer ResetGlobals()

		logger := NewLogger()

		ds1 := NewSyncDataSrc(1, logger, Fail_None)
		ds2 := NewSyncDataSrc(2, logger, Fail_None)
		Uses("ds1", ds1)
		Uses("ds2", ds2)

		func() {
			err := Setup()
			defer Shutdown()
			assert.True(t, err.IsOk())

			func() {
				hub := NewDataHub(func(da *DataAcc) any {
					return da
				})
				runner := NewLogicRunner(hub)
				defer runner.Close()

				ds3 := NewSyncDataSrc(3, logger, Fail_None)
				ds4 := NewSyncDataSrc(4, logger, Fail_None)
				runner.Uses("ds3", ds3)
				runner.Uses("ds4", ds4)

				err := runner.
					Run(func(data *DataAcc) errs.Err {
						_, err := data.GetDataConn[*SyncDataConn]("ds1")
						assert.True(t, err.IsOk())
						_, err = data.GetDataConn[*SyncDataConn]("ds3")
						assert.True(t, err.IsOk())
						return errs.Ok()
					})
				assert.True(t, err.IsOk())
			}()

			func() {
				hub := NewDataHub(func(da *DataAcc) any {
					return da
				})
				runner := NewLogicRunner(hub)
				defer runner.Close()

				ds5 := NewSyncDataSrc(5, logger, Fail_None)
				ds6 := NewSyncDataSrc(6, logger, Fail_None)
				runner.Uses("ds5", ds5)
				runner.Uses("ds6", ds6)

				err := runner.
					Run(func(data *DataAcc) errs.Err {
						_, err := data.GetDataConn[*SyncDataConn]("ds1")
						assert.True(t, err.IsOk())
						_, err = data.GetDataConn[*SyncDataConn]("ds2")
						assert.True(t, err.IsOk())
						_, err = data.GetDataConn[*SyncDataConn]("ds5")
						assert.True(t, err.IsOk())
						_, err = data.GetDataConn[*SyncDataConn]("ds3")
						assert.Equal(t, blackOutLineNo(err.Error()), "github.com/sttk/errs.Err {reason:github.com/sttk/sabi.NoDataSrcToCreateDataConn{Name:ds3 TypeName:*sabi.SyncDataConn} file:data-acc.go line:***}")
						_, err = data.GetDataConn[*SyncDataConn]("ds4")
						assert.Equal(t, blackOutLineNo(err.Error()), "github.com/sttk/errs.Err {reason:github.com/sttk/sabi.NoDataSrcToCreateDataConn{Name:ds4 TypeName:*sabi.SyncDataConn} file:data-acc.go line:***}")
						return errs.Ok()
					})
				assert.True(t, err.IsOk())
			}()
		}()

		assert.Equal(t, logger.Logs(), []string{
			"SyncDataSrc#New 1",
			"SyncDataSrc#New 2",
			"SyncDataSrc#Setup 1",
			"SyncDataSrc#Setup 2",
			"SyncDataSrc#New 3",
			"SyncDataSrc#New 4",
			"SyncDataSrc#Setup 3",
			"SyncDataSrc#Setup 4",
			"SyncDataSrc#CreateDataConn 1",
			"SyncDataConn#New 1",
			"SyncDataSrc#CreateDataConn 3",
			"SyncDataConn#New 3",
			"SyncDataConn#Close 3",
			"SyncDataConn#Close 1",
			"SyncDataSrc#Close 4",
			"SyncDataSrc#Close 3",
			"SyncDataSrc#New 5",
			"SyncDataSrc#New 6",
			"SyncDataSrc#Setup 5",
			"SyncDataSrc#Setup 6",
			"SyncDataSrc#CreateDataConn 1",
			"SyncDataConn#New 1",
			"SyncDataSrc#CreateDataConn 2",
			"SyncDataConn#New 2",
			"SyncDataSrc#CreateDataConn 5",
			"SyncDataConn#New 5",
			"SyncDataConn#Close 5",
			"SyncDataConn#Close 2",
			"SyncDataConn#Close 1",
			"SyncDataSrc#Close 6",
			"SyncDataSrc#Close 5",
			"SyncDataSrc#Close 2",
			"SyncDataSrc#Close 1",
		})
	})

	t.Run("panic: Setup but DataSrc#Setup panicked", func(t *testing.T) {
		ResetGlobals()
		defer ResetGlobals()

		logger := NewLogger()

		ds1 := NewSyncDataSrc(1, logger, Fail_SetupPanicked)
		Uses("ds1", ds1)

		func() {
			defer func() {
				panicked := recover()
				assert.Equal(t, panicked, "setup panicked")
			}()

			err := Setup()
			defer Shutdown()
			assert.True(t, err.IsOk())
		}()

		assert.Equal(t, logger.Logs(), []string{
			"SyncDataSrc#New 1",
			"SyncDataSrc#Setup 1 panicked",
			"SyncDataSrc#Close 1",
		})
	})

	t.Run("panic: SetupWithOrder but DataSrc#Setup panicked", func(t *testing.T) {
		ResetGlobals()
		defer ResetGlobals()

		logger := NewLogger()

		ds1 := NewSyncDataSrc(1, logger, Fail_SetupPanicked)
		Uses("ds1", ds1)

		func() {
			defer func() {
				panicked := recover()
				assert.Equal(t, panicked, "setup panicked")
			}()

			err := SetupWithOrder("ds2", "ds1")
			defer Shutdown()
			assert.True(t, err.IsOk())
		}()

		assert.Equal(t, logger.Logs(), []string{
			"SyncDataSrc#New 1",
			"SyncDataSrc#Setup 1 panicked",
			"SyncDataSrc#Close 1",
		})
	})

	t.Run("panic: Shutdown but DataSrc#Close panicked", func(t *testing.T) {
		ResetGlobals()
		defer ResetGlobals()

		logger := NewLogger()

		ds1 := NewSyncDataSrc(1, logger, Fail_CloseDsPanicked)
		ds2 := NewSyncDataSrc(2, logger, Fail_CloseDsPanicked)
		Uses("ds1", ds1)
		Uses("ds2", ds2)

		func() {
			defer func() {
				panicked := recover()
				assert.Equal(t, panicked, "close panicked")
			}()

			err := Setup()
			defer Shutdown()
			assert.True(t, err.IsOk())
		}()

		assert.Equal(t, logger.Logs(), []string{
			"SyncDataSrc#New 1",
			"SyncDataSrc#New 2",
			"SyncDataSrc#Setup 1",
			"SyncDataSrc#Setup 2",
			"SyncDataSrc#Close 2 panicked",
			"SyncDataSrc#Close 1 panicked",
		})
	})
}
