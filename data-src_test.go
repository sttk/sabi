package sabi

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDataSrc(t *testing.T) {
	t.Run("new", func(t *testing.T) {
		manager := newDataSrcManager(true)
		assert.True(t, manager.local)
		assert.False(t, manager.isAbnormal)
		assert.Len(t, manager.listUnready, 0)
		assert.Len(t, manager.listReady, 0)

		manager = newDataSrcManager(false)
		assert.False(t, manager.local)
		assert.False(t, manager.isAbnormal)
		assert.Len(t, manager.listUnready, 0)
		assert.Len(t, manager.listReady, 0)
	})

	t.Run("add", func(t *testing.T) {
		logger := NewLogger()

		func() {
			manager := newDataSrcManager(true)
			defer func() {
				panicked := manager.close()
				assert.Nil(t, panicked)
			}()

			ds1 := NewSyncDataSrc(1, logger, Fail_None)
			manager.add("foo", ds1)

			assert.True(t, manager.local)
			assert.False(t, manager.isAbnormal)
			assert.Len(t, manager.listUnready, 1)
			assert.Len(t, manager.listReady, 0)

			assert.Equal(t, manager.listUnready[0].name, "foo")

			ds2 := NewAsyncDataSrc(2, logger, Fail_None)
			manager.add("bar", ds2)

			assert.True(t, manager.local)
			assert.False(t, manager.isAbnormal)
			assert.Len(t, manager.listUnready, 2)
			assert.Len(t, manager.listReady, 0)

			assert.Equal(t, manager.listUnready[0].name, "foo")
			assert.Equal(t, manager.listUnready[1].name, "bar")
		}()

		assert.Equal(t, logger.Logs(), []string{
			"SyncDataSrc#New 1",
			"AsyncDataSrc#New 2",
		})
	})

	t.Run("don't add if abnormal state", func(t *testing.T) {
		logger := NewLogger()

		func() {
			manager := newDataSrcManager(true)
			defer func() {
				panicked := manager.close()
				assert.Nil(t, panicked)
			}()

			manager.isAbnormal = true

			ds1 := NewSyncDataSrc(1, logger, Fail_None)
			manager.add("foo", ds1)

			assert.True(t, manager.local)
			assert.True(t, manager.isAbnormal)
			assert.Len(t, manager.listUnready, 0)
			assert.Len(t, manager.listReady, 0)

			ds2 := NewAsyncDataSrc(2, logger, Fail_None)
			manager.add("bar", ds2)

			assert.True(t, manager.local)
			assert.True(t, manager.isAbnormal)
			assert.Len(t, manager.listUnready, 0)
			assert.Len(t, manager.listReady, 0)
		}()
	})

	t.Run("remove", func(t *testing.T) {
		logger := NewLogger()

		func() {
			manager := newDataSrcManager(true)
			defer func() {
				// to see Close logs by remove
				//panicked := manager.close()
				//assert.Nil(t, panicked)
			}()

			ds1 := NewSyncDataSrc(1, logger, Fail_None)
			manager.add("foo", ds1)

			ds2 := NewAsyncDataSrc(2, logger, Fail_None)
			manager.add("bar", ds2)

			errors, panicked := manager.setup()
			assert.Len(t, errors, 0)
			assert.Nil(t, panicked)

			ds3 := NewSyncDataSrc(3, logger, Fail_None)
			manager.add("baz", ds3)

			ds4 := NewAsyncDataSrc(4, logger, Fail_None)
			manager.add("qux", ds4)

			assert.True(t, manager.local)
			assert.False(t, manager.isAbnormal)
			assert.Len(t, manager.listUnready, 2)
			assert.Len(t, manager.listReady, 2)

			panicked = manager.remove("baz")
			assert.Nil(t, panicked)

			assert.True(t, manager.local)
			assert.False(t, manager.isAbnormal)
			assert.Len(t, manager.listUnready, 1)
			assert.Len(t, manager.listReady, 2)

			panicked = manager.remove("foo")
			assert.Nil(t, panicked)

			assert.True(t, manager.local)
			assert.False(t, manager.isAbnormal)
			assert.Len(t, manager.listUnready, 1)
			assert.Len(t, manager.listReady, 1)

			panicked = manager.remove("xxx") // A non-existent DataSrc
			assert.Nil(t, panicked)

			assert.True(t, manager.local)
			assert.False(t, manager.isAbnormal)
			assert.Len(t, manager.listUnready, 1)
			assert.Len(t, manager.listReady, 1)

			panicked = manager.remove("qux")
			assert.Nil(t, panicked)

			assert.True(t, manager.local)
			assert.False(t, manager.isAbnormal)
			assert.Len(t, manager.listUnready, 0)
			assert.Len(t, manager.listReady, 1)

			panicked = manager.remove("bar")
			assert.Nil(t, panicked)

			assert.True(t, manager.local)
			assert.False(t, manager.isAbnormal)
			assert.Len(t, manager.listUnready, 0)
			assert.Len(t, manager.listReady, 0)
		}()

		assert.Equal(t, logger.Logs(), []string{
			"SyncDataSrc#New 1",
			"AsyncDataSrc#New 2",
			"SyncDataSrc#Setup 1",
			"AsyncDataSrc#Setup 2",
			"SyncDataSrc#New 3",
			"AsyncDataSrc#New 4",
			"SyncDataSrc#Close 1",
			"AsyncDataSrc#Close 2",
		})
	})

	t.Run("remove after fail to setup", func(t *testing.T) {
		logger := NewLogger()

		func() {
			manager := newDataSrcManager(true)
			defer func() {
				assert.Nil(t, manager.close())
			}()

			ds1 := NewSyncDataSrc(1, logger, Fail_None)
			manager.add("foo", ds1)

			ds2 := NewSyncDataSrc(2, logger, Fail_None)
			manager.add("foo", ds2)

			ds3 := NewSyncDataSrc(3, logger, Fail_Setup)
			manager.add("bar", ds3)

			errors, panicked := manager.setup()
			assert.Len(t, errors, 1)
			assert.Nil(t, panicked)

			assert.True(t, manager.local)
			assert.False(t, manager.isAbnormal)
			assert.Len(t, manager.listUnready, 3)
			assert.Equal(t, manager.listUnready[0].name, "foo")
			assert.Equal(t, manager.listUnready[0].ds, ds1)
			assert.Equal(t, manager.listUnready[1].name, "foo")
			assert.Nil(t, manager.listUnready[1].ds)
			assert.Equal(t, manager.listUnready[2].name, "bar")
			assert.Equal(t, manager.listUnready[2].ds, ds3)
			assert.Len(t, manager.listReady, 0)

			panicked = manager.remove("foo")
			assert.Nil(t, panicked)

			assert.True(t, manager.local)
			assert.False(t, manager.isAbnormal)
			assert.Len(t, manager.listUnready, 1)
			assert.Equal(t, manager.listUnready[0].name, "bar")
			assert.Equal(t, manager.listUnready[0].ds, ds3)
			assert.Len(t, manager.listReady, 0)
		}()
	})

	t.Run("remove but only close DataSrcs in the ready list", func(t *testing.T) {
		logger := NewLogger()

		func() {
			manager := newDataSrcManager(true)
			defer func() {
				panicked := manager.close()
				assert.Nil(t, panicked)
			}()

			ds1 := NewSyncDataSrc(1, logger, Fail_None)
			dsCont1 := dataSrcContainer{local: true, name: "foo", ds: ds1}
			manager.listUnready = append(manager.listUnready, dsCont1)

			ds2 := NewAsyncDataSrc(2, logger, Fail_None)
			dsCont2 := dataSrcContainer{local: true, name: "bar", ds: ds2}
			manager.listUnready = append(manager.listUnready, dsCont2)

			ds3 := NewSyncDataSrc(3, logger, Fail_None)
			dsCont3 := dataSrcContainer{local: true, name: "baz", ds: ds3}
			manager.listReady = append(manager.listReady, dsCont3)

			ds4 := NewAsyncDataSrc(4, logger, Fail_None)
			dsCont4 := dataSrcContainer{local: true, name: "qux", ds: ds4}
			manager.listReady = append(manager.listReady, dsCont4)

			assert.True(t, manager.local)
			assert.False(t, manager.isAbnormal)
			assert.Len(t, manager.listUnready, 2)
			assert.Len(t, manager.listReady, 2)

			assert.Nil(t, manager.remove("baz"))
			assert.Nil(t, manager.remove("foo"))
			assert.Nil(t, manager.remove("qux"))
			assert.Nil(t, manager.remove("bar"))
		}()

		assert.Equal(t, logger.Logs(), []string{
			"SyncDataSrc#New 1",
			"AsyncDataSrc#New 2",
			"SyncDataSrc#New 3",
			"AsyncDataSrc#New 4",
			"SyncDataSrc#Close 3",
			"AsyncDataSrc#Close 4",
		})
	})

	t.Run("close", func(t *testing.T) {
		logger := NewLogger()

		func() {
			manager := newDataSrcManager(true)
			defer func() {
				panicked := manager.close()
				assert.Nil(t, panicked)
			}()

			ds1 := NewSyncDataSrc(1, logger, Fail_None)
			manager.add("foo", ds1)

			ds2 := NewAsyncDataSrc(2, logger, Fail_None)
			manager.add("bar", ds2)

			errors, panicked := manager.setup()
			assert.Len(t, errors, 0)
			assert.Nil(t, panicked)

			ds3 := NewSyncDataSrc(3, logger, Fail_None)
			manager.add("baz", ds3)

			ds4 := NewAsyncDataSrc(4, logger, Fail_None)
			manager.add("qux", ds4)

			assert.True(t, manager.local)
			assert.False(t, manager.isAbnormal)
			assert.Len(t, manager.listUnready, 2)
			assert.Len(t, manager.listReady, 2)
		}()

		assert.Equal(t, logger.Logs(), []string{
			"SyncDataSrc#New 1",
			"AsyncDataSrc#New 2",
			"SyncDataSrc#Setup 1",
			"AsyncDataSrc#Setup 2",
			"SyncDataSrc#New 3",
			"AsyncDataSrc#New 4",
			"AsyncDataSrc#Close 2",
			"SyncDataSrc#Close 1",
		})
	})

	t.Run("utils", func(t *testing.T) {
		t.Run("copyDsReadyToMap", func(t *testing.T) {
			logger := NewLogger()

			contMap := make(map[string]dataSrcContainer)

			manager := newDataSrcManager(true)
			manager.copyDsReadyToMap(contMap)
			assert.Equal(t, len(contMap), 0)

			manager = newDataSrcManager(true)

			ds1 := NewSyncDataSrc(1, logger, Fail_None)
			manager.add("foo", ds1)

			errors, panicked := manager.setup()
			assert.Len(t, errors, 0)
			assert.Nil(t, panicked)

			assert.True(t, manager.local)
			assert.False(t, manager.isAbnormal)
			assert.Len(t, manager.listUnready, 0)
			assert.Len(t, manager.listReady, 1)

			manager.copyDsReadyToMap(contMap)
			assert.Equal(t, len(contMap), 1)

			assert.True(t, contMap["foo"].local)
			assert.Equal(t, contMap["foo"].name, "foo")
			assert.Equal(t, contMap["foo"].ds, ds1)

			manager = newDataSrcManager(false)

			ds2 := NewAsyncDataSrc(2, logger, Fail_None)
			ds3 := NewSyncDataSrc(3, logger, Fail_None)
			manager.add("bar", ds2)
			manager.add("baz", ds3)

			errors, panicked = manager.setup()
			assert.Len(t, errors, 0)
			assert.Nil(t, panicked)

			manager.copyDsReadyToMap(contMap)
			assert.Equal(t, len(contMap), 3)
			assert.True(t, contMap["foo"].local)
			assert.Equal(t, contMap["foo"].name, "foo")
			assert.Equal(t, contMap["foo"].ds, ds1)
			assert.False(t, contMap["bar"].local)
			assert.Equal(t, contMap["bar"].name, "bar")
			assert.Equal(t, contMap["bar"].ds, ds2)
			assert.False(t, contMap["baz"].local)
			assert.Equal(t, contMap["baz"].name, "baz")
			assert.Equal(t, contMap["baz"].ds, ds3)
		})

		t.Run("copyDsReadyToMap with add, remove and setup", func(t *testing.T) {
			logger := NewLogger()

			manager := newDataSrcManager(true)

			ds1 := NewSyncDataSrc(1, logger, Fail_None)
			manager.add("foo", ds1)

			ds2 := NewSyncDataSrc(2, logger, Fail_None)
			manager.add("bar", ds2)

			errors, panicked := manager.setup()
			assert.Len(t, errors, 0)
			assert.Nil(t, panicked)

			contMap := make(map[string]dataSrcContainer)
			manager.copyDsReadyToMap(contMap)
			assert.Equal(t, len(contMap), 2)
			assert.True(t, contMap["foo"].local)
			assert.Equal(t, contMap["foo"].name, "foo")
			assert.NotNil(t, contMap["foo"].ds)
			assert.True(t, contMap["bar"].local)
			assert.Equal(t, contMap["bar"].name, "bar")
			assert.NotNil(t, contMap["bar"].ds)

			assert.Nil(t, manager.remove("foo"))

			errors, panicked = manager.setup()
			assert.Len(t, errors, 0)
			assert.Nil(t, panicked)

			contMap = make(map[string]dataSrcContainer)
			manager.copyDsReadyToMap(contMap)
			assert.Equal(t, len(contMap), 1)
			assert.True(t, contMap["bar"].local)
			assert.Equal(t, contMap["bar"].name, "bar")
			assert.NotNil(t, contMap["bar"].ds)
		})
	})

	t.Run("setup", func(t *testing.T) {
		t.Run("setup no data src", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)
				defer func() {
					assert.Nil(t, manager.close())
				}()

				assert.True(t, manager.local)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setup()
				assert.Len(t, errors, 0)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 0)
			}()

			assert.Len(t, logger.Logs(), 0)
		})

		t.Run("setup and ok", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)
				defer func() {
					assert.Nil(t, manager.close())
				}()

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewAsyncDataSrc(2, logger, Fail_None)
				manager.add("bar", ds2)

				assert.True(t, manager.local)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setup()
				assert.Len(t, errors, 0)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 2)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"AsyncDataSrc#New 2",
				"SyncDataSrc#Setup 1",
				"AsyncDataSrc#Setup 2",
				"AsyncDataSrc#Close 2",
				"SyncDataSrc#Close 1",
			})
		})

		t.Run("setup but fail", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)
				defer func() {
					assert.Nil(t, manager.close())
				}()

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_Setup)
				manager.add("bar", ds2)

				ds3 := NewSyncDataSrc(3, logger, Fail_Setup)
				manager.add("bar", ds3)

				assert.True(t, manager.local)
				assert.Len(t, manager.listUnready, 3)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setup()
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.Len(t, manager.listUnready, 3)
				assert.Len(t, manager.listReady, 0)

				assert.Len(t, errors, 1)
				assert.Equal(t, errors[0].Index, 1)
				assert.Equal(t, errors[0].Name, "bar")
				assert.Equal(t, blackOutLineNo(errors[0].Err.Error()), "github.com/sttk/errs.Err {reason:XXX file:test-doubles_test.go line:***}")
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

		t.Run("setup but ds is nil", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)
				defer func() {
					assert.Nil(t, manager.close())
				}()

				manager.add("foo", nil)

				assert.True(t, manager.local)
				assert.Len(t, manager.listUnready, 1)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setup()
				assert.Len(t, errors, 0)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 0)
			}()

			assert.Len(t, logger.Logs(), 0)
		})

		t.Run("setup and contains duplicated names", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)
				defer func() {
					assert.Nil(t, manager.close())
				}()

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_None)
				manager.add("foo", ds2)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setup()
				assert.Len(t, errors, 0)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 1)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Close 1",
			})
		})

		t.Run("setup and contains no data src but another data src fail", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)
				defer func() {
					assert.Nil(t, manager.close())
				}()

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_None)
				manager.add("foo", ds2)

				ds3 := NewSyncDataSrc(3, logger, Fail_Setup)
				manager.add("bar", ds3)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 3)
				assert.Equal(t, manager.listUnready[0].name, "foo")
				assert.Equal(t, manager.listUnready[0].ds, ds1)
				assert.Equal(t, manager.listUnready[1].name, "foo")
				assert.Equal(t, manager.listUnready[1].ds, ds2)
				assert.Equal(t, manager.listUnready[2].name, "bar")
				assert.Equal(t, manager.listUnready[2].ds, ds3)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setup()
				assert.Nil(t, panicked)

				assert.Len(t, errors, 1)
				assert.Equal(t, errors[0].Index, 2)
				assert.Equal(t, errors[0].Name, "bar")
				assert.Equal(t, blackOutLineNo(errors[0].Err.Error()), "github.com/sttk/errs.Err {reason:XXX file:test-doubles_test.go line:***}")

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 3)
				assert.Equal(t, manager.listUnready[0].name, "foo")
				assert.Equal(t, manager.listUnready[0].ds, ds1)
				assert.Equal(t, manager.listUnready[1].name, "foo")
				assert.Nil(t, manager.listUnready[1].ds)
				assert.Equal(t, manager.listUnready[2].name, "bar")
				assert.Equal(t, manager.listUnready[2].ds, ds3)
				assert.Len(t, manager.listReady, 0)

				errors, panicked = manager.setup()
				assert.Nil(t, panicked)

				assert.Len(t, errors, 1)
				assert.Equal(t, errors[0].Index, 2)
				assert.Equal(t, errors[0].Name, "bar")
				assert.Equal(t, blackOutLineNo(errors[0].Err.Error()), "github.com/sttk/errs.Err {reason:XXX file:test-doubles_test.go line:***}")

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 3)
				assert.Equal(t, manager.listUnready[0].name, "foo")
				assert.Equal(t, manager.listUnready[0].ds, ds1)
				assert.Equal(t, manager.listUnready[1].name, "foo")
				assert.Nil(t, manager.listUnready[1].ds)
				assert.Equal(t, manager.listUnready[2].name, "bar")
				assert.Equal(t, manager.listUnready[2].ds, ds3)
				assert.Len(t, manager.listReady, 0)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#New 3",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Setup 3 failed",
				"SyncDataSrc#Close 3",
				"SyncDataSrc#Close 1",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Setup 3 failed",
				"SyncDataSrc#Close 3",
				"SyncDataSrc#Close 1",
			})
		})

		t.Run("setupWithOrder no data src", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)
				defer func() {
					assert.Nil(t, manager.close())
				}()

				assert.True(t, manager.local)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setupWithOrder([]string{"bar", "foo"})
				assert.Len(t, errors, 0)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 0)
			}()

			assert.Len(t, logger.Logs(), 0)
		})

		t.Run("setupWithOrder and ok", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)
				defer func() {
					assert.Nil(t, manager.close())
				}()

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_None)
				manager.add("bar", ds2)

				ds3 := NewSyncDataSrc(3, logger, Fail_None)
				manager.add("baz", ds3)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 3)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setupWithOrder([]string{"bar", "foo", "xxx"})
				assert.Empty(t, errors)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 3)

				assert.Len(t, errors, 0)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#New 3",
				"SyncDataSrc#Setup 2",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Setup 3",
				"SyncDataSrc#Close 3",
				"SyncDataSrc#Close 1",
				"SyncDataSrc#Close 2",
			})
		})

		t.Run("setupWithOrder and fail", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)
				defer func() {
					assert.Nil(t, manager.close())
				}()

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_Setup)
				manager.add("bar", ds2)

				ds3 := NewSyncDataSrc(3, logger, Fail_Setup)
				manager.add("baz", ds3)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 3)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setupWithOrder([]string{"foo", "bar"})
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 3)
				assert.Len(t, manager.listReady, 0)

				assert.Len(t, errors, 1)
				assert.Equal(t, errors[0].Index, 1)
				assert.Equal(t, errors[0].Name, "bar")
				assert.Equal(t, blackOutLineNo(errors[0].Err.Error()), "github.com/sttk/errs.Err {reason:XXX file:test-doubles_test.go line:***}")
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

		t.Run("setupWithOrder and contains duplicated name", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)
				defer func() {
					assert.Nil(t, manager.close())
				}()

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_None)
				manager.add("foo", ds2)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setupWithOrder([]string{"foo"})
				assert.Len(t, errors, 0)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 1)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Close 1",
			})
		})

		t.Run("setupWithOrder and contains no data src but another ds fail", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)
				defer func() {
					assert.Nil(t, manager.close())
				}()

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_None)
				manager.add("foo", ds2)

				ds3 := NewSyncDataSrc(3, logger, Fail_Setup)
				manager.add("bar", ds3)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 3)
				assert.Equal(t, manager.listUnready[0].name, "foo")
				assert.Equal(t, manager.listUnready[0].ds, ds1)
				assert.Equal(t, manager.listUnready[1].name, "foo")
				assert.Equal(t, manager.listUnready[1].ds, ds2)
				assert.Equal(t, manager.listUnready[2].name, "bar")
				assert.Equal(t, manager.listUnready[2].ds, ds3)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setupWithOrder([]string{"foo", "bar"})
				assert.Len(t, errors, 1)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 3)
				assert.Equal(t, manager.listUnready[0].name, "foo")
				assert.Equal(t, manager.listUnready[0].ds, ds1)
				assert.Equal(t, manager.listUnready[1].name, "foo")
				assert.Nil(t, manager.listUnready[1].ds)
				assert.Equal(t, manager.listUnready[2].name, "bar")
				assert.Equal(t, manager.listUnready[2].ds, ds3)
				assert.Len(t, manager.listReady, 0)

				errors, panicked = manager.setupWithOrder([]string{"foo", "bar"})
				assert.Len(t, errors, 1)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 3)
				assert.Equal(t, manager.listUnready[0].name, "foo")
				assert.Equal(t, manager.listUnready[0].ds, ds1)
				assert.Equal(t, manager.listUnready[1].name, "foo")
				assert.Nil(t, manager.listUnready[1].ds)
				assert.Equal(t, manager.listUnready[2].name, "bar")
				assert.Equal(t, manager.listUnready[2].ds, ds3)
				assert.Len(t, manager.listReady, 0)

				errors, panicked = manager.setupWithOrder([]string{"foo", "xxx", "bar"})
				assert.Len(t, errors, 1)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 3)
				assert.Equal(t, manager.listUnready[0].name, "foo")
				assert.Equal(t, manager.listUnready[0].ds, ds1)
				assert.Equal(t, manager.listUnready[1].name, "foo")
				assert.Nil(t, manager.listUnready[1].ds)
				assert.Equal(t, manager.listUnready[2].name, "bar")
				assert.Equal(t, manager.listUnready[2].ds, ds3)
				assert.Len(t, manager.listReady, 0)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#New 3",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Setup 3 failed",
				"SyncDataSrc#Close 3",
				"SyncDataSrc#Close 1",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Setup 3 failed",
				"SyncDataSrc#Close 3",
				"SyncDataSrc#Close 1",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Setup 3 failed",
				"SyncDataSrc#Close 3",
				"SyncDataSrc#Close 1",
			})
		})

		t.Run("setupWithOrder and args contains duplicatd names", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)
				defer func() {
					assert.Nil(t, manager.close())
				}()

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_None)
				manager.add("bar", ds2)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setupWithOrder([]string{"foo", "foo"})
				assert.Empty(t, errors)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 2)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Setup 2",
				"SyncDataSrc#Close 2",
				"SyncDataSrc#Close 1",
			})
		})

		t.Run("setupWithOrder and args contains duplicatd names (2)", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)
				defer func() {
					assert.Nil(t, manager.close())
				}()

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_None)
				manager.add("bar", ds2)

				ds3 := NewSyncDataSrc(3, logger, Fail_None)
				manager.add("baz", ds3)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 3)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setupWithOrder([]string{"baz", "baz", "foo"})
				assert.Empty(t, errors)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 3)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#New 3",
				"SyncDataSrc#Setup 3",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Setup 2",
				"SyncDataSrc#Close 2",
				"SyncDataSrc#Close 1",
				"SyncDataSrc#Close 3",
			})
		})

		t.Run("setupWithOrder but one of names is not used", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)
				defer func() {
					assert.Nil(t, manager.close())
				}()

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_None)
				manager.add("bar", ds2)

				ds3 := NewSyncDataSrc(3, logger, Fail_None)
				manager.add("baz", ds3)

				assert.True(t, manager.local)
				assert.Len(t, manager.listUnready, 3)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setupWithOrder([]string{"baz", "foo", "xxx"})
				assert.Len(t, errors, 0)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 3)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#New 3",
				"SyncDataSrc#Setup 3",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Setup 2",
				"SyncDataSrc#Close 2",
				"SyncDataSrc#Close 1",
				"SyncDataSrc#Close 3",
			})
		})

		t.Run("setupWithOrder but one of names is not used (2)", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)
				defer func() {
					assert.Nil(t, manager.close())
				}()

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_None)
				manager.add("bar", ds2)

				assert.True(t, manager.local)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setupWithOrder([]string{"bar", "xxx", "foo"})
				assert.Len(t, errors, 0)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 2)
			}()
		})

		t.Run("setup twice", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)

				defer func() {
					assert.Nil(t, manager.close())

					assert.True(t, manager.local)
					assert.False(t, manager.isAbnormal)
					assert.Len(t, manager.listUnready, 0)
					assert.Len(t, manager.listReady, 0)
				}()

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_None)
				manager.add("bar", ds2)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setup()
				assert.Len(t, errors, 0)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 2)

				ds3 := NewSyncDataSrc(3, logger, Fail_None)
				manager.add("baz", ds3)

				ds4 := NewSyncDataSrc(4, logger, Fail_None)
				manager.add("qux", ds4)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 2)

				errors, panicked = manager.setup()
				assert.Len(t, errors, 0)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 4)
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
				"SyncDataSrc#Close 4",
				"SyncDataSrc#Close 3",
				"SyncDataSrc#Close 2",
				"SyncDataSrc#Close 1",
			})
		})

		t.Run("setup twice even if DataSrc which has duplicate name is added", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)

				defer func() {
					assert.Nil(t, manager.close())

					assert.True(t, manager.local)
					assert.False(t, manager.isAbnormal)
					assert.Len(t, manager.listUnready, 0)
					assert.Len(t, manager.listReady, 0)
				}()

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_None)
				manager.add("bar", ds2)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setup()
				assert.Len(t, errors, 0)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 2)

				ds3 := NewSyncDataSrc(3, logger, Fail_None)
				manager.add("foo", ds3)

				ds4 := NewSyncDataSrc(4, logger, Fail_None)
				manager.add("qux", ds4)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 2)

				errors, panicked = manager.setup()
				assert.Len(t, errors, 0)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 3)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Setup 2",
				"SyncDataSrc#New 3",
				"SyncDataSrc#New 4",
				"SyncDataSrc#Setup 4",
				"SyncDataSrc#Close 4",
				"SyncDataSrc#Close 2",
				"SyncDataSrc#Close 1",
			})
		})

		t.Run("setup twice but failed", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)

				defer func() {
					assert.Nil(t, manager.close())

					assert.True(t, manager.local)
					assert.False(t, manager.isAbnormal)
					assert.Len(t, manager.listUnready, 0)
					assert.Len(t, manager.listReady, 0)
				}()

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_Setup)
				manager.add("bar", ds2)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setup()
				assert.Len(t, errors, 1)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked = manager.setup()
				assert.Len(t, errors, 1)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Setup 2 failed",
				"SyncDataSrc#Close 2",
				"SyncDataSrc#Close 1",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Setup 2 failed",
				"SyncDataSrc#Close 2",
				"SyncDataSrc#Close 1",
			})
		})

		t.Run("setup twice and remove ready ds", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_None)
				manager.add("bar", ds2)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setup()
				assert.Len(t, errors, 0)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 2)

				ds3 := NewSyncDataSrc(3, logger, Fail_None)
				manager.add("baz", ds3)

				ds4 := NewSyncDataSrc(4, logger, Fail_SetupPanicked)
				manager.add("qux", ds4)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 2)

				errors, panicked = manager.setup()
				assert.Len(t, errors, 1)
				assert.Equal(t, panicked, "setup panicked")

				// assert.Nil(t, manager.close())

				assert.True(t, manager.local)
				assert.True(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 0)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Setup 2",
				"SyncDataSrc#New 3",
				"SyncDataSrc#New 4",
				"SyncDataSrc#Setup 3",
				"SyncDataSrc#Setup 4 panicked",
				"SyncDataSrc#Close 4",
				"SyncDataSrc#Close 3",
				"SyncDataSrc#Close 2",
				"SyncDataSrc#Close 1",
			})
		})

		t.Run("setupWithOrder twice", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)

				defer func() {
					assert.Nil(t, manager.close())

					assert.True(t, manager.local)
					assert.False(t, manager.isAbnormal)
					assert.Len(t, manager.listUnready, 0)
					assert.Len(t, manager.listReady, 0)
				}()

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_None)
				manager.add("bar", ds2)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setupWithOrder([]string{"bar", "foo"})
				assert.Len(t, errors, 0)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 2)

				ds3 := NewSyncDataSrc(3, logger, Fail_None)
				manager.add("baz", ds3)

				ds4 := NewSyncDataSrc(4, logger, Fail_None)
				manager.add("qux", ds4)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 2)

				errors, panicked = manager.setupWithOrder([]string{"qux", "baz"})
				assert.Len(t, errors, 0)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 4)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#Setup 2",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#New 3",
				"SyncDataSrc#New 4",
				"SyncDataSrc#Setup 4",
				"SyncDataSrc#Setup 3",
				"SyncDataSrc#Close 3",
				"SyncDataSrc#Close 4",
				"SyncDataSrc#Close 1",
				"SyncDataSrc#Close 2",
			})
		})

		t.Run("setupWithOrder twice even if DataSrc which duplicate name is added", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)

				defer func() {
					assert.Nil(t, manager.close())

					assert.True(t, manager.local)
					assert.False(t, manager.isAbnormal)
					assert.Len(t, manager.listUnready, 0)
					assert.Len(t, manager.listReady, 0)
				}()

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_None)
				manager.add("bar", ds2)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setupWithOrder([]string{"bar", "foo"})
				assert.Len(t, errors, 0)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 2)

				ds3 := NewSyncDataSrc(3, logger, Fail_None)
				manager.add("foo", ds3)

				ds4 := NewSyncDataSrc(4, logger, Fail_None)
				manager.add("qux", ds4)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 2)

				errors, panicked = manager.setupWithOrder([]string{"qux", "baz"})
				assert.Len(t, errors, 0)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 3)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#Setup 2",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#New 3",
				"SyncDataSrc#New 4",
				"SyncDataSrc#Setup 4",
				"SyncDataSrc#Close 4",
				"SyncDataSrc#Close 1",
				"SyncDataSrc#Close 2",
			})
		})

		t.Run("setupWithOrder twice but failed", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)

				defer func() {
					assert.Nil(t, manager.close())

					assert.True(t, manager.local)
					assert.False(t, manager.isAbnormal)
					assert.Len(t, manager.listUnready, 0)
					assert.Len(t, manager.listReady, 0)
				}()

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_Setup)
				manager.add("bar", ds2)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setupWithOrder([]string{"bar", "foo"})
				assert.Len(t, errors, 1)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked = manager.setupWithOrder([]string{"foo", "bar"})
				assert.Len(t, errors, 1)
				assert.Nil(t, panicked)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#Setup 2 failed",
				"SyncDataSrc#Close 2",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Setup 2 failed",
				"SyncDataSrc#Close 2",
				"SyncDataSrc#Close 1",
			})
		})

		t.Run("setupWithOrder twice and remove ready ds", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_None)
				manager.add("bar", ds2)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setupWithOrder([]string{"bar", "foo"})
				assert.Len(t, errors, 0)
				assert.Nil(t, panicked)

				ds3 := NewSyncDataSrc(3, logger, Fail_None)
				manager.add("baz", ds3)

				ds4 := NewSyncDataSrc(4, logger, Fail_SetupPanicked)
				manager.add("qux", ds4)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 2)

				errors, panicked = manager.setupWithOrder([]string{"baz", "qux"})
				assert.Len(t, errors, 1)
				assert.Equal(t, panicked, "setup panicked")

				//manager.close()

				assert.True(t, manager.local)
				assert.True(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 0)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#Setup 2",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#New 3",
				"SyncDataSrc#New 4",
				"SyncDataSrc#Setup 3",
				"SyncDataSrc#Setup 4 panicked",
				"SyncDataSrc#Close 4",
				"SyncDataSrc#Close 3",
				"SyncDataSrc#Close 1",
				"SyncDataSrc#Close 2",
			})
		})

		t.Run("skip nil index in setupWithOrder", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)

				ds1 := NewSyncDataSrc(1, logger, Fail_SetupPanicked)
				manager.add("a", ds1)

				// "x" is not registered, so orderedIndexes becomes [invalid, 0].
				// closeOnFatal receives [0:2) = [invalid, 0].
				errors, panicked := manager.setupWithOrder([]string{"x", "a"})
				assert.Len(t, errors, 1)
				assert.Equal(t, panicked, "setup panicked")

				assert.True(t, manager.local)
				assert.True(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 0)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#Setup 1 panicked",
				"SyncDataSrc#Close 1",
			})
		})

		t.Run("setup and contains no ds but another ds panicked", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)

				ds1 := NewSyncDataSrc(1, logger, Fail_None)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_None)
				manager.add("foo", ds2)

				ds3 := NewSyncDataSrc(3, logger, Fail_Setup)
				manager.add("bar", ds3)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 3)
				assert.Equal(t, manager.listUnready[0].name, "foo")
				assert.Equal(t, manager.listUnready[0].ds, ds1)
				assert.Equal(t, manager.listUnready[1].name, "foo")
				assert.Equal(t, manager.listUnready[1].ds, ds2)
				assert.Equal(t, manager.listUnready[2].name, "bar")
				assert.Equal(t, manager.listUnready[2].ds, ds3)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setup()
				assert.Nil(t, panicked)

				assert.Len(t, errors, 1)
				assert.Equal(t, errors[0].Index, 2)
				assert.Equal(t, errors[0].Name, "bar")
				assert.Equal(t, blackOutLineNo(errors[0].Err.Error()), "github.com/sttk/errs.Err {reason:XXX file:test-doubles_test.go line:***}")

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 3)
				assert.Equal(t, manager.listUnready[0].name, "foo")
				assert.Equal(t, manager.listUnready[0].ds, ds1)
				assert.Equal(t, manager.listUnready[1].name, "foo")
				assert.Nil(t, manager.listUnready[1].ds)
				assert.Equal(t, manager.listUnready[2].name, "bar")
				assert.Equal(t, manager.listUnready[2].ds, ds3)
				assert.Len(t, manager.listReady, 0)

				manager.listUnready[2].ds.(*SyncDataSrc).fail = Fail_SetupPanicked

				errors, panicked = manager.setup()
				assert.Len(t, errors, 1)
				assert.Equal(t, panicked, "setup panicked")

				assert.True(t, manager.local)
				assert.True(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 0)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#New 3",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Setup 3 failed",
				"SyncDataSrc#Close 3",
				"SyncDataSrc#Close 1",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Setup 3 panicked",
				"SyncDataSrc#Close 3",
				"SyncDataSrc#Close 1",
			})
		})
	})

	t.Run("panic", func(t *testing.T) {
		t.Run("remove but close panicked", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)

				ds1 := NewSyncDataSrc(1, logger, Fail_CloseDsPanicked)
				dsConn1 := dataSrcContainer{local: true, name: "foo", ds: ds1}
				manager.listReady = append(manager.listReady, dsConn1)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 1)

				panicked := manager.remove("foo")

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 0)

				assert.Equal(t, panicked, "close panicked")
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#Close 1 panicked",
			})
		})

		t.Run("close but panicked", func(t *testing.T) {
			logger := NewLogger()

			manager := newDataSrcManager(true)

			ds1 := NewSyncDataSrc(1, logger, Fail_CloseDsPanicked)
			dsConn1 := dataSrcContainer{local: true, name: "foo", ds: ds1}
			manager.listReady = append(manager.listReady, dsConn1)

			ds2 := NewSyncDataSrc(2, logger, Fail_None)
			dsConn2 := dataSrcContainer{local: true, name: "bar", ds: ds2}
			manager.listReady = append(manager.listReady, dsConn2)

			panicked := manager.close()
			assert.Equal(t, panicked, "close panicked")

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#Close 2",
				"SyncDataSrc#Close 1 panicked",
			})
		})

		t.Run("setup but panicked", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)

				ds1 := NewSyncDataSrc(1, logger, Fail_SetupPanicked)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_None)
				manager.add("bar", ds2)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setup()
				assert.Len(t, errors, 1)
				assert.Equal(t, panicked, "setup panicked")

				assert.True(t, manager.local)
				assert.True(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 0)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#Setup 1 panicked",
				"SyncDataSrc#Close 1",
			})
		})

		t.Run("setup panicked and close panicekd", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)

				ds1 := NewSyncDataSrc(1, logger, Fail_CloseDsPanicked)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_SetupPanicked)
				manager.add("bar", ds2)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setup()
				assert.Len(t, errors, 1)
				assert.Equal(t, panicked, "setup panicked")

				assert.True(t, manager.local)
				assert.True(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 0)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Setup 2 panicked",
				"SyncDataSrc#Close 2",
				"SyncDataSrc#Close 1 panicked",
			})
		})

		t.Run("setup failed and close panicekd", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)

				ds1 := NewSyncDataSrc(1, logger, Fail_CloseDsPanicked)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_CloseDsPanicked)
				manager.add("bar", ds2)

				ds3 := NewSyncDataSrc(3, logger, Fail_Setup)
				manager.add("baz", ds3)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 3)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setup()
				assert.Len(t, errors, 1)
				assert.Equal(t, panicked, "close panicked")

				assert.True(t, manager.local)
				assert.True(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 0)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#New 3",
				"SyncDataSrc#Setup 1",
				"SyncDataSrc#Setup 2",
				"SyncDataSrc#Setup 3 failed",
				"SyncDataSrc#Close 3",
				"SyncDataSrc#Close 2 panicked",
				"SyncDataSrc#Close 1 panicked",
			})
		})

		t.Run("setupWithOrder but panicked", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)

				ds1 := NewSyncDataSrc(1, logger, Fail_SetupPanicked)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_None)
				manager.add("bar", ds2)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setupWithOrder([]string{"bar"})
				assert.Len(t, errors, 1)
				assert.Equal(t, panicked, "setup panicked")

				assert.True(t, manager.local)
				assert.True(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 0)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#Setup 2",
				"SyncDataSrc#Setup 1 panicked",
				"SyncDataSrc#Close 1",
				"SyncDataSrc#Close 2",
			})
		})

		t.Run("setupWithOrder but setup and close panicked", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)

				ds1 := NewSyncDataSrc(1, logger, Fail_SetupPanicked)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_CloseDsPanicked)
				manager.add("bar", ds2)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 2)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setupWithOrder([]string{"bar"})
				assert.Len(t, errors, 1)
				assert.Equal(t, panicked, "setup panicked")

				assert.True(t, manager.local)
				assert.True(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 0)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#Setup 2",
				"SyncDataSrc#Setup 1 panicked",
				"SyncDataSrc#Close 1",
				"SyncDataSrc#Close 2 panicked",
			})
		})

		t.Run("setupWithOrder but setup failed and close panicked", func(t *testing.T) {
			logger := NewLogger()

			func() {
				manager := newDataSrcManager(true)

				ds1 := NewSyncDataSrc(1, logger, Fail_Setup)
				manager.add("foo", ds1)

				ds2 := NewSyncDataSrc(2, logger, Fail_CloseDsPanicked)
				manager.add("bar", ds2)

				ds3 := NewSyncDataSrc(3, logger, Fail_CloseDsPanicked)
				manager.add("baz", ds3)

				assert.True(t, manager.local)
				assert.False(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 3)
				assert.Len(t, manager.listReady, 0)

				errors, panicked := manager.setupWithOrder([]string{"bar", "baz"})
				assert.Len(t, errors, 1)
				assert.Equal(t, panicked, "close panicked")

				assert.True(t, manager.local)
				assert.True(t, manager.isAbnormal)
				assert.Len(t, manager.listUnready, 0)
				assert.Len(t, manager.listReady, 0)
			}()

			assert.Equal(t, logger.Logs(), []string{
				"SyncDataSrc#New 1",
				"SyncDataSrc#New 2",
				"SyncDataSrc#New 3",
				"SyncDataSrc#Setup 2",
				"SyncDataSrc#Setup 3",
				"SyncDataSrc#Setup 1 failed",
				"SyncDataSrc#Close 1",
				"SyncDataSrc#Close 3 panicked",
				"SyncDataSrc#Close 2 panicked",
			})
		})
	})
}
