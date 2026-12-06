package sabi

import (
	"fmt"
	"time"

	"github.com/sttk/errs"
)

type Fail int

const (
	Fail_None = iota
	Fail_Setup
	Fail_SetupPanicked
	Fail_CloseDsPanicked
	Fail_CreateDataConn
	Fail_CreateDataConnButNull

	Fail_PreCommit
	Fail_Commit
	Fail_PostCommit
	Fail_Rollback

	Fail_PreCommitPanicked
	Fail_IsCommittedPanicked
	Fail_CommitPanicked
	Fail_PostCommitPanicked
	Fail_RollbackPanicked
	Fail_OnTxnFailurePanicked
	Fail_ClosePanicked
	Fail_AbendPanicked

	Fail_PreCommitBecomeCommitted
)

type SyncDataConn struct {
	id        int8
	committed bool
	fail      Fail
	logger    *Logger
}

func NewSyncDataConn(id int8, logger *Logger, fail Fail) *SyncDataConn {
	logger.PushBack(fmt.Sprintf("SyncDataConn#New %d", id))
	return &SyncDataConn{
		id:        id,
		committed: false,
		fail:      fail,
		logger:    logger,
	}
}

func (conn *SyncDataConn) Commit(ag *AsyncGroup) errs.Err {
	if conn.fail == Fail_Commit {
		conn.logger.PushBack(fmt.Sprintf("SyncDataConn#Commit %d failed", conn.id))
		return errs.New("ZZZ")
	} else if conn.fail == Fail_CommitPanicked {
		conn.logger.PushBack(fmt.Sprintf("SyncDataConn#Commit %d panicked", conn.id))
		panic("commit panicked")
	}
	conn.committed = true
	conn.logger.PushBack(fmt.Sprintf("SyncDataConn#Commit %d", conn.id))
	return errs.Ok()
}

func (conn *SyncDataConn) PreCommit(ag *AsyncGroup) errs.Err {
	if conn.fail == Fail_PreCommit {
		conn.logger.PushBack(fmt.Sprintf("SyncDataConn#PreCommit %d failed", conn.id))
		return errs.New("zzz")
	} else if conn.fail == Fail_PreCommitPanicked {
		conn.logger.PushBack(fmt.Sprintf("SyncDataConn#PreCommit %d panicked", conn.id))
		panic("preCommit panicked")
	}
	conn.logger.PushBack(fmt.Sprintf("SyncDataConn#PreCommit %d", conn.id))
	if conn.fail == Fail_PreCommitBecomeCommitted {
		conn.committed = true
	}
	return errs.Ok()
}

func (conn *SyncDataConn) PostCommit(ag *AsyncGroup) errs.Err {
	if conn.fail == Fail_PostCommit {
		conn.logger.PushBack(fmt.Sprintf("SyncDataConn#PostCommit %d failed", conn.id))
		return errs.New("!!!")
	} else if conn.fail == Fail_PostCommitPanicked {
		conn.logger.PushBack(fmt.Sprintf("SyncDataConn#PostCommit %d panicked", conn.id))
		panic("postCommit panicked")
	}
	conn.logger.PushBack(fmt.Sprintf("SyncDataConn#PostCommit %d", conn.id))
	return errs.Ok()
}

func (conn *SyncDataConn) IsCommitted() bool {
	if conn.fail == Fail_IsCommittedPanicked {
		conn.logger.PushBack(fmt.Sprintf("SyncDataConn#IsCommitted %d panicked", conn.id))
		panic("isCommitted panicked")
	}
	return conn.committed
}

func (conn *SyncDataConn) Rollback(ag *AsyncGroup) errs.Err {
	if conn.fail == Fail_Rollback {
		conn.logger.PushBack(fmt.Sprintf("SyncDataConn#Rollback %d failed", conn.id))
		return errs.New("???")
	} else if conn.fail == Fail_RollbackPanicked {
		conn.logger.PushBack(fmt.Sprintf("SyncDataConn#Rollback %d panicked", conn.id))
		panic("rollback panicked")
	}
	conn.logger.PushBack(fmt.Sprintf("SyncDataConn#Rollback %d", conn.id))
	return errs.Ok()
}

func (conn *SyncDataConn) OnTxnFailure(ag *AsyncGroup, reports []TxnFailureReport) {
	if conn.fail == Fail_OnTxnFailurePanicked {
		conn.logger.PushBack(fmt.Sprintf("SyncDataConn#OnTxnFailure %d panicked", conn.id))
		panic("onTxnFailure panicked")
	}
	conn.logger.PushBack(
		fmt.Sprintf("SyncDataConn#OnTxnFailure %d", conn.id),
		fmt.Sprintf("TxnFailureReport=%s", printTxnFailureReports(reports)),
	)
}

func (conn *SyncDataConn) Close() {
	if conn.fail == Fail_ClosePanicked {
		conn.logger.PushBack(fmt.Sprintf("SyncDataConn#Close %d panicked", conn.id))
		panic("close panicked")
	}
	conn.logger.PushBack(fmt.Sprintf("SyncDataConn#Close %d", conn.id))
}

func (conn *SyncDataConn) Abend() {
	if conn.fail == Fail_AbendPanicked {
		conn.logger.PushBack(fmt.Sprintf("SyncDataConn#Abend %d panicked", conn.id))
		panic("abend panicked")
	}
	conn.logger.PushBack(fmt.Sprintf("SyncDataConn#Abend %d", conn.id))
}

type AsyncDataConn struct {
	id        int8
	committed bool
	fail      Fail
	logger    *Logger
}

func NewAsyncDataConn(id int8, logger *Logger, fail Fail) *AsyncDataConn {
	logger.PushBack(fmt.Sprintf("AsyncDataConn#New %d", id))
	return &AsyncDataConn{
		id:        id,
		committed: false,
		fail:      fail,
		logger:    logger,
	}
}

func (conn *AsyncDataConn) Commit(ag *AsyncGroup) errs.Err {
	ag.Add(func() errs.Err {
		time.Sleep(100 * time.Millisecond)
		if conn.fail == Fail_Commit {
			conn.logger.PushBack(fmt.Sprintf("AsyncDataConn#Commit %d failed", conn.id))
			return errs.New("YYY")
		} else if conn.fail == Fail_CommitPanicked {
			conn.logger.PushBack(fmt.Sprintf("AsyncDataConn#Commit %d panicked", conn.id))
			panic("commit panicked")
		}
		conn.committed = true
		conn.logger.PushBack(fmt.Sprintf("AsyncDataConn#Commit %d", conn.id))
		return errs.Ok()
	})
	return errs.Ok()
}

func (conn *AsyncDataConn) PreCommit(ag *AsyncGroup) errs.Err {
	ag.Add(func() errs.Err {
		time.Sleep(100 * time.Millisecond)
		if conn.fail == Fail_PreCommit {
			conn.logger.PushBack(fmt.Sprintf("AsyncDataConn#PreCommit %d failed", conn.id))
			return errs.New("yyy")
		} else if conn.fail == Fail_PreCommitPanicked {
			conn.logger.PushBack(fmt.Sprintf("AsyncDataConn#PreCommit %d panicked", conn.id))
			panic("preCommit panicked")
		}
		conn.logger.PushBack(fmt.Sprintf("AsyncDataConn#PreCommit %d", conn.id))
		if conn.fail == Fail_PreCommitBecomeCommitted {
			conn.committed = true
		}
		return errs.Ok()
	})
	return errs.Ok()
}

func (conn *AsyncDataConn) PostCommit(ag *AsyncGroup) errs.Err {
	ag.Add(func() errs.Err {
		time.Sleep(100 * time.Millisecond)
		if conn.fail == Fail_PostCommit {
			conn.logger.PushBack(fmt.Sprintf("AsyncDataConn#PostCommit %d failed", conn.id))
			return errs.New("!!!")
		} else if conn.fail == Fail_PostCommitPanicked {
			conn.logger.PushBack(fmt.Sprintf("AsyncDataConn#PostCommit %d panicked", conn.id))
			panic("preCommit panicked")
		}
		conn.logger.PushBack(fmt.Sprintf("AsyncDataConn#PostCommit %d", conn.id))
		return errs.Ok()
	})
	return errs.Ok()
}

func (conn *AsyncDataConn) IsCommitted() bool {
	if conn.fail == Fail_IsCommittedPanicked {
		conn.logger.PushBack(fmt.Sprintf("AsyncDataConn#IsCommitted %d panicked", conn.id))
		panic("isCommitted panicked")
	}
	return conn.committed
}

func (conn *AsyncDataConn) Rollback(ag *AsyncGroup) errs.Err {
	ag.Add(func() errs.Err {
		time.Sleep(100 * time.Millisecond)
		if conn.fail == Fail_Rollback {
			conn.logger.PushBack(fmt.Sprintf("AsyncDataConn#Rollback %d failed", conn.id))
			return errs.New("???")
		} else if conn.fail == Fail_RollbackPanicked {
			conn.logger.PushBack(fmt.Sprintf("AsyncDataConn#Rollback %d panicked", conn.id))
			panic("rollback panicked")
		}
		conn.logger.PushBack(fmt.Sprintf("AsyncDataConn#Rollback %d", conn.id))
		return errs.Ok()
	})
	return errs.Ok()
}

func (conn *AsyncDataConn) OnTxnFailure(ag *AsyncGroup, reports []TxnFailureReport) {
	ag.Add(func() errs.Err {
		time.Sleep(100 * time.Millisecond)
		if conn.fail == Fail_OnTxnFailurePanicked {
			conn.logger.PushBack(fmt.Sprintf("AsyncDataConn#OnTxnFailure %d panicked", conn.id))
			panic("onTxnFailure panicked")
		}
		conn.logger.PushBack(
			fmt.Sprintf("AsyncDataConn#OnTxnFailure %d", conn.id),
			fmt.Sprintf("TxnFailureReport=%s", printTxnFailureReports(reports)),
		)
		return errs.Ok()
	})
}

func (conn *AsyncDataConn) Close() {
	time.Sleep(100 * time.Millisecond)
	if conn.fail == Fail_ClosePanicked {
		conn.logger.PushBack(fmt.Sprintf("AsyncDataConn#Close %d panicked", conn.id))
		panic("close panicked")
	}
	conn.logger.PushBack(fmt.Sprintf("AsyncDataConn#Close %d", conn.id))
}

func (conn *AsyncDataConn) Abend() {
	if conn.fail == Fail_AbendPanicked {
		conn.logger.PushBack(fmt.Sprintf("AsyncDataConn#Abend %d panicked", conn.id))
		panic("abend panicked")
	}
	conn.logger.PushBack(fmt.Sprintf("AsyncDataConn#Abend %d", conn.id))
}

type NoCommitDataConn struct {
	id     int8
	fail   Fail
	logger *Logger
}

func NewNoCommitDataConn(id int8, logger *Logger, fail Fail) *NoCommitDataConn {
	return &NoCommitDataConn{
		id:     id,
		fail:   fail,
		logger: logger,
	}
}

func (conn *NoCommitDataConn) Commit(ag *AsyncGroup) errs.Err {
	conn.logger.PushBack(fmt.Sprintf("NoCommitDataConn#Commit %d", conn.id))
	return errs.Ok()
}

func (conn *NoCommitDataConn) PreCommit(ag *AsyncGroup) errs.Err {
	conn.logger.PushBack(fmt.Sprintf("NoCommitDataConn#PreCommit %d", conn.id))
	return errs.Ok()
}

func (conn *NoCommitDataConn) PostCommit(ag *AsyncGroup) errs.Err {
	conn.logger.PushBack(fmt.Sprintf("NoCommitDataConn#PostCommit %d", conn.id))
	return errs.Ok()
}

func (conn *NoCommitDataConn) IsCommitted() bool {
	return false
}

func (conn *NoCommitDataConn) Rollback(ag *AsyncGroup) errs.Err {
	conn.logger.PushBack(fmt.Sprintf("NoCommitDataConn#Rollback %d", conn.id))
	return errs.Ok()
}

func (conn *NoCommitDataConn) OnTxnFailure(ag *AsyncGroup, reports []TxnFailureReport) {
	conn.logger.PushBack(fmt.Sprintf("NoCommitDataConn#OnTxnFailure %d", conn.id))
	conn.logger.PushBack(fmt.Sprintf("TxnFailureReport=%s", printTxnFailureReports(reports)))
}

func (conn *NoCommitDataConn) Close() {
	conn.logger.PushBack(fmt.Sprintf("NoCommitDataConn#Close %d", conn.id))
}

func (conn *NoCommitDataConn) Abend() {
	conn.logger.PushBack(fmt.Sprintf("NoCommitDataConn#Abend %d", conn.id))
}

type SyncDataSrc struct {
	id     int8
	fail   Fail
	logger *Logger
}

func NewSyncDataSrc(id int8, logger *Logger, fail Fail) *SyncDataSrc {
	logger.PushBack(fmt.Sprintf("SyncDataSrc#New %d", id))
	return &SyncDataSrc{id: id, logger: logger, fail: fail}
}

func (ds *SyncDataSrc) Setup(ag *AsyncGroup) errs.Err {
	if ds.fail == Fail_Setup {
		ds.logger.PushBack(fmt.Sprintf("SyncDataSrc#Setup %d failed", ds.id))
		return errs.New("XXX")
	} else if ds.fail == Fail_SetupPanicked {
		ds.logger.PushBack(fmt.Sprintf("SyncDataSrc#Setup %d panicked", ds.id))
		panic("setup panicked")
	}
	ds.logger.PushBack(fmt.Sprintf("SyncDataSrc#Setup %d", ds.id))
	return errs.Ok()
}

func (ds *SyncDataSrc) Close() {
	if ds.fail == Fail_CloseDsPanicked {
		ds.logger.PushBack(fmt.Sprintf("SyncDataSrc#Close %d panicked", ds.id))
		panic("close panicked")
	}
	ds.logger.PushBack(fmt.Sprintf("SyncDataSrc#Close %d", ds.id))
}

func (ds *SyncDataSrc) CreateDataConn() (DataConn, errs.Err) {
	if ds.fail == Fail_CreateDataConn {
		ds.logger.PushBack(fmt.Sprintf("SyncDataSrc#CreateDataConn %d failed", ds.id))
		return nil, errs.New("eeee")
	} else if ds.fail == Fail_CreateDataConnButNull {
		ds.logger.PushBack(fmt.Sprintf("SyncDataSrc#CreateDataConn %d but nil", ds.id))
		return nil, errs.Ok()
	}
	ds.logger.PushBack(fmt.Sprintf("SyncDataSrc#CreateDataConn %d", ds.id))
	return NewSyncDataConn(ds.id, ds.logger, ds.fail), errs.Ok()
}

type AsyncDataSrc struct {
	id     int8
	fail   Fail
	logger *Logger
	wait   time.Duration
}

func NewAsyncDataSrc(id int8, logger *Logger, fail Fail) *AsyncDataSrc {
	logger.PushBack(fmt.Sprintf("AsyncDataSrc#New %d", id))
	return &AsyncDataSrc{id: id, logger: logger, fail: fail}
}

func (ds *AsyncDataSrc) Setup(ag *AsyncGroup) errs.Err {
	ag.Add(func() errs.Err {
		time.Sleep(ds.wait)
		if ds.fail == Fail_Setup {
			ds.logger.PushBack(fmt.Sprintf("AsyncDataSrc#Setup %d failed", ds.id))
			return errs.New("XXX")
		} else if ds.fail == Fail_SetupPanicked {
			ds.logger.PushBack(fmt.Sprintf("AsyncDataSrc#Setup %d panicked", ds.id))
			panic("setup panicked")
		}
		ds.logger.PushBack(fmt.Sprintf("AsyncDataSrc#Setup %d", ds.id))
		return errs.Ok()
	})
	return errs.Ok()
}

func (ds *AsyncDataSrc) Close() {
	ds.logger.PushBack(fmt.Sprintf("AsyncDataSrc#Close %d", ds.id))
}

func (ds *AsyncDataSrc) CreateDataConn() (DataConn, errs.Err) {
	if ds.fail == Fail_CreateDataConn {
		ds.logger.PushBack(fmt.Sprintf("AsyncDataSrc#CreateDataConn %d failed", ds.id))
		return nil, errs.New("eeee")
	}
	ds.logger.PushBack(fmt.Sprintf("AsyncDataSrc#CreateDataConn %d", ds.id))
	return NewAsyncDataConn(ds.id, ds.logger, ds.fail), errs.Ok()
}

type NilConnDataSrc struct {
	id     int8
	logger *Logger
}

func NewNilConnDataSrc(id int8, logger *Logger) *NilConnDataSrc {
	logger.PushBack(fmt.Sprintf("NilConnDataSrc#New %d", id))
	return &NilConnDataSrc{id: id, logger: logger}
}

func (ds *NilConnDataSrc) Setup(ag *AsyncGroup) errs.Err {
	ds.logger.PushBack(fmt.Sprintf("NilConnDataSrc#Setup %d", ds.id))
	return errs.Ok()
}

func (ds *NilConnDataSrc) Close() {
	ds.logger.PushBack(fmt.Sprintf("NilConnDataSrc#Close %d", ds.id))
}

func (ds *NilConnDataSrc) CreateDataConn() (DataConn, errs.Err) {
	ds.logger.PushBack(fmt.Sprintf("NilConnDataSrc#CreateDataConn %d", ds.id))
	return nil, errs.Ok()
}

type GettingDataAcc struct {
	*DataAcc
}

func (da *GettingDataAcc) GetText() (string, errs.Err) {
	_, err := da.GetDataConn[*SyncDataConn]("foo")
	if err.IsNotOk() {
		return "", err
	}
	// getting a text
	return "hello", errs.Ok()
}

type SettingDataAcc struct {
	*DataAcc
}

func (da *SettingDataAcc) SetText(s string) errs.Err {
	_, err := da.GetDataConn[*SyncDataConn]("bar")
	if err.IsNotOk() {
		return err
	}
	// setting a text
	return errs.Ok()
}

type NestingDataAcc struct {
	*DataAcc
}

func (da *NestingDataAcc) RunNest() errs.Err {
	return da.Run(HogeLogic)
}

func (da *NestingDataAcc) StartRunEndNest() errs.Err {
	return da.Start().Run(HogeLogic).End()
}

func (da *NestingDataAcc) FailToCastNest() errs.Err {
	return da.Run(func(data FailToCastData) errs.Err {
		return errs.Ok()
	})
}

var NewHogeDataHub = NewDataHub(func(da *DataAcc) any {
	return &struct {
		GettingDataAcc
		SettingDataAcc
		NestingDataAcc
	}{
		GettingDataAcc: GettingDataAcc{DataAcc: da},
		SettingDataAcc: SettingDataAcc{DataAcc: da},
		NestingDataAcc: NestingDataAcc{DataAcc: da},
	}
})

type HogeData interface {
	GetText() (string, errs.Err)
	SetText(s string) errs.Err
}

func HogeLogic(data HogeData) errs.Err {
	text, err := data.GetText()
	if err.IsNotOk() {
		return err
	}
	return data.SetText(text)
}

type FailToCastData interface {
	GetData() (string, errs.Err)
}

type FugaData interface {
	RunNest() errs.Err
	StartRunEndNest() errs.Err
	FailToCastNest() errs.Err
}

func FugaLogic(data FugaData) errs.Err {
	return data.RunNest()
}

func FugaFugaLogic(data FugaData) errs.Err {
	return data.StartRunEndNest()
}

func FugaFugaFugaLogic(data FugaData) errs.Err {
	return data.FailToCastNest()
}
