// Copyright (C) 2023-2026 Takayuki Sato. All Rights Reserved.
// This program is free software under MIT License.
// See the file LICENSE in this distribution for more details.

package sabi

import (
	"slices"

	"github.com/sttk/errs"
)

type /* error reasons */ (
	// FailToPreCommitDataConn represents an error reason indicating that one or more
	// data connections failed during their pre-commit phase. It wraps a list of
	// individual connection errors that occurred, allowing the caller to inspect
	// which connections encountered issues and what the underlying errors were before
	// the actual commit was attempted.
	FailToPreCommitDataConn struct {
		// Errors is a slice of ErrEntry containing connection errors that occurred
		// during pre-commit.
		Errors []ErrEntry
	}

	// FailToCommitDataConn represents an error reason indicating that one or more
	// data connections failed during their commit phase. It contains a list of
	// errors from the failed connections, which is useful for diagnosing failures that
	// happened while finalizing the transactions on those connections.
	FailToCommitDataConn struct {
		// Errors is a slice of ErrEntry containing connection errors that occurred
		// during commit.
		Errors []ErrEntry
	}

	// FailToPostCommitDataConn represents an error reason indicating that one or more
	// data connections failed during their post-commit phase. This phase runs after
	// a successful commit, so this error implies that while the transaction was committed
	// successfully, subsequent cleanup or follow-up operations on the connections failed.
	// It contains a list of individual connection errors for diagnosis.
	FailToPostCommitDataConn struct {
		// Errors is a slice of ErrEntry containing connection errors that occurred
		// during post-commit.
		Errors []ErrEntry
	}

	// FailToCastDataConn represents an error reason indicating that a data connection was
	// successfully retrieved, but could not be type-cast to the specific implementation
	// expected by the caller.
	FailToCastDataConn struct {
		// Name is the registered name of the data connection.
		Name string
		// FromTypeName is the actual type name of the retrieved connection.
		FromTypeName string
		// ToTypeName is the expected type name that the connection failed to cast to.
		ToTypeName string
	}
)

// DataConn is an interface representing a database or external resource connection
// that participates in transaction management. It defines methods for managing the
// lifecycle of a transaction (pre-commit, commit, post-commit, rollback) as well as
// handling transaction failures and resource cleanup.
type DataConn interface {
	// Commit finalizes the changes made during the transaction. It receives an
	// AsyncGroup pointer to allow asynchronous execution of the commit operation.
	// It returns an error if the commit fails.
	Commit(ag *AsyncGroup) errs.Err

	// PreCommit performs preparation tasks before the actual commit is executed.
	// It receives an AsyncGroup pointer for asynchronous execution and returns
	// an error if the preparation fails.
	PreCommit(ag *AsyncGroup) errs.Err

	// PostCommit executes operations after the commit has completed successfully.
	// It receives an AsyncGroup pointer for asynchronous execution and returns
	// an error if post-commit operations fail.
	PostCommit(ag *AsyncGroup) errs.Err

	// IsCommitted returns a boolean indicating whether the transaction on this
	// connection has been successfully committed.
	IsCommitted() bool

	// Rollback aborts the changes made during the transaction, restoring the database
	// or resource to its state before the transaction began. It receives an
	// AsyncGroup pointer to allow asynchronous execution and returns an error
	// if the rollback operation fails.
	Rollback(ag *AsyncGroup) errs.Err

	// OnTxnFailure is called when the transaction fails. It allows the connection
	// to perform custom error handling, notifications, or diagnostics. It receives
	// an AsyncGroup pointer for asynchronous execution and a slice of reports
	// detailing the failures of all participating connections.
	OnTxnFailure(ag *AsyncGroup, reports []TxnFailureReport)

	// Close releases any resources associated with the connection. It is called
	// during cleanup after the transaction has concluded.
	Close()

	// Abend abnormally terminates the data connection, typically invoked upon a panic.
	Abend()
}

type dataConnContainer struct {
	name string
	conn DataConn
}

type dataConnManager struct {
	list         []dataConnContainer
	indexMap     map[string]int
	orderedCount int
	committed    bool
}

func newDataConnManager() dataConnManager {
	return dataConnManager{
		list:     make([]dataConnContainer, 0),
		indexMap: make(map[string]int, 0),
	}
}

func newDataConnManagerWithCommitOrder(names []string) dataConnManager {
	orderedNames := make([]string, 0, len(names))
	indexMap := make(map[string]int, len(names))
	for _, nm := range names {
		if _, ok := indexMap[nm]; !ok {
			indexMap[nm] = len(orderedNames)
			orderedNames = append(orderedNames, nm)
		}
	}

	list := make([]dataConnContainer, len(orderedNames))
	for i, nm := range orderedNames {
		list[i].name = nm
	}

	return dataConnManager{list: list, indexMap: indexMap, orderedCount: len(orderedNames)}
}

func (mgr *dataConnManager) getOrAdd[C DataConn](
	name string,
	supply func() (C, errs.Err),
) (C, errs.Err) {
	if idx, ok := mgr.indexMap[name]; ok {
		dcCont := mgr.list[idx]
		if dcCont.conn != nil {
			dc, ok := dcCont.conn.(C)
			if ok {
				return dc, errs.Ok()
			} else {
				var dc0 C
				return dc0, errs.New(FailToCastDataConn{
					Name:         name,
					FromTypeName: typeNameOf(dcCont.conn),
					ToTypeName:   typeNameOfTypeParam[C](),
				})
			}
		} else {
			conn, err := supply()
			if err.IsNotOk() {
				return conn, err
			}
			mgr.list[idx].conn = conn
			return conn, errs.Ok()
		}
	}

	conn, err := supply()
	if err.IsNotOk() {
		return conn, err
	}
	mgr.indexMap[name] = len(mgr.list)
	mgr.list = append(mgr.list, dataConnContainer{name, conn})
	return conn, errs.Ok()
}

func (mgr *dataConnManager) newTxnFailureReports(logicErr errs.Err) []TxnFailureReport {
	lst := make([]TxnFailureReport, 0, len(mgr.list))
	for i := range mgr.list {
		if mgr.list[i].conn != nil {
			nam := mgr.list[i].name
			typ := typeNameOf(mgr.list[i].conn)
			lst = append(lst, newTxnFailureReport(nam, typ, logicErr))
		}
	}
	return lst
}

func (mgr *dataConnManager) commit(reports []TxnFailureReport) (err errs.Err, panicked any) {
	ag := AsyncGroup{}
	iRep := 0
	for i := range mgr.list {
		if mgr.list[i].conn == nil {
			continue
		}
		ag.name = mgr.list[i].name
		ag.index = iRep
		iRep++
		var p any
		err, p = callSafely(&ag, PanicInPreCommit, mgr.list[i].conn.PreCommit)
		if p != nil && panicked == nil {
			panicked = p
		}
		if err.IsNotOk() {
			ag.addErr(ag.index, ag.name, err)
			break
		}
	}
	errors := ag.join()

	if len(errors) > 0 {
		for _, ee := range slices.Backward(errors) {
			reports[ee.Index].Cause = TxnFailureCause{State: PreCommitFailure, Err: ee.Err}
		}
		return errs.New(FailToPreCommitDataConn{Errors: errors}), panicked
	}

	ag = AsyncGroup{}
	iRep = 0
	for i := range mgr.list {
		if mgr.list[i].conn == nil {
			continue
		}
		ag.name = mgr.list[i].name
		ag.index = iRep
		iRep++
		var p any
		var committed bool
		committed, err, p = isCommittedSafely(mgr.list[i].conn, ag.name)
		if p != nil && panicked == nil {
			panicked = p
		}
		if err.IsNotOk() {
			ag.addErr(ag.index, ag.name, err)
			break
		}
		if !committed {
			err, p = callSafely(&ag, PanicInCommit, mgr.list[i].conn.Commit)
			if p != nil && panicked == nil {
				panicked = p
			}
			if err.IsNotOk() {
				ag.addErr(ag.index, ag.name, err)
				break
			}
		}
	}
	errors = ag.join()

	if len(errors) > 0 {
		for _, ee := range slices.Backward(errors) {
			reports[ee.Index].Cause = TxnFailureCause{State: CommitFailure, Err: ee.Err}
		}
		return errs.New(FailToCommitDataConn{Errors: errors}), panicked
	}

	mgr.committed = true

	ag = AsyncGroup{}
	iRep = 0
	for i := range mgr.list {
		if mgr.list[i].conn == nil {
			continue
		}
		ag.name = mgr.list[i].name
		ag.index = iRep
		iRep++
		var p any
		err, p = callSafely(&ag, PanicInPostCommit, mgr.list[i].conn.PostCommit)
		if p != nil && panicked == nil {
			panicked = p
		}
		if err.IsNotOk() {
			ag.addErr(ag.index, ag.name, err)
			// don't break
		}
	}
	errors = ag.join()

	if len(errors) > 0 {
		for _, ee := range slices.Backward(errors) {
			reports[ee.Index].Cause = TxnFailureCause{State: PostCommitFailure, Err: ee.Err}
		}
		return errs.New(FailToPostCommitDataConn{Errors: errors}), panicked
	}

	return errs.Ok(), panicked
}

func (mgr *dataConnManager) rollback(reports []TxnFailureReport, prevPanicked any) (panicked any) {
	panicked = prevPanicked

	ag := AsyncGroup{}
	iRep := 0
	for i := range mgr.list {
		if mgr.list[i].conn == nil {
			continue
		}
		isCommittedErr := errs.Ok()
		ag.name = mgr.list[i].name
		ag.index = iRep
		iRep++
		committed, err, p := isCommittedSafely(mgr.list[i].conn, ag.name)
		if p != nil && panicked == nil {
			panicked = p
		}
		if err.IsNotOk() {
			isCommittedErr = err
		} else if committed {
			if reports[ag.index].Cause.State == NoneByUncommitted {
				reports[ag.index].Cause.State = NoneByCommitted
			}
			continue
		}
		if mgr.committed {
			continue
		}

		err, p = rollbackSafely(mgr.list[i].conn, &ag)
		if p != nil && panicked == nil {
			panicked = p
		}
		if err.IsNotOk() {
			ag.addErr(ag.index, ag.name, err)
		} else {
			reports[ag.index].Rollback.State = NoneByRolledBack
			// If `rollback` succeeds after a panic in `isCommitted`, only indicate that an error
			// occurred.
			reports[ag.index].Rollback.Err = isCommittedErr
		}
	}
	errors := ag.join()

	for _, ee := range slices.Backward(errors) {
		reports[ee.Index].Rollback = TxnFailureRollback{State: RollbackFailure, Err: ee.Err}
	}

	ag = AsyncGroup{}
	for i := range mgr.list {
		if mgr.list[i].conn != nil {
			repsCopy := slices.Clone(reports)
			p := onTxnFailureSafely(mgr.list[i].conn, &ag, repsCopy)
			if p != nil && panicked == nil {
				panicked = p
			}
		}
	}
	_ = ag.join()

	return panicked
}

func (mgr *dataConnManager) close() (panicked any) {
	clear(mgr.indexMap)
	for i := 0; i < mgr.orderedCount; i++ {
		mgr.indexMap[mgr.list[i].name] = i
	}

	for i := len(mgr.list) - 1; i >= 0; i-- {
		if mgr.list[i].conn != nil {
			if p := closeSafely(mgr.list[i].conn); p != nil && panicked == nil {
				panicked = p
			}
			mgr.list[i].conn = nil
		}
	}
	mgr.list = mgr.list[0:mgr.orderedCount]
	mgr.committed = false

	return panicked
}

func (mgr *dataConnManager) abend() {
	clear(mgr.indexMap)

	for i := len(mgr.list) - 1; i >= 0; i-- {
		if mgr.list[i].conn != nil {
			abendSafely(mgr.list[i].conn)
			mgr.list[i].conn = nil
		}
	}
	mgr.list = nil
	mgr.orderedCount = 0
	mgr.committed = false
}
