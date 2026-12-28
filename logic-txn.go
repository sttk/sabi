// Copyright (C) 2026 Takayuki Sato. All Rights Reserved.
// This program is free software under MIT License.
// See the file LICENSE in this distribution for more details.

package sabi

import (
	"fmt"

	"github.com/sttk/errs"
)

// LogicTxn coordinates the execution of multiple business logic functions within a transaction
// in a sequential method chain.
type LogicTxn struct {
	dataAcc *DataAcc
	errAt   logicErrAt
	errors  []ErrEntry
	index   int
}

func newLogicTxn(da *DataAcc) *LogicTxn {
	err, panicked := da.begin()
	if panicked != nil {
		da.abend()
		panic(panicked)
	}
	if err.IsNotOk() {
		return &LogicTxn{
			dataAcc: da,
			errAt:   logicErrAtBegin,
			errors:  []ErrEntry{{Err: err}},
			index:   0,
		}
	}

	return &LogicTxn{
		dataAcc: da,
		errAt:   logicErrAtRun,
		errors:  []ErrEntry{},
		index:   0,
	}
}

// Run executes the given business logic function if no errors have occurred so far in the
// transaction chain. If an error has already occurred in a preceding step, this logic is
// skipped.
// It returns the LogicTxn instance for method chaining.
func (run *LogicTxn) Run[D any](logic func(D) errs.Err) *LogicTxn {
	index := run.index
	run.index = index + 1

	if run.dataAcc.isAbnormal() {
		return run
	}

	switch run.errAt {
	case logicErrAtRun:
		if len(run.errors) == 0 {
			name := fmt.Sprintf("LogicTxn#Run(logic-%d)", index)
			data, ok := run.dataAcc.dataHub.(D)
			if !ok {
				fromType := typeNameOf(run.dataAcc.dataHub)
				toType := typeNameOfTypeParam[D]()
				err := errs.New(FailToCastDataHub{FromTypeName: fromType, ToTypeName: toType})
				run.errors = append(run.errors, ErrEntry{
					Index: index,
					Name:  name,
					Err:   err,
				})
			} else {
				err, panicked := runLogicSafely(data, name, logic)
				if err.IsNotOk() {
					run.errors = append(run.errors, ErrEntry{
						Index: index,
						Name:  name,
						Err:   err,
					})
				}
				if panicked != nil {
					panicked = run.rollbackAndAbendOnPanic(panicked)
					panic(panicked)
				}
			}
		}
	}
	return run
}

// RunForce executes the given business logic function regardless of whether errors occurred
// in preceding steps, unless execution was blocked by RunOrBlock.
// It returns the LogicTxn instance for method chaining.
func (run *LogicTxn) RunForce[D any](logic func(D) errs.Err) *LogicTxn {
	index := run.index
	run.index = index + 1

	if run.dataAcc.isAbnormal() {
		return run
	}

	switch run.errAt {
	case logicErrAtRun:
		name := fmt.Sprintf("LogicTxn#RunForce(logic-%d)", index)
		data, ok := run.dataAcc.dataHub.(D)
		if !ok {
			fromType := typeNameOf(run.dataAcc.dataHub)
			toType := typeNameOfTypeParam[D]()
			err := errs.New(FailToCastDataHub{FromTypeName: fromType, ToTypeName: toType})
			run.errors = append(run.errors, ErrEntry{
				Index: index,
				Name:  name,
				Err:   err,
			})
		} else {
			err, panicked := runLogicSafely(data, name, logic)
			if err.IsNotOk() {
				run.errors = append(run.errors, ErrEntry{
					Index: index,
					Name:  name,
					Err:   err,
				})
			}
			if panicked != nil {
				panicked = run.rollbackAndAbendOnPanic(panicked)
				panic(panicked)
			}
		}
	}
	return run
}

// RunOrBlock executes the given business logic function if no errors have occurred so far in
// the transaction chain. If this logic function fails (or type-casting fails), it blocks
// subsequent steps in the chain from running (even RunForce steps).
// It returns the LogicTxn instance for method chaining.
func (run *LogicTxn) RunOrBlock[D any](logic func(D) errs.Err) *LogicTxn {
	index := run.index
	run.index = index + 1

	if run.dataAcc.isAbnormal() {
		return run
	}

	switch run.errAt {
	case logicErrAtRun:
		if len(run.errors) == 0 {
			name := fmt.Sprintf("LogicTxn#RunOrBlock(logic-%d)", index)
			data, ok := run.dataAcc.dataHub.(D)
			if !ok {
				fromType := typeNameOf(run.dataAcc.dataHub)
				toType := typeNameOfTypeParam[D]()
				err := errs.New(FailToCastDataHub{FromTypeName: fromType, ToTypeName: toType})
				run.errors = append(run.errors, ErrEntry{
					Index: index,
					Name:  name,
					Err:   err,
				})
				run.errAt = logicErrAtBlock
			} else {
				err, panicked := runLogicSafely(data, name, logic)
				if err.IsNotOk() {
					run.errors = append(run.errors, ErrEntry{
						Index: index,
						Name:  name,
						Err:   err,
					})
					run.errAt = logicErrAtBlock
				}
				if panicked != nil {
					panicked = run.rollbackAndAbendOnPanic(panicked)
					panic(panicked)
				}
			}
		}
	}
	return run
}

// EndTxn concludes the transaction chain. If all logic steps succeeded, it commits all data
// connections; if commit fails or if any logic step failed, it rolls back all data
// connections.
// It releases active connection resources and returns an error if any logic or commit step
// failed.
func (run *LogicTxn) EndTxn() errs.Err {
	if run.dataAcc.isAbnormal() {
		return errs.New(AbnormalState{})
	}

	switch run.errAt {
	case logicErrAtBegin:
		return run.errors[0].Err

	case logicErrAtRun:
		txnErr := errs.Ok()
		var panicked any
		if len(run.errors) > 0 {
			txnErr = errs.New(FailToRunLogic{Errors: run.errors})
		}
		reports := run.dataAcc.dataConnManager.newTxnFailureReports(txnErr)
		if txnErr.IsOk() {
			txnErr, panicked = run.dataAcc.dataConnManager.commit(reports)
		}
		if txnErr.IsNotOk() {
			panicked = run.dataAcc.dataConnManager.rollback(reports, panicked)
		}
		if panicked == nil {
			panicked = run.dataAcc.end()
		}
		if panicked != nil {
			run.dataAcc.abend()
			panic(panicked)
		}
		return txnErr

	default: // logicErrAtBlock
		txnErr := errs.New(FailToRunLogic{Errors: run.errors})
		reports := run.dataAcc.dataConnManager.newTxnFailureReports(txnErr)
		panicked := run.dataAcc.dataConnManager.rollback(reports, nil)
		if panicked == nil {
			panicked = run.dataAcc.end()
		}
		if panicked != nil {
			run.dataAcc.abend()
			panic(panicked)
		}
		return txnErr
	}
}

func (run *LogicTxn) rollbackAndAbendOnPanic(prevPanicked any) (panicked any) {
	txnErr := errs.New(FailToRunLogic{Errors: run.errors})
	reports := run.dataAcc.dataConnManager.newTxnFailureReports(txnErr)
	panicked = run.dataAcc.dataConnManager.rollback(reports, prevPanicked)
	run.dataAcc.abend()
	return panicked
}
