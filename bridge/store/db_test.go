package store

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
)

func mockStore(t *testing.T) (*Store, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	if err != nil {
		t.Fatal("create mock")
	}
	s := &Store{db: db, writeCh: make(chan WriteOp, 1000), done: make(chan struct{}), log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	s.writerWG.Add(1)
	go s.writerLoop()
	t.Cleanup(func() {
		_ = s.Close()
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Error(err)
		}
	})
	return s, mock
}

func TestWriterCancellationAndClosedAdmission(t *testing.T) {
	s, mock := mockStore(t)
	mock.ExpectBegin()
	mock.ExpectCommit()
	entered, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() { _ = s.submit(func(*sql.Tx) error { close(entered); <-release; return nil }); close(finished) }()
	<-entered
	ctx, cancel := context.WithCancel(context.Background())
	queued := make(chan error, 1)
	go func() {
		queued <- s.submitContext(ctx, func(*sql.Tx) error { t.Error("cancelled queued operation executed"); return nil })
	}()
	// Wait for admission without sleeps or touching driver state.
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	for len(s.writeCh) == 0 {
		select {
		case <-deadline.C:
			t.Fatal("admission timed out")
		default:
			runtime.Gosched()
		}
	}
	cancel()
	if !errors.Is(<-queued, context.Canceled) {
		t.Fatal("queue cancellation did not return")
	}
	close(release)
	<-finished
	_ = s.Close()
	if err := s.submit(func(*sql.Tx) error { return nil }); err == nil {
		t.Fatal("write admitted after close")
	}
}

func TestPGTextArrayNullVsEmptyAndConcurrency(t *testing.T) {
	// NULL (unknown legacy mentions) must stay nil, while '{}' (inspected empty)
	// must stay non-nil empty slice []string{}.
	var nilArr pgTextArray
	if v, err := nilArr.Value(); err != nil || v != nil {
		t.Fatalf("nil pgTextArray Value = (%v, %v), want (nil, nil)", v, err)
	}
	if err := nilArr.Scan(nil); err != nil || nilArr != nil {
		t.Fatalf("Scan(nil) = (%#v, %v), want (nil, nil)", nilArr, err)
	}

	emptyArr := pgTextArray{}
	if v, err := emptyArr.Value(); err != nil || v != "{}" {
		t.Fatalf("empty pgTextArray Value = (%v, %v), want ({}, nil)", v, err)
	}
	var scannedEmpty pgTextArray
	if err := scannedEmpty.Scan("{}"); err != nil || scannedEmpty == nil || len(scannedEmpty) != 0 {
		t.Fatalf("Scan(\"{}\") = (%#v, %v), want non-nil empty slice", scannedEmpty, err)
	}

	populated := pgTextArray{"123@s.whatsapp.net", "456@lid", `weird,"value"`}
	val, err := populated.Value()
	if err != nil {
		t.Fatalf("populated Value error: %v", err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var dst pgTextArray
			if err := dst.Scan(val); err != nil {
				t.Errorf("concurrent Scan failed: %v", err)
				return
			}
			if !reflect.DeepEqual([]string(dst), []string(populated)) {
				t.Errorf("concurrent Scan = %#v, want %#v", dst, populated)
			}
		}()
	}
	wg.Wait()
}
