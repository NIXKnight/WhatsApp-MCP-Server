package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
)

func testMessage() *MessageRow {
	return &MessageRow{ID: "TEST_M1", ChatJID: "100@g.us", Sender: "500@s.whatsapp.net", SenderName: "TEST_NAME", Content: "TEST_CONTENT", Timestamp: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}
func messageArgs(m *MessageRow) []driver.Value {
	return []driver.Value{m.ID, m.ChatJID, m.Sender, m.SenderName, m.Content, m.Timestamp, m.IsFromMe, m.MediaType, m.Filename, m.URL, m.MediaKey, m.FileSHA256, m.FileEncSHA256, m.FileLength, m.PushName, m.QuotedMessageID, m.QuotedParticipant}
}
func expectInserted(mock sqlmock.Sqlmock, m *MessageRow) {
	mock.ExpectQuery(insertMessageSQL).WithArgs(messageArgs(m)...).WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(m.ID))
}
func expectUpdated(mock sqlmock.Sqlmock, m *MessageRow) {
	mock.ExpectQuery(insertMessageSQL).WithArgs(messageArgs(m)...).WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectExec(updateMessageSQL).WithArgs(messageArgs(m)...).WillReturnResult(sqlmock.NewResult(0, 1))
}

func TestSaveMessageOutcomes(t *testing.T) {
	for _, tt := range []struct {
		name string
		mode string
		want MessageWriteResult
		fail bool
	}{
		{"insert", "insert", MessageInserted, false},
		{"duplicate update", "duplicate", MessageUpdated, false},
		{"self insert", "self", MessageInserted, false},
		{"unsupported", "skip", MessageSkipped, false},
		{"message failure", "message_error", "", true},
		{"update failure", "update_error", "", true},
		{"update absent", "update_zero", "", true},
		{"update unexpected count", "update_multiple", "", true},
		{"update rows affected failure", "update_rows_error", "", true},
		{"commit unknown", "commit_error", "", true},
		{"begin failure", "begin_error", "", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, mock := mockStore(t)
			m := testMessage()
			if tt.mode == "self" {
				m.IsFromMe = true
			}
			if tt.mode == "skip" {
				m.Content = ""
			}
			failure := errors.New("TEST_RAW_ERROR_MUST_NOT_ESCAPE")
			if tt.mode != "skip" {
				begin := mock.ExpectBegin()
				if tt.mode == "begin_error" {
					begin.WillReturnError(failure)
				} else {
					switch tt.mode {
					case "message_error":
						mock.ExpectQuery(insertMessageSQL).WithArgs(messageArgs(m)...).WillReturnError(failure)
					case "duplicate", "update_error", "update_zero", "update_multiple", "update_rows_error":
						mock.ExpectQuery(insertMessageSQL).WithArgs(messageArgs(m)...).WillReturnRows(sqlmock.NewRows([]string{"id"}))
						e := mock.ExpectExec(updateMessageSQL).WithArgs(messageArgs(m)...)
						switch tt.mode {
						case "update_error":
							e.WillReturnError(failure)
						case "update_zero":
							e.WillReturnResult(sqlmock.NewResult(0, 0))
						case "update_multiple":
							e.WillReturnResult(sqlmock.NewResult(0, 2))
						case "update_rows_error":
							e.WillReturnResult(sqlmock.NewErrorResult(failure))
						default:
							e.WillReturnResult(sqlmock.NewResult(0, 1))
						}
					default:
						expectInserted(mock, m)
					}
					if tt.mode == "commit_error" {
						mock.ExpectCommit().WillReturnError(failure)
					} else if tt.fail {
						mock.ExpectRollback()
					} else {
						mock.ExpectCommit()
					}
				}
			}
			got, err := s.SaveMessage(context.Background(), m)
			if got != tt.want || (err != nil) != tt.fail {
				t.Fatalf("unexpected write outcome: %s", got)
			}
			if err != nil && err.Error() != "message_store_failed" {
				t.Fatal("raw error escaped")
			}
		})
	}
}

func TestUpsertMessage(t *testing.T) {
	s, mock := mockStore(t)
	m := testMessage()
	mock.ExpectBegin()
	expectInserted(mock, m)
	mock.ExpectCommit()
	if s.UpsertMessage(m) != nil {
		t.Fatal("upsert failed")
	}
}

func TestConcurrentDuplicatesUseInsertionIdentity(t *testing.T) {
	s, mock := mockStore(t)
	m := testMessage()
	mock.ExpectBegin()
	expectInserted(mock, m)
	mock.ExpectCommit()
	mock.ExpectBegin()
	expectUpdated(mock, m)
	mock.ExpectCommit()
	results := make(chan MessageWriteResult, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := s.SaveMessage(context.Background(), m)
			if err != nil {
				t.Error("duplicate save failed")
			}
			results <- r
		}()
	}
	wg.Wait()
	close(results)
	counts := map[MessageWriteResult]int{}
	for r := range results {
		counts[r]++
	}
	if counts[MessageInserted] != 1 || counts[MessageUpdated] != 1 {
		t.Fatal("duplicate outcome wrong")
	}
}

func TestSaveMessageRejectsNil(t *testing.T) {
	s, _ := mockStore(t)
	if _, err := s.SaveMessage(context.Background(), nil); err == nil {
		t.Fatal("nil message admitted")
	}
}
