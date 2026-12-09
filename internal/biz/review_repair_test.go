package biz

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

type repairSourceStub struct {
	row *ReviewSnapshot
	err error
}

func (s repairSourceStub) ReadReview(context.Context, int64) (*ReviewSnapshot, error) {
	return s.row, s.err
}

type repairIndexStub struct {
	current IndexedReview
	writes  []string
	version *IndexVersion
}

func (s *repairIndexStub) ReadDocument(context.Context, string) (IndexedReview, error) {
	return s.current, nil
}

func (s *repairIndexStub) PutDocument(_ context.Context, review ReviewDocument, version *IndexVersion) error {
	s.writes = append(s.writes, "put:"+review.ID)
	s.version = version
	return nil
}

func (s *repairIndexStub) DeleteDocument(_ context.Context, id string, version IndexVersion) error {
	s.writes = append(s.writes, "delete:"+id)
	s.version = &version
	return nil
}

func TestRepairReviewChecksVisibilityAndRequiresApplyForWrites(t *testing.T) {
	visible := ReviewDocument{ID: "7", ReviewID: 91, StoreID: 81, Status: 20}
	hidden := visible
	hidden.Status = 40
	version := &IndexVersion{SequenceNumber: 11, PrimaryTerm: 1}
	for _, tc := range []struct {
		name, mysql, elastic, action string
		row                          *ReviewSnapshot
		current                      IndexedReview
		apply                        bool
		writes                       []string
	}{
		{"preview missing", "visible", "missing", "upsert", &ReviewSnapshot{Document: visible}, IndexedReview{}, false, nil},
		{"restore missing", "visible", "missing", "upsert", &ReviewSnapshot{Document: visible}, IndexedReview{}, true, []string{"put:7"}},
		{"already matches", "visible", "matching", "none", &ReviewSnapshot{Document: visible}, IndexedReview{Document: &visible, Version: version}, true, nil},
		{"replace stale", "visible", "different", "upsert", &ReviewSnapshot{Document: visible}, IndexedReview{Document: &hidden, Version: version}, true, []string{"put:7"}},
		{"remove hidden", "hidden", "present", "delete", &ReviewSnapshot{Document: hidden}, IndexedReview{Document: &visible, Version: version}, true, []string{"delete:7"}},
		{"remove soft-deleted", "deleted", "present", "delete", &ReviewSnapshot{Document: visible, Deleted: true}, IndexedReview{Document: &visible, Version: version}, true, []string{"delete:7"}},
		{"remove missing MySQL row", "missing", "present", "delete", nil, IndexedReview{Document: &visible, Version: version}, true, []string{"delete:7"}},
		{"already removed", "hidden", "missing", "none", &ReviewSnapshot{Document: hidden}, IndexedReview{}, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			index := &repairIndexStub{current: tc.current}
			report, err := RepairReview(t.Context(), repairSourceStub{row: tc.row}, index, 7, tc.apply)
			if err != nil {
				t.Fatal(err)
			}
			if report.ID != 7 || report.MySQL != tc.mysql || report.Elasticsearch != tc.elastic ||
				report.Action != tc.action || report.Applied != (len(tc.writes) > 0) {
				t.Fatalf("unexpected repair report: %+v", report)
			}
			if !reflect.DeepEqual(index.writes, tc.writes) {
				t.Fatalf("unexpected writes: %v, want %v", index.writes, tc.writes)
			}
			if len(tc.writes) > 0 && !reflect.DeepEqual(index.version, tc.current.Version) {
				t.Fatalf("repair dropped the observed version: %v", index.version)
			}
		})
	}
}

func TestRepairReviewDoesNotWriteWhenMySQLReadFails(t *testing.T) {
	failure := errors.New("database unavailable")
	index := &repairIndexStub{current: IndexedReview{Version: &IndexVersion{PrimaryTerm: 1}}}
	_, err := RepairReview(t.Context(), repairSourceStub{err: failure}, index, 7, true)
	if !errors.Is(err, failure) || len(index.writes) != 0 {
		t.Fatalf("failure should stop repair, got writes=%v err=%v", index.writes, err)
	}
}
