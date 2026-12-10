package biz

import (
	"context"
	"reflect"
	"testing"
)

type auditSourceStub struct {
	rows    []ReviewSnapshot
	after   int64
	through int64
	limit   int
}

func (s *auditSourceStub) ReadReviewsAfter(_ context.Context, after, through int64, limit int) ([]ReviewSnapshot, error) {
	s.after, s.through, s.limit = after, through, limit
	return s.rows, nil
}

type auditIndexStub struct {
	ids       []string
	documents map[string]*ReviewDocument
}

func (s *auditIndexStub) ReadDocuments(_ context.Context, ids []string) (map[string]*ReviewDocument, error) {
	s.ids = ids
	return s.documents, nil
}

func TestAuditReviewsReportsDifferencesAndKeepsLookaheadForNextPage(t *testing.T) {
	source := &auditSourceStub{rows: []ReviewSnapshot{
		{ID: 6, Document: ReviewDocument{ID: "6", Status: 20}},
		{ID: 7, Document: ReviewDocument{ID: "7", Status: 20}},
		{ID: 8, Document: ReviewDocument{ID: "8", Status: 40}},
		{ID: 9, Document: ReviewDocument{ID: "9", Status: 20}},
		{ID: 10, Document: ReviewDocument{ID: "10", Status: 20}},
	}}
	index := &auditIndexStub{documents: map[string]*ReviewDocument{
		"7": {ID: "7", Status: 10},
		"8": {ID: "8", Status: 20},
		"9": {ID: "9", Status: 20},
	}}
	report, err := AuditReviews(t.Context(), source, index, 5, 12, 4)
	if err != nil {
		t.Fatal(err)
	}
	if source.after != 5 || source.through != 12 || source.limit != 5 || !reflect.DeepEqual(index.ids, []string{"6", "7", "8", "9"}) {
		t.Fatalf("wrong page query: after=%d through=%d limit=%d ids=%v", source.after, source.through, source.limit, index.ids)
	}
	if report.Scanned != 4 || report.NextAfterID != 9 || !report.HasMore || report.AfterID != 5 {
		t.Fatalf("unexpected pagination: %+v", report)
	}
	want := []RepairReport{
		{ID: 6, MySQL: "visible", Elasticsearch: "missing", Action: "upsert"},
		{ID: 7, MySQL: "visible", Elasticsearch: "different", Action: "upsert"},
		{ID: 8, MySQL: "hidden", Elasticsearch: "present", Action: "delete"},
	}
	if !reflect.DeepEqual(report.Differences, want) {
		t.Fatalf("audit returned %+v, want %+v", report.Differences, want)
	}
}

func TestAuditReviewsSkipsIndexReadForEmptyPage(t *testing.T) {
	index := &auditIndexStub{}
	report, err := AuditReviews(t.Context(), &auditSourceStub{}, index, 99, 100, 3)
	if err != nil || report.HasMore || report.Scanned != 0 || report.NextAfterID != 99 || index.ids != nil {
		t.Fatalf("unexpected empty result: %+v index ids=%v err=%v", report, index.ids, err)
	}
}
