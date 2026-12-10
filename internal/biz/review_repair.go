package biz

import (
	"context"
	"fmt"
	"reflect"
	"strconv"
)

type ReviewSnapshot struct {
	ID       int64
	Document ReviewDocument
	Deleted  bool
}

type IndexVersion struct {
	SequenceNumber int64
	PrimaryTerm    int64
}

type IndexedReview struct {
	Document *ReviewDocument
	Version  *IndexVersion
}

type RepairSource interface {
	ReadReview(context.Context, int64) (*ReviewSnapshot, error)
}

type RepairIndex interface {
	ReadDocument(context.Context, string) (IndexedReview, error)
	PutDocument(context.Context, ReviewDocument, *IndexVersion) error
	DeleteDocument(context.Context, string, IndexVersion) error
}

type RepairReport struct {
	ID            int64  `json:"id"`
	MySQL         string `json:"mysql"`
	Elasticsearch string `json:"elasticsearch"`
	Action        string `json:"action"`
	Applied       bool   `json:"applied"`
}

func RepairReview(ctx context.Context, source RepairSource, index RepairIndex, id int64, apply bool) (RepairReport, error) {
	report := RepairReport{ID: id, Elasticsearch: "missing", Action: "none"}
	documentID := strconv.FormatInt(id, 10)

	// Capture the ES version before reading MySQL so any intervening index write can be detected.
	current, err := index.ReadDocument(ctx, documentID)
	if err != nil {
		return report, fmt.Errorf("read Elasticsearch document: %w", err)
	}
	if current.Version != nil {
		report.Elasticsearch = "present"
	}

	row, err := source.ReadReview(ctx, id)
	if err != nil {
		return report, fmt.Errorf("read MySQL review: %w", err)
	}
	report = compareReview(id, row, current.Document, current.Version != nil)
	if !apply {
		return report, nil
	}
	switch report.Action {
	case "upsert":
		err = index.PutDocument(ctx, row.Document, current.Version)
	case "delete":
		err = index.DeleteDocument(ctx, documentID, *current.Version)
	}
	if err != nil {
		return report, fmt.Errorf("apply Elasticsearch correction: %w", err)
	}
	report.Applied = report.Action != "none"
	return report, nil
}

func compareReview(id int64, row *ReviewSnapshot, document *ReviewDocument, exists bool) RepairReport {
	report := RepairReport{ID: id, Elasticsearch: "missing", Action: "none"}
	if exists {
		report.Elasticsearch = "present"
	}
	switch {
	case row == nil:
		report.MySQL = "missing"
	case row.Deleted:
		report.MySQL = "deleted"
	case ReviewOperationForStatus(row.Document.Status) == DeleteReview:
		report.MySQL = "hidden"
	default:
		report.MySQL = "visible"
	}

	if report.MySQL == "visible" {
		if exists {
			if reflect.DeepEqual(document, &row.Document) {
				report.Elasticsearch = "matching"
				return report
			}
			report.Elasticsearch = "different"
		}
		report.Action = "upsert"
	} else if exists {
		report.Action = "delete"
	}
	return report
}
