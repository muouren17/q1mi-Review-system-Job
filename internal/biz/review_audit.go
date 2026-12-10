package biz

import (
	"context"
	"fmt"
)

const MaxAuditPageSize = 100

type AuditSource interface {
	ReadReviewsAfter(ctx context.Context, afterID, throughID int64, limit int) ([]ReviewSnapshot, error)
}

type ReviewAuditSource interface {
	AuditSource
	RepairSource
	MaxReviewID(context.Context) (int64, error)
}

type AuditIndex interface {
	// A present key denotes an existing document, even if its source could not be decoded.
	ReadDocuments(context.Context, []string) (map[string]*ReviewDocument, error)
}

type ReviewAuditIndex interface {
	AuditIndex
	RepairIndex
}

type AuditReport struct {
	AfterID     int64          `json:"after_id"`
	NextAfterID int64          `json:"next_after_id"`
	HasMore     bool           `json:"has_more"`
	Scanned     int            `json:"scanned"`
	Differences []RepairReport `json:"differences"`
}

func AuditReviews(ctx context.Context, source AuditSource, index AuditIndex, afterID, throughID int64, limit int) (AuditReport, error) {
	report := AuditReport{AfterID: afterID, NextAfterID: afterID, Differences: []RepairReport{}}
	if afterID < 0 || limit < 1 || limit > MaxAuditPageSize {
		return report, fmt.Errorf("after-id must be nonnegative and limit must be between 1 and %d", MaxAuditPageSize)
	}
	rows, err := source.ReadReviewsAfter(ctx, afterID, throughID, limit+1)
	if err != nil {
		return report, fmt.Errorf("read MySQL review page: %w", err)
	}
	if len(rows) == 0 {
		return report, nil
	}
	if len(rows) > limit {
		report.HasMore = true
		rows = rows[:limit]
	}

	ids := make([]string, len(rows))
	for i := range rows {
		ids[i] = rows[i].Document.ID
	}
	documents, err := index.ReadDocuments(ctx, ids)
	if err != nil {
		return report, fmt.Errorf("read Elasticsearch review page: %w", err)
	}
	for i := range rows {
		row := &rows[i]
		document, exists := documents[row.Document.ID]
		difference := compareReview(row.ID, row, document, exists)
		if difference.Action != "none" {
			report.Differences = append(report.Differences, difference)
		}
	}
	report.Scanned = len(rows)
	report.NextAfterID = rows[len(rows)-1].ID
	return report, nil
}
