package service

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"time"

	"review-job/internal/biz"
)

type IndexAuditOptions struct {
	AfterID  int64
	Limit    int
	Interval time.Duration
	Apply    bool
}

type IndexAuditPage struct {
	biz.AuditReport
	RoundEndID *int64             `json:"round_end_id,omitempty"`
	Repairs    []IndexAuditRepair `json:"repairs,omitempty"`
}

type IndexAuditRepair struct {
	biz.RepairReport
	Error string `json:"error,omitempty"`
}

func (options IndexAuditOptions) Validate() error {
	if options.AfterID < 0 || options.Limit < 1 || options.Limit > biz.MaxAuditPageSize || options.Interval < 0 {
		return fmt.Errorf("after-id and interval must be nonnegative and limit must be between 1 and %d", biz.MaxAuditPageSize)
	}
	return nil
}

func RunIndexAudit(
	ctx context.Context,
	source biz.ReviewAuditSource,
	index biz.ReviewAuditIndex,
	options IndexAuditOptions,
	logger *slog.Logger,
	reportPage func(IndexAuditPage) error,
) error {
	if err := options.Validate(); err != nil {
		return err
	}
	var roundEndID *int64
	for ctx.Err() == nil {
		result, failedRepairs, err := auditPage(ctx, source, index, options, roundEndID)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			if options.Interval == 0 {
				return err
			}
			logger.Warn("review index audit page failed", "after_id", options.AfterID, "error", err)
		} else {
			if err := reportPage(result); err != nil {
				return err
			}
			if options.Interval == 0 {
				if failedRepairs > 0 {
					return fmt.Errorf("%d review repairs failed", failedRepairs)
				}
				return nil
			}

			options.AfterID = 0
			roundEndID = nil
			if result.HasMore {
				options.AfterID = result.NextAfterID
				roundEndID = result.RoundEndID
			}
		}

		select {
		case <-ctx.Done():
			return nil
		case <-time.After(options.Interval):
		}
	}
	return nil
}

func auditPage(ctx context.Context, source biz.ReviewAuditSource, index biz.ReviewAuditIndex, options IndexAuditOptions, roundEndID *int64) (IndexAuditPage, int, error) {
	pageCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	if options.Interval > 0 && roundEndID == nil {
		id, err := source.MaxReviewID(pageCtx)
		if err != nil {
			cancel()
			return IndexAuditPage{}, 0, fmt.Errorf("read MySQL audit round end: %w", err)
		}
		roundEndID = &id
	}
	throughID := int64(math.MaxInt64)
	if roundEndID != nil {
		throughID = *roundEndID
	}
	report, err := biz.AuditReviews(pageCtx, source, index, options.AfterID, throughID, options.Limit)
	cancel()
	result := IndexAuditPage{AuditReport: report, RoundEndID: roundEndID}
	if err != nil || !options.Apply {
		return result, 0, err
	}

	failedRepairs := 0
	for _, difference := range report.Differences {
		if ctx.Err() != nil {
			return result, failedRepairs, ctx.Err()
		}
		repairCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		repaired, err := biz.RepairReview(repairCtx, source, index, difference.ID, true)
		cancel()
		entry := IndexAuditRepair{RepairReport: repaired}
		if err != nil {
			entry.Error = err.Error()
			failedRepairs++
		}
		result.Repairs = append(result.Repairs, entry)
	}
	return result, failedRepairs, nil
}
