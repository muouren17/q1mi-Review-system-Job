package biz

import (
	"context"
	"fmt"
)

type ReviewDocument struct {
	ID           string
	ReviewID     int64
	StoreID      int64
	UserID       int64
	OrderID      int64
	Content      *string
	Score        *int
	ServiceScore int
	ExpressScore int
	PicInfo      *string
	VideoInfo    *string
	Status       int
}

type ReviewIndex interface {
	Upsert(context.Context, ReviewDocument) error
	Delete(context.Context, string) error
}

type Operation int

const (
	IndexReview Operation = iota + 1
	DeleteReview
)

const hiddenReviewStatus = 40

func ReviewOperationForStatus(status int) Operation {
	if status == hiddenReviewStatus {
		return DeleteReview
	}
	return IndexReview
}

type ReviewChange struct {
	Operation Operation
	Document  ReviewDocument
}

type ReviewSync struct {
	index ReviewIndex
}

func NewReviewSync(index ReviewIndex) *ReviewSync {
	return &ReviewSync{index: index}
}

func (s *ReviewSync) Apply(ctx context.Context, changes []ReviewChange) error {
	for _, change := range changes {
		var err error
		switch change.Operation {
		case IndexReview:
			err = s.index.Upsert(ctx, change.Document)
		case DeleteReview:
			err = s.index.Delete(ctx, change.Document.ID)
		default:
			return fmt.Errorf("unknown review operation %d", change.Operation)
		}
		if err != nil {
			return fmt.Errorf("sync review id=%s: %w", change.Document.ID, err)
		}
	}
	return nil
}
