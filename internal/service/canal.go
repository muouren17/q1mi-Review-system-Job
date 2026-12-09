package service

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"review-job/internal/biz"
)

type canalEvent struct {
	Database string               `json:"database"`
	Table    string               `json:"table"`
	Type     string               `json:"type"`
	IsDDL    bool                 `json:"isDdl"`
	Data     []map[string]*string `json:"data"`
}

type CanalHandler struct {
	sync *biz.ReviewSync
}

func NewCanalHandler(sync *biz.ReviewSync) *CanalHandler {
	return &CanalHandler{sync: sync}
}

func (h *CanalHandler) Handle(ctx context.Context, payload []byte) error {
	var event canalEvent
	if err := json.Unmarshal(payload, &event); err != nil {
		return fmt.Errorf("decode Canal JSON: %w", err)
	}
	if event.IsDDL {
		return nil
	}
	if event.Database == "" || event.Table == "" {
		return fmt.Errorf("Canal event is missing its database or table")
	}
	if event.Database != "wslsql" || event.Table != "review_info" {
		return nil
	}

	var operation biz.Operation
	switch event.Type {
	case "INSERT", "UPDATE":
		operation = biz.IndexReview
	case "DELETE":
		operation = biz.DeleteReview
	default:
		return fmt.Errorf("unsupported Canal event type %q", event.Type)
	}
	if len(event.Data) == 0 {
		return fmt.Errorf("Canal %s event has no rows", event.Type)
	}

	changes := make([]biz.ReviewChange, 0, len(event.Data))
	for _, row := range event.Data {
		id := row["id"]
		if id == nil || *id == "" {
			return fmt.Errorf("Canal %s row is missing id", event.Type)
		}

		rowOperation := operation
		document := biz.ReviewDocument{ID: *id}
		if rowOperation == biz.IndexReview {
			status, err := readInteger(row, "status", 32)
			if err != nil {
				return fmt.Errorf("review id=%s: %w", *id, err)
			}
			rowOperation = biz.ReviewOperationForStatus(int(status))
			if row["delete_at"] != nil {
				rowOperation = biz.DeleteReview
			}
			if rowOperation == biz.IndexReview {
				document, err = readReviewDocument(row, *id, int(status))
				if err != nil {
					return fmt.Errorf("review id=%s: %w", *id, err)
				}
			}
		}

		changes = append(changes, biz.ReviewChange{
			Operation: rowOperation,
			Document:  document,
		})
	}
	return h.sync.Apply(ctx, changes)
}

func readReviewDocument(row map[string]*string, id string, status int) (biz.ReviewDocument, error) {
	document := biz.ReviewDocument{
		ID: id, Status: status, PicInfo: row["pic_info"], VideoInfo: row["video_info"],
	}
	for _, field := range []struct {
		column string
		target *int64
	}{
		{"review_id", &document.ReviewID},
		{"store_id", &document.StoreID},
		{"user_id", &document.UserID},
		{"order_id", &document.OrderID},
	} {
		number, err := readInteger(row, field.column, 64)
		if err != nil {
			return document, err
		}
		*field.target = number
	}

	content, hasContent := row["content"]
	score, hasScore := row["score"]
	if !hasContent || !hasScore {
		return document, fmt.Errorf("missing content or score in the row image")
	}
	document.Content = content
	if score != nil {
		number, err := readInteger(row, "score", 32)
		if err != nil {
			return document, err
		}
		value := int(number)
		document.Score = &value
	}

	for _, field := range []struct {
		column string
		target *int
	}{
		{"service_score", &document.ServiceScore},
		{"express_score", &document.ExpressScore},
	} {
		number, err := readInteger(row, field.column, 32)
		if err != nil {
			return document, err
		}
		*field.target = int(number)
	}
	return document, nil
}

func readInteger(row map[string]*string, column string, bitSize int) (int64, error) {
	value := row[column]
	if value == nil {
		return 0, fmt.Errorf("missing %s in the row image", column)
	}
	number, err := strconv.ParseInt(*value, 10, bitSize)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %w", column, err)
	}
	return number, nil
}
