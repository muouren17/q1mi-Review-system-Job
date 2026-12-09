package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"review-job/internal/biz"
)

var ErrInvalidCanalEvent = errors.New("invalid Canal event")

const (
	reviewDatabase = "wslsql"
	reviewTable    = "review_info"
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
	changes, err := readCanalChanges(payload)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidCanalEvent, err)
	}
	return h.sync.Apply(ctx, changes)
}

func readCanalChanges(payload []byte) ([]biz.ReviewChange, error) {
	var event canalEvent
	if err := json.Unmarshal(payload, &event); err != nil {
		return nil, fmt.Errorf("decode Canal JSON: %w", err)
	}
	if event.IsDDL {
		return nil, nil
	}
	if event.Database == "" || event.Table == "" {
		return nil, fmt.Errorf("Canal event is missing its database or table")
	}
	if event.Database != reviewDatabase || event.Table != reviewTable {
		return nil, nil
	}

	var operation biz.Operation
	switch event.Type {
	case "INSERT", "UPDATE":
		operation = biz.IndexReview
	case "DELETE":
		operation = biz.DeleteReview
	default:
		return nil, fmt.Errorf("unsupported Canal event type %q", event.Type)
	}
	if len(event.Data) == 0 {
		return nil, fmt.Errorf("Canal %s event has no rows", event.Type)
	}

	changes := make([]biz.ReviewChange, 0, len(event.Data))
	for _, row := range event.Data {
		id := row["id"]
		if id == nil || *id == "" {
			return nil, fmt.Errorf("Canal %s row is missing id", event.Type)
		}

		rowOperation := operation
		document := biz.ReviewDocument{ID: *id}
		if rowOperation == biz.IndexReview {
			status, err := readInteger(row, "status", 32)
			if err != nil {
				return nil, fmt.Errorf("review id=%s: %w", *id, err)
			}
			rowOperation = biz.ReviewOperationForStatus(int(status))
			if row["delete_at"] != nil {
				rowOperation = biz.DeleteReview
			}
			if rowOperation == biz.IndexReview {
				document, err = readReviewDocument(row, *id, int(status))
				if err != nil {
					return nil, fmt.Errorf("review id=%s: %w", *id, err)
				}
			}
		}

		changes = append(changes, biz.ReviewChange{
			Operation: rowOperation,
			Document:  document,
		})
	}
	return changes, nil
}

// ReadCanalReviewIDs reads primary keys even when other fields make the event invalid.
func ReadCanalReviewIDs(payload []byte) []int64 {
	ids, _ := ReadCanalReviewTargets(payload)
	return ids
}

// ReadCanalReviewTargets also reports whether every row had a valid primary key.
func ReadCanalReviewTargets(payload []byte) (ids []int64, complete bool) {
	var event struct {
		Database string            `json:"database"`
		Table    string            `json:"table"`
		IsDDL    bool              `json:"isDdl"`
		Data     []json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(payload, &event); err != nil {
		return nil, false
	}
	if event.IsDDL || event.Database != reviewDatabase || event.Table != reviewTable {
		return nil, false
	}

	complete = len(event.Data) != 0
	seen := make(map[int64]struct{})
	for _, raw := range event.Data {
		var row map[string]json.RawMessage
		if err := json.Unmarshal(raw, &row); err != nil {
			complete = false
			continue
		}
		var number json.Number
		if err := json.Unmarshal(row["id"], &number); err != nil {
			complete = false
			continue
		}
		id, err := number.Int64()
		if err != nil || id <= 0 {
			complete = false
			continue
		}
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	return ids, complete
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
