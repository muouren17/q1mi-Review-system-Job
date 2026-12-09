package data

import (
	"context"
	"database/sql"
	"errors"
	"strconv"

	"review-job/internal/biz"
)

func (d *Data) ReadReview(ctx context.Context, id int64) (*biz.ReviewSnapshot, error) {
	var snapshot biz.ReviewSnapshot
	var rowID int64
	doc := &snapshot.Document
	row := d.DB.WithContext(ctx).Raw(`
		SELECT id, review_id, store_id, user_id, order_id, content, score,
		       service_score, express_score, pic_info, video_info, status,
		       delete_at IS NOT NULL
		FROM review_info
		WHERE id = ?
	`, id).Row()
	err := row.Scan(
		&rowID, &doc.ReviewID, &doc.StoreID, &doc.UserID, &doc.OrderID,
		&doc.Content, &doc.Score, &doc.ServiceScore, &doc.ExpressScore,
		&doc.PicInfo, &doc.VideoInfo, &doc.Status, &snapshot.Deleted,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	doc.ID = strconv.FormatInt(rowID, 10)
	return &snapshot, nil
}
