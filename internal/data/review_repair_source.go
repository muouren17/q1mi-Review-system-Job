package data

import (
	"context"
	"database/sql"
	"errors"
	"strconv"

	"review-job/internal/biz"
)

const reviewSnapshotSelect = `
	SELECT id, review_id, store_id, user_id, order_id, content, score,
	       service_score, express_score, pic_info, video_info, status,
	       delete_at IS NOT NULL
	FROM review_info
`

func (d *Data) ReadReview(ctx context.Context, id int64) (*biz.ReviewSnapshot, error) {
	row := d.DB.WithContext(ctx).Raw(reviewSnapshotSelect+"WHERE id = ?", id).Row()
	snapshot, err := scanReviewSnapshot(row.Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &snapshot, nil
}

func (d *Data) MaxReviewID(ctx context.Context) (int64, error) {
	var id int64
	err := d.DB.WithContext(ctx).Raw("SELECT COALESCE(MAX(id), 0) FROM review_info").Row().Scan(&id)
	return id, err
}

func (d *Data) ReadReviewsAfter(ctx context.Context, afterID, throughID int64, limit int) ([]biz.ReviewSnapshot, error) {
	rows, err := d.DB.WithContext(ctx).Raw(reviewSnapshotSelect+"WHERE id > ? AND id <= ? ORDER BY id LIMIT ?", afterID, throughID, limit).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	snapshots := make([]biz.ReviewSnapshot, 0, limit)
	for rows.Next() {
		snapshot, err := scanReviewSnapshot(rows.Scan)
		if err != nil {
			return nil, err
		}
		snapshots = append(snapshots, snapshot)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return snapshots, nil
}

func scanReviewSnapshot(scan func(...any) error) (biz.ReviewSnapshot, error) {
	var snapshot biz.ReviewSnapshot
	doc := &snapshot.Document
	err := scan(
		&snapshot.ID, &doc.ReviewID, &doc.StoreID, &doc.UserID, &doc.OrderID,
		&doc.Content, &doc.Score, &doc.ServiceScore, &doc.ExpressScore,
		&doc.PicInfo, &doc.VideoInfo, &doc.Status, &snapshot.Deleted,
	)
	if err == nil {
		doc.ID = strconv.FormatInt(snapshot.ID, 10)
	}
	return snapshot, err
}
