package storage

import (
	"context"
	"errors"
	"fmt"
	"io"

	"video-streaming-server/config"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

// ObjectStore is the small slice of object storage behaviour the video
// lifecycle needs. It is deliberately independent of the S3 SDK so that
// deletion / cancellation logic can be exercised with an in-memory store.
type ObjectStore interface {
	Put(ctx context.Context, key, contentType string, body io.Reader, size int64) error
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	Delete(ctx context.Context, key string) error
	List(ctx context.Context, prefix string) ([]string, error)
	Size(ctx context.Context, key string) (int64, error)
	AbortMultipart(ctx context.Context, key, uploadID string) error
}

type s3ObjectStore struct {
	bucket string
	client *s3.Client
}

// NewObjectStore builds an ObjectStore bound to the configured Appwrite
// bucket. Creating it does not perform any network operation.
func NewObjectStore(ctx context.Context) (ObjectStore, error) {
	client, err := NewS3Client(ctx)
	if err != nil {
		return nil, err
	}
	return NewObjectStoreWithClient(config.AppConfig.AppwriteBucketID, client), nil
}

// NewObjectStoreWithClient lets callers reuse an existing S3 client.
func NewObjectStoreWithClient(bucket string, client *s3.Client) ObjectStore {
	return &s3ObjectStore{bucket: bucket, client: client}
}

func (s *s3ObjectStore) Put(ctx context.Context, key, contentType string, body io.Reader, size int64) error {
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(key),
		ContentType:   aws.String(contentType),
		Body:          body,
		ContentLength: aws.Int64(size),
	})
	if err != nil {
		return fmt.Errorf("put S3 object %q: %w", key, err)
	}
	return nil
}

func (s *s3ObjectStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	object, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, fmt.Errorf("get S3 object %q: %w", key, err)
	}
	return object.Body, nil
}

func (s *s3ObjectStore) Delete(ctx context.Context, key string) error {
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return fmt.Errorf("delete S3 object %q: %w", key, err)
	}
	return nil
}

func (s *s3ObjectStore) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	paginator := s3.NewListObjectsV2Paginator(s.client, &s3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket),
		Prefix: aws.String(prefix),
	})
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("list S3 objects with prefix %q: %w", prefix, err)
		}
		for _, object := range page.Contents {
			if object.Key != nil {
				keys = append(keys, *object.Key)
			}
		}
	}
	return keys, nil
}

func (s *s3ObjectStore) Size(ctx context.Context, key string) (int64, error) {
	result, err := s.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
		Bucket:  aws.String(s.bucket),
		Prefix:  aws.String(key),
		MaxKeys: aws.Int32(1),
	})
	if err != nil {
		return 0, fmt.Errorf("list S3 object %q: %w", key, err)
	}
	for _, object := range result.Contents {
		if object.Key != nil && *object.Key == key && object.Size != nil {
			return *object.Size, nil
		}
	}
	return 0, fmt.Errorf("S3 object %q was not found", key)
}

// AbortMultipart treats an already-aborted upload as success so that
// deletion is idempotent and can be retried safely.
func (s *s3ObjectStore) AbortMultipart(ctx context.Context, key, uploadID string) error {
	_, err := s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket:   aws.String(s.bucket),
		Key:      aws.String(key),
		UploadId: aws.String(uploadID),
	})
	if err != nil {
		var apiErr smithy.APIError
		if errors.As(err, &apiErr) && apiErr.ErrorCode() == "NoSuchUpload" {
			return nil
		}
		return fmt.Errorf("abort S3 multipart upload %q: %w", key, err)
	}
	return nil
}

// DeletePrefix removes every object below prefix. Deleting an already
// missing object is a no-op for S3, so the sweep is safe to repeat.
func DeletePrefix(ctx context.Context, store ObjectStore, prefix string) error {
	keys, err := store.List(ctx, prefix)
	if err != nil {
		return err
	}
	var errs []error
	for _, key := range keys {
		if err := store.Delete(ctx, key); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
