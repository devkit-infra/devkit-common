package s3x

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// PutOption sets headers and user metadata stored with an uploaded object.
type PutOption func(*putOptions)

type putOptions struct {
	cacheControl       string
	contentDisposition string
	metadata           map[string]string
	err                error
}

// WithCacheControl sets the Cache-Control header returned when the object is read.
func WithCacheControl(v string) PutOption {
	return func(o *putOptions) { o.cacheControl = v }
}

// WithContentDisposition sets the Content-Disposition header returned when the
// object is read, for example `attachment; filename="report.pdf"`.
func WithContentDisposition(v string) PutOption {
	return func(o *putOptions) { o.contentDisposition = v }
}

// WithMetadata adds user metadata (x-amz-meta-<name>). Names are stored in
// lower case; later options replace earlier values of the same name.
func WithMetadata(m map[string]string) PutOption {
	copied := maps.Clone(m)
	return func(o *putOptions) {
		seen := make(map[string]string, len(copied))
		for k, v := range copied {
			name := strings.ToLower(k)
			if !validMetadataName(name) {
				o.err = fmt.Errorf("s3x: invalid metadata name %q", k)
				return
			}
			if !validHeader(v) {
				o.err = fmt.Errorf("s3x: invalid value for metadata %q", k)
				return
			}
			if prev, ok := seen[name]; ok && prev != v {
				o.err = fmt.Errorf("s3x: conflicting metadata name %q", k)
				return
			}
			seen[name] = v
		}
		if len(seen) > 0 && o.metadata == nil {
			o.metadata = make(map[string]string, len(seen))
		}
		maps.Copy(o.metadata, seen)
	}
}

func validMetadataName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || strings.ContainsRune("!#$%&'*+-.^_`|~", rune(c))) {
			return false
		}
	}
	return true
}

func validHeader(s string) bool {
	if !utf8.ValidString(s) {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 && s[i] != '\t' || s[i] == 0x7f {
			return false
		}
	}
	return true
}

func collectPutOptions(opts []PutOption) (putOptions, error) {
	var o putOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.err != nil {
		return o, o.err
	}
	if !validHeader(o.cacheControl) || !validHeader(o.contentDisposition) {
		return o, fmt.Errorf("s3x: invalid Cache-Control or Content-Disposition")
	}
	return o, nil
}

func optional(s string) *string {
	if s == "" {
		return nil
	}
	return aws.String(s)
}

// PresignedRequest is a direct upload: the client sends Method to URL with
// every header in Headers. The browser sets Host itself.
type PresignedRequest struct {
	URL     string
	Method  string
	Headers http.Header
}

// PresignPutRequest is PresignPut returning the headers the client must send
// along with the upload.
func (c *Client) PresignPutRequest(ctx context.Context, key, contentType string, ttl time.Duration, opts ...PutOption) (*PresignedRequest, error) {
	var out *PresignedRequest
	err := c.do(ctx, "presign_put", key, func(ctx context.Context) error {
		o, err := collectPutOptions(opts)
		if err != nil {
			return err
		}
		in := &s3.PutObjectInput{Bucket: aws.String(c.bucket), Key: aws.String(c.full(key)),
			ContentType: optional(contentType), CacheControl: optional(o.cacheControl),
			ContentDisposition: optional(o.contentDisposition), Metadata: o.metadata}
		req, err := c.presign.PresignPutObject(ctx, in, s3.WithPresignExpires(ttl))
		if err != nil {
			return err
		}
		h := req.SignedHeader.Clone()
		if h == nil {
			h = make(http.Header)
		}
		h.Del("Host")
		out = &PresignedRequest{URL: req.URL, Method: req.Method, Headers: h}
		return nil
	})
	return out, err
}

// Part is one uploaded part of a multipart upload. The client that uploaded a
// part through PresignUploadPart reads ETag from the response header.
type Part struct {
	PartNumber   int32     `json:"part_number"`
	ETag         string    `json:"etag"`
	Size         int64     `json:"size,omitempty"`
	LastModified time.Time `json:"last_modified,omitzero"`
}

const maxParts = 10000

// InitMultipart starts a multipart upload and returns its upload id. The
// service stores the id with the key and the user who may continue it.
// Content type and options are fixed here for the completed object.
func (c *Client) InitMultipart(ctx context.Context, key, contentType string, opts ...PutOption) (string, error) {
	var id string
	err := c.do(ctx, "multipart_init", key, func(ctx context.Context) error {
		if err := c.checkObjectKey(key); err != nil {
			return err
		}
		o, err := collectPutOptions(opts)
		if err != nil {
			return err
		}
		if !validHeader(contentType) {
			return fmt.Errorf("s3x: invalid content type")
		}
		out, err := c.api.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
			Bucket: aws.String(c.bucket), Key: aws.String(c.full(key)), ContentType: optional(contentType),
			CacheControl: optional(o.cacheControl), ContentDisposition: optional(o.contentDisposition), Metadata: o.metadata,
		})
		if err != nil {
			return mapErr(err)
		}
		id = aws.ToString(out.UploadId)
		if id == "" {
			return fmt.Errorf("s3x: storage returned no upload id")
		}
		return nil
	})
	return id, err
}

func (c *Client) checkMultipart(key, uploadID string) error {
	if err := c.checkObjectKey(key); err != nil {
		return err
	}
	if uploadID == "" {
		return fmt.Errorf("s3x: upload id is empty")
	}
	return nil
}

// PresignUploadPart returns a URL to which the client PUTs one part
// (partNumber 1..10000). Every part except the last must be at least 5 MiB on
// Amazon S3. The client keeps the response's ETag for CompleteMultipart.
func (c *Client) PresignUploadPart(ctx context.Context, key, uploadID string, partNumber int32, ttl time.Duration) (string, error) {
	var u string
	err := c.do(ctx, "presign_upload_part", key, func(ctx context.Context) error {
		if err := c.checkMultipart(key, uploadID); err != nil {
			return err
		}
		if partNumber < 1 || partNumber > maxParts {
			return fmt.Errorf("s3x: part number %d: must be 1..%d", partNumber, maxParts)
		}
		if ttl < time.Second || ttl > 7*24*time.Hour {
			return fmt.Errorf("s3x: presign ttl %s: must be between 1s and 7 days", ttl)
		}
		req, err := c.presign.PresignUploadPart(ctx, &s3.UploadPartInput{
			Bucket: aws.String(c.bucket), Key: aws.String(c.full(key)),
			UploadId: aws.String(uploadID), PartNumber: aws.Int32(partNumber),
		}, s3.WithPresignExpires(ttl))
		if err != nil {
			return err
		}
		u = req.URL
		return nil
	})
	return u, err
}

// ListParts returns every uploaded part, in part order, so an interrupted
// upload can continue with the missing parts.
func (c *Client) ListParts(ctx context.Context, key, uploadID string) ([]Part, error) {
	var parts []Part
	err := c.do(ctx, "multipart_list", key, func(ctx context.Context) error {
		if err := c.checkMultipart(key, uploadID); err != nil {
			return err
		}
		var marker *string
		for {
			out, err := c.api.ListParts(ctx, &s3.ListPartsInput{
				Bucket: aws.String(c.bucket), Key: aws.String(c.full(key)), UploadId: aws.String(uploadID),
				MaxParts: aws.Int32(1000), PartNumberMarker: marker,
			})
			if err != nil {
				return mapErr(err)
			}
			if k := aws.ToString(out.Key); k != "" && k != c.full(key) {
				return fmt.Errorf("s3x: upload does not belong to key %q", key)
			}
			for _, p := range out.Parts {
				parts = append(parts, Part{PartNumber: aws.ToInt32(p.PartNumber), ETag: aws.ToString(p.ETag),
					Size: aws.ToInt64(p.Size), LastModified: aws.ToTime(p.LastModified)})
			}
			if !aws.ToBool(out.IsTruncated) {
				break
			}
			next := aws.ToString(out.NextPartNumberMarker)
			if next == "" || next == aws.ToString(marker) {
				return fmt.Errorf("s3x: ListParts returned no progress")
			}
			marker = aws.String(next)
		}
		slices.SortFunc(parts, func(a, b Part) int { return int(a.PartNumber) - int(b.PartNumber) })
		return nil
	})
	if err != nil {
		return nil, err
	}
	return parts, nil
}

// CompleteMultipart assembles the parts into the object. Parts may be given in
// any order; the caller's slice is not changed.
func (c *Client) CompleteMultipart(ctx context.Context, key, uploadID string, parts []Part) (*Object, error) {
	var obj *Object
	err := c.do(ctx, "multipart_complete", key, func(ctx context.Context) error {
		if err := c.checkMultipart(key, uploadID); err != nil {
			return err
		}
		if len(parts) == 0 || len(parts) > maxParts {
			return fmt.Errorf("s3x: completion needs 1..%d parts", maxParts)
		}
		sorted := slices.Clone(parts)
		slices.SortFunc(sorted, func(a, b Part) int { return int(a.PartNumber) - int(b.PartNumber) })
		completed := make([]types.CompletedPart, len(sorted))
		for i, p := range sorted {
			if p.PartNumber < 1 || p.PartNumber > maxParts || p.ETag == "" {
				return fmt.Errorf("s3x: invalid part %d: needs a part number 1..%d and an ETag", p.PartNumber, maxParts)
			}
			if i > 0 && sorted[i-1].PartNumber == p.PartNumber {
				return fmt.Errorf("s3x: duplicate part %d", p.PartNumber)
			}
			completed[i] = types.CompletedPart{PartNumber: aws.Int32(p.PartNumber), ETag: aws.String(p.ETag)}
		}
		out, err := c.api.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
			Bucket: aws.String(c.bucket), Key: aws.String(c.full(key)), UploadId: aws.String(uploadID),
			MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
		})
		if err != nil {
			return mapErr(err)
		}
		obj = &Object{Key: key, ETag: aws.ToString(out.ETag)}
		return nil
	})
	return obj, err
}

// AbortMultipart discards an unfinished upload and its parts. An upload that
// no longer exists is not an error.
func (c *Client) AbortMultipart(ctx context.Context, key, uploadID string) error {
	return c.do(ctx, "multipart_abort", key, func(ctx context.Context) error {
		if err := c.checkMultipart(key, uploadID); err != nil {
			return err
		}
		_, err := c.api.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
			Bucket: aws.String(c.bucket), Key: aws.String(c.full(key)), UploadId: aws.String(uploadID),
		})
		if err != nil {
			var coded interface{ ErrorCode() string }
			if errors.As(err, &coded) && coded.ErrorCode() == "NoSuchUpload" {
				return nil
			}
			return mapErr(err)
		}
		return nil
	})
}
